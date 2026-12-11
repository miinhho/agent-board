package app

import (
	"context"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/app/config/configtest"
)

func TestInstalledCardDiscoveryTransport(t *testing.T) {
	mustWork := configtest.MustWork
	const isolated = "AGENT_BOARD_TEST_INSTALLED_CARD_TRANSPORT"
	if os.Getenv(isolated) != "1" {
		// net/http caches the environment proxy on first use.
		binary, err := os.Executable()
		mustWork(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, "-test.run=^TestInstalledCardDiscoveryTransport$")
		cmd.Env = append(cmd.Environ(), isolated+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated discovery transport: %v\n%s", err, output)
		}
		return
	}

	var proxyHits, providerHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(proxy.Close)
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	const hostname, wrongHostname = "example.com", "wrong.invalid"
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		providerHits.Add(1)
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil || host != hostname || r.TLS.ServerName != hostname || r.Method != http.MethodGet || r.URL.RequestURI() != "/card" {
			t.Errorf("unexpected discovery request: %s %s%s SNI=%s", r.Method, r.Host, r.URL, r.TLS.ServerName)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(provider.Close)
	address := provider.Listener.Addr().String()
	_, port, err := net.SplitHostPort(address)
	mustWork(t, err)
	roots := x509.NewCertPool()
	roots.AddCert(provider.Certificate())
	transport := newCardDiscoveryTransport().Transport
	transport.TLSClientConfig.RootCAs = roots
	transport.DialContext = func(ctx context.Context, network, target string) (net.Conn, error) {
		switch target {
		case net.JoinHostPort(hostname, port), net.JoinHostPort(wrongHostname, port):
			target = address
		case proxy.Listener.Addr().String():
		default:
			return nil, fmt.Errorf("unexpected fixture dial to %s", target)
		}
		return (&net.Dialer{}).DialContext(ctx, network, target)
	}
	t.Cleanup(transport.CloseIdleConnections)
	get := func(rt *http.Transport, host string) (int, error) {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+net.JoinHostPort(host, port)+"/card", nil)
		mustWork(t, err)
		resp, err := rt.RoundTrip(req)
		if err != nil {
			return 0, err
		}
		_, err = io.Copy(io.Discard, resp.Body)
		mustWork(t, err)
		mustWork(t, resp.Body.Close())
		return resp.StatusCode, nil
	}
	// Prove the non-loopback URL really selects the proxy in an ambient transport.
	ambient := transport.Clone()
	ambient.Proxy = http.ProxyFromEnvironment
	t.Cleanup(ambient.CloseIdleConnections)
	if _, err := get(ambient, hostname); err == nil || proxyHits.Load() != 1 || providerHits.Load() != 0 {
		t.Fatalf("proxy control: err=%v, proxy=%d, provider=%d", err, proxyHits.Load(), providerHits.Load())
	}
	if status, err := get(transport, hostname); err != nil || status != http.StatusNoContent {
		t.Fatalf("direct discovery: HTTP %d, %v", status, err)
	}
	if _, err := get(transport, wrongHostname); err == nil || providerHits.Load() != 1 || proxyHits.Load() != 1 {
		t.Fatalf("wrong hostname: err=%v, provider=%d, proxy=%d", err, providerHits.Load(), proxyHits.Load())
	}
}
