package opensandbox

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/miinhho/agent-board/internal/workspace"
)

func TestPlaintextLifecycleRequiresLiteralLoopbackOptIn(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "[::1]", "localhost", "sandbox.internal", "10.0.0.2", "[fd00::1]", "sandbox.example"} {
		for _, optIn := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/opt-in=%t", host, optIn), func(t *testing.T) {
				cfg := Config{URL: "http://" + host + ":8080", AllowLoopbackHTTP: optIn}
				allowed := optIn && (host == "127.0.0.1" || host == "[::1]")
				if err := cfg.Validate(); allowed && err != nil || !allowed && !errors.Is(err, errHTTPSRequired) {
					t.Fatalf("Validate returned %v; allowed = %v", err, allowed)
				}
				_, err := New(cfg)
				if allowed && err != nil || !allowed && !errors.Is(err, errHTTPSRequired) {
					t.Fatalf("New returned %v; allowed = %v", err, allowed)
				}
			})
		}
	}
}

func TestLifecycleCertificateVerification(t *testing.T) {
	var hits atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "fixture-key" {
			t.Error("request missing lifecycle credentials")
		}
		_, _ = fmt.Fprint(w, `{"id":"guest","expiresAt":"2100-01-01T00:00:00Z"}`)
	}))
	defer server.Close()

	p := testProvider(t, Config{URL: server.URL, APIKey: "fixture-key"})
	var unknownCA x509.UnknownAuthorityError
	if _, err := p.Get(t.Context(), "guest"); !errors.As(err, &unknownCA) {
		t.Fatalf("Get from untrusted CA returned %v", err)
	}
	wrongName := testProvider(t, Config{URL: strings.Replace(server.URL, "127.0.0.1", "wrong.example", 1)})
	configureFixtureTransport(wrongName, server, server.Listener.Addr().String())
	var hostnameErr x509.HostnameError
	if _, err := wrongName.Get(t.Context(), "guest"); !errors.As(err, &hostnameErr) {
		t.Fatalf("Get with mismatched certificate returned %v", err)
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("invalid certificates allowed %d lifecycle requests", got)
	}

	trusted := testProvider(t, Config{URL: server.URL, APIKey: "fixture-key"})
	configureFixtureTransport(trusted, server, "")
	if result, err := trusted.Get(t.Context(), "guest"); err != nil || result.ID != "guest" {
		t.Fatalf("Get from trusted CA returned %+v, %v", result, err)
	}
}

func TestCommandTransportRejectsPlaintextWithoutSendingRequests(t *testing.T) {
	for _, scenario := range []string{"discovered private HTTP", "rewritten private HTTP", "HTTPS redirect to opted-in loopback HTTP"} {
		t.Run(scenario, func(t *testing.T) {
			var plainHits atomic.Int32
			plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				plainHits.Add(1)
				http.Error(w, "unexpected plaintext request", http.StatusBadRequest)
			}))
			defer plain.Close()
			privateURL := strings.Replace(plain.URL, "127.0.0.1", "10.0.0.2", 1)
			control := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/endpoints/") {
					endpoint := privateURL
					switch scenario {
					case "rewritten private HTTP":
						endpoint = "https://advertised.example"
					case "HTTPS redirect to opted-in loopback HTTP":
						endpoint = "https://" + r.Host + "/execd"
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"endpoint": endpoint, "headers": map[string]string{"X-Execd-Token": "fixture-guest-token"}})
					return
				}
				http.Redirect(w, r, plain.URL+r.URL.Path, http.StatusTemporaryRedirect)
			}))
			defer control.Close()
			p := testProvider(t, Config{URL: control.URL, AllowLoopbackHTTP: true})
			configureFixtureTransport(p, control, "")
			// Make the private-IP URL reach a real HTTP fixture if a guard is
			// missing; no reliance on a failed dial to a non-existent server.
			for _, tr := range fixtureTransports(p) {
				dial := tr.DialContext
				tr.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
					if strings.HasPrefix(address, "10.0.0.2:") {
						address = plain.Listener.Addr().String()
					}
					return dial(ctx, network, address)
				}
			}
			p.connection.EndpointHostRewrite = map[string]string{"https://advertised.example": privateURL}

			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			argv := []string{"fixture-command"}
			_, runErr := p.Run(ctx, "guest", workspace.Command{Argv: argv})
			_, approvedErr := p.RunApproved(ctx, "guest", argv, 100)
			_, stopErr := p.StopCommand(ctx, "guest", "handle")
			errs := []error{runErr, approvedErr, stopErr}
			if scenario == "HTTPS redirect to opted-in loopback HTTP" {
				_, redirectErr := p.Get(ctx, "guest")
				errs = append(errs, redirectErr)
			}
			for _, err := range errs {
				if scenario == "HTTPS redirect to opted-in loopback HTTP" {
					if err == nil || !strings.Contains(err.Error(), "redirects are not allowed") {
						t.Errorf("wanted redirect rejection, got %v", err)
					}
				} else if !errors.Is(err, errHTTPSRequired) {
					t.Errorf("wanted HTTPS policy rejection, got %v", err)
				}
			}
			if hits := plainHits.Load(); hits != 0 {
				t.Fatalf("plaintext destination got %d requests", hits)
			}
		})
	}
}

func TestTrustedHTTPSCommandEndpoint(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/endpoints/") {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"endpoint": r.Host + "/execd", "headers": map[string]string{"X-Execd-Token": "fixture-token"},
			})
			return
		}
		if r.Header.Get("X-Execd-Token") != "fixture-token" {
			t.Error("request missing execd token")
		}
		if r.Method == http.MethodPost {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: {\"type\":\"stdout\",\"text\":\"output\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n")
		}
	}))
	defer server.Close()
	p := testProvider(t, Config{URL: server.URL})
	configureFixtureTransport(p, server, "")
	argv := []string{"fixture-command"}
	if result, err := p.Run(t.Context(), "guest", workspace.Command{Argv: argv}); err != nil || result.ExitCode != 0 {
		t.Fatalf("Run returned %+v, %v", result, err)
	}
	if output, err := p.RunApproved(t.Context(), "guest", argv, 100); err != nil || string(output) != "output" {
		t.Fatalf("RunApproved returned %q, %v", output, err)
	}
}

func TestCommandEndpointRejectsAnUntrustedCertificate(t *testing.T) {
	var hits atomic.Int32
	execd := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		hits.Add(1)
	}))
	defer execd.Close()
	control := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"endpoint": execd.URL, "headers": map[string]string{"X-Execd-Token": "fixture-token"},
		})
	}))
	defer control.Close()

	p := testProvider(t, Config{URL: control.URL, AllowLoopbackHTTP: true})
	argv := []string{"fixture-command"}
	_, runErr := p.Run(t.Context(), "guest", workspace.Command{Argv: argv})
	_, approvedErr := p.RunApproved(t.Context(), "guest", argv, 100)
	for _, err := range []error{runErr, approvedErr} {
		var unknownCA x509.UnknownAuthorityError
		if !errors.As(err, &unknownCA) {
			t.Errorf("expected untrusted execd certificate error, got %v", err)
		}
	}
	if got := hits.Load(); got != 0 {
		t.Fatalf("untrusted execd received %d authenticated requests", got)
	}
}

func testProvider(t *testing.T, cfg Config) *Provider {
	t.Helper()
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.connection.HTTPClient.CloseIdleConnections)
	return p
}

func fixtureTransports(p *Provider) []*http.Transport {
	tr := p.connection.HTTPClient.Transport.(*secureTransport)
	return []*http.Transport{tr.transport, tr.stream}
}

func configureFixtureTransport(p *Provider, server *httptest.Server, dialAddr string) {
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	for _, tr := range fixtureTransports(p) {
		tr.TLSClientConfig.RootCAs = roots
		tr.Proxy = nil
		if dialAddr != "" {
			dial := tr.DialContext
			tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return dial(ctx, network, dialAddr)
			}
		}
	}
}
