package opensandbox

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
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

func TestExplicitTLSSeparatesLifecycleAndExecd(t *testing.T) {
	const lifecycleName = "lifecycle.example"
	var execdHits atomic.Int32
	execd := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		execdHits.Add(1)
		if r.Header.Get("OPEN-SANDBOX-API-KEY") != "" || r.Header.Get("X-Execd-Access-Token") != "execd-token" {
			t.Error("execd did not receive only its scoped credential")
		}
		if r.Method != http.MethodPost || r.URL.Path != "/command" {
			t.Errorf("unexpected execd request: %s %s", r.Method, r.URL.Path)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"type\":\"init\",\"text\":\"handle\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n")
	}))
	t.Cleanup(execd.Close)

	var lifecycleHits, plainHits atomic.Int32
	plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		plainHits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(plain.Close)
	wrongExecdName := strings.Replace(execd.URL, "127.0.0.1", "wrong.example", 1)
	lifecycle := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lifecycleHits.Add(1)
		if r.TLS.ServerName != lifecycleName || r.Header.Get("OPEN-SANDBOX-API-KEY") != "lifecycle-key" ||
			r.Header.Get("X-Execd-Access-Token") != "" {
			t.Error("lifecycle did not receive the configured TLS identity and only its own credential")
		}
		endpoints := map[string]string{
			"/v1/sandboxes/guest/endpoints/44772":      execd.URL,
			"/v1/sandboxes/wrong-name/endpoints/44772": wrongExecdName,
			"/v1/sandboxes/plain/endpoints/44772":      plain.URL,
		}
		switch {
		case r.URL.Path == "/v1/sandboxes/redirect":
			http.Redirect(w, r, execd.URL, http.StatusTemporaryRedirect)
		case endpoints[r.URL.Path] != "":
			if r.URL.Query().Get("use_server_proxy") != "false" {
				t.Error("endpoint resolution did not select direct execd")
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"endpoint": endpoints[r.URL.Path],
				"headers": map[string]string{
					"X-Execd-Access-Token": "execd-token",
					"oPeN-sAnDbOx-aPi-KeY": "lifecycle-key",
				},
			})
		default:
			_, _ = fmt.Fprint(w, `{"id":"guest","expiresAt":"2100-01-01T00:00:00Z"}`)
		}
	}))
	lifecycle.TLS = &tls.Config{Certificates: []tls.Certificate{lifecycleTestCertificate(t, lifecycleName)}}
	lifecycle.StartTLS()
	t.Cleanup(lifecycle.Close)

	lifecycleRoots, execdRoots := x509.NewCertPool(), x509.NewCertPool()
	lifecycleRoots.AddCert(lifecycle.Certificate())
	execdRoots.AddCert(execd.Certificate())
	policy := TLSConfig{LifecycleRootCAs: lifecycleRoots, LifecycleServerName: lifecycleName, ExecdRootCAs: execdRoots}
	newProvider := func(policy TLSConfig) *Provider {
		return testProvider(t, Config{URL: lifecycle.URL, APIKey: "lifecycle-key", TLS: &policy})
	}
	unknownCA := x509.UnknownAuthorityError{}
	hostnameErr := x509.HostnameError{}
	untrustedLifecycle := policy
	untrustedLifecycle.LifecycleRootCAs = execdRoots
	if _, err := newProvider(untrustedLifecycle).Get(t.Context(), "guest"); !errors.As(err, &unknownCA) {
		t.Fatalf("lifecycle with execd roots: want unknown authority, got %v", err)
	}
	wrongLifecycleName := policy
	wrongLifecycleName.LifecycleServerName = "wrong.example"
	if _, err := newProvider(wrongLifecycleName).Get(t.Context(), "guest"); !errors.As(err, &hostnameErr) {
		t.Fatalf("lifecycle with wrong name: want hostname error, got %v", err)
	}
	if n := lifecycleHits.Load(); n != 0 {
		t.Fatalf("unverified lifecycle received %d requests", n)
	}

	p := newProvider(policy)
	if got, err := p.Get(t.Context(), "guest"); err != nil || got.ID != "guest" {
		t.Fatalf("pinned lifecycle Get: %+v, %v", got, err)
	}
	if _, err := p.Get(t.Context(), "redirect"); err == nil || !strings.Contains(err.Error(), "redirects are not allowed") {
		t.Fatalf("pinned lifecycle redirect: got %v", err)
	}
	command := workspace.Command{Argv: []string{"fixture-command"}}
	untrustedExecd := policy
	untrustedExecd.ExecdRootCAs = lifecycleRoots
	if _, err := newProvider(untrustedExecd).Run(t.Context(), "guest", command); !errors.As(err, &unknownCA) {
		t.Fatalf("execd with lifecycle roots: want unknown authority, got %v", err)
	}
	for _, tr := range fixtureTransports(p) {
		dial := tr.DialContext
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if strings.HasPrefix(addr, "wrong.example:") {
				addr = execd.Listener.Addr().String()
			}
			return dial(ctx, network, addr)
		}
	}
	if _, err := p.Run(t.Context(), "wrong-name", command); !errors.As(err, &hostnameErr) {
		t.Fatalf("execd with wrong advertised name: want hostname error, got %v", err)
	}
	if _, err := p.Run(t.Context(), "plain", command); !errors.Is(err, errHTTPSRequired) {
		t.Fatalf("explicit execd plaintext: got %v", err)
	}
	if tls, plain := execdHits.Load(), plainHits.Load(); tls != 0 || plain != 0 {
		t.Fatalf("rejected requests reached execd: TLS=%d plaintext=%d", tls, plain)
	}
	if result, err := p.Run(t.Context(), "guest", command); err != nil || result.ExitCode != 0 || execdHits.Load() != 1 {
		t.Fatalf("separate execd TLS: %+v, %v (hits %d)", result, err, execdHits.Load())
	}
}

func lifecycleTestCertificate(t *testing.T, name string) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	cert := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		DNSNames: []string{name},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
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

func TestDirectOpenSandboxTLS(t *testing.T) {
	// net/http caches its first proxy environment lookup per process.
	const child = "AGENT_BOARD_TEST_DIRECT_OPENSANDBOX_CHILD"
	if os.Getenv(child) != "1" {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestDirectOpenSandboxTLS$", "-test.v")
		cmd.Env = append(os.Environ(), child+"=1")
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("isolated proxy test: %v\n%s", err, output)
		}
		return
	}
	var proxyHits atomic.Int32
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			t.Errorf("proxy received %s, want CONNECT", r.Method)
		}
		proxyHits.Add(1)
		http.Error(w, "decoy proxy", http.StatusBadGateway)
	}))
	defer proxy.Close()
	t.Setenv("HTTPS_PROXY", proxy.URL)
	t.Setenv("HTTP_PROXY", proxy.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	t.Setenv("OPEN_SANDBOX_API_KEY", "ambient-decoy")
	const (
		controlHost = "control.example.com"
		execdHost   = "execd.example.com"
		handle      = "fixture-handle"
	)
	for _, tc := range []struct{ name, key string }{{"configured", "fixture-control-key"}, {"empty", ""}} {
		t.Run(tc.name, func(t *testing.T) {
			var reserved atomic.Bool
			var runs, interrupts atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				hostname, port, _ := net.SplitHostPort(r.Host)
				key := r.Header.Values("OPEN-SANDBOX-API-KEY")
				switch hostname {
				case controlHost:
					if tc.key == "" && len(key) != 0 || tc.key != "" && (len(key) != 1 || key[0] != tc.key) {
						t.Errorf("%s: did not use exactly the configured lifecycle authentication", r.URL.Path)
					}
					switch r.URL.Path {
					case "/v1/sandboxes/guest":
						_ = json.NewEncoder(w).Encode(map[string]any{"id": "guest", "expiresAt": time.Now().Add(time.Minute)})
					case "/v1/sandboxes/guest/endpoints/44772":
						if r.URL.Query().Get("use_server_proxy") != "false" {
							t.Error("endpoint resolution did not select the direct data plane")
						}
						_ = json.NewEncoder(w).Encode(map[string]any{
							"endpoint": net.JoinHostPort(execdHost, port) + "/execd",
							"headers": map[string]string{
								"X-Execd-Access-Token": "fixture-execd-token",
								"oPeN-SaNdBoX-aPi-kEy": "must-not-reach-execd",
							},
						})
					default:
						t.Errorf("unexpected control operation %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
					}
				case execdHost:
					if len(key) != 0 || r.Header.Get("X-Execd-Access-Token") != "fixture-execd-token" {
						t.Errorf("%s %s: execd did not receive only its scoped credential", r.Method, r.URL.Path)
					}
					switch r.Method + " " + r.URL.Path {
					case "POST /execd/command":
						if runs.Add(1) == 1 && !reserved.Load() {
							t.Error("command reached execd before the submission hook")
						}
						w.Header().Set("Content-Type", "text/event-stream")
						_, _ = fmt.Fprintf(w, "data: {\"type\":\"init\",\"text\":%q}\n\ndata: {\"type\":\"stdout\",\"text\":\"output\"}\n\ndata: {\"type\":\"execution_complete\",\"exit_code\":0}\n\n", handle)
					case "GET /execd/ping":
					case "DELETE /execd/command":
						if r.URL.Query().Get("id") != handle {
							t.Error("stop used a different command handle")
						}
						interrupts.Add(1)
						w.WriteHeader(http.StatusNoContent)
					case "GET /execd/command/status/" + handle:
						_ = json.NewEncoder(w).Encode(map[string]any{"id": handle, "running": false, "finished_at": time.Now()})
					default:
						t.Errorf("unexpected execd operation %s %s", r.Method, r.URL.Path)
						http.NotFound(w, r)
					}
				default:
					t.Errorf("unexpected HTTPS host %q", hostname)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			target := strings.Replace(server.URL, "127.0.0.1", controlHost, 1)
			p := testProvider(t, Config{URL: target, APIKey: tc.key})
			configureFixtureTransport(p, server, "")
			fixtureAddr := server.Listener.Addr().String()
			_, port, _ := net.SplitHostPort(fixtureAddr)
			controlAddr, execdAddr := net.JoinHostPort(controlHost, port), net.JoinHostPort(execdHost, port)
			for _, tr := range fixtureTransports(p) {
				dial := tr.DialContext
				tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
					switch addr {
					case controlAddr, execdAddr:
						addr = fixtureAddr
					case proxy.Listener.Addr().String():
					default:
						return nil, fmt.Errorf("unexpected fixture dial %s", addr)
					}
					return dial(ctx, network, addr)
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			probeTransport := fixtureTransports(p)[0].Clone()
			probeTransport.Proxy = http.ProxyFromEnvironment
			probe := &http.Client{Transport: probeTransport}
			defer probe.CloseIdleConnections()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
			if err != nil {
				t.Fatal(err)
			}
			prior := proxyHits.Load()
			if response, err := probe.Do(request); err == nil {
				_ = response.Body.Close()
				t.Fatal("proxy positive control unexpectedly reached the HTTPS destination")
			}
			if got := proxyHits.Load(); got != prior+1 {
				t.Fatalf("positive control made %d proxy requests, want one", got-prior)
			}
			if result, err := p.Get(ctx, "guest"); err != nil || result.ID != "guest" {
				t.Fatalf("Get returned %+v, %v", result, err)
			}
			argv := []string{"fixture-command"}
			var started string
			result, err := p.RunAttempt(ctx, "guest", workspace.Command{Argv: argv}, func() error {
				reserved.Store(true)
				return nil
			}, func(id string) error {
				started = id
				return nil
			})
			if err != nil || result.ExitCode != 0 || started != handle {
				t.Fatalf("RunAttempt returned %+v, %v with handle %q", result, err, started)
			}
			if stopped, err := p.StopCommand(ctx, "guest", started); err != nil || !stopped || interrupts.Load() != 1 {
				t.Fatalf("StopCommand returned %t, %v; interrupts=%d", stopped, err, interrupts.Load())
			}
			if output, err := p.RunApproved(ctx, "guest", argv, 100); err != nil || string(output) != "output" || runs.Load() != 2 {
				t.Fatalf("RunApproved returned %q, %v; total runs=%d", output, err, runs.Load())
			}
			if got := proxyHits.Load(); got != prior+1 {
				t.Fatalf("direct clients made %d proxy requests", got-prior-1)
			}
		})
	}
}

func TestRunReportsExactExitAfterLargeProviderOutput(t *testing.T) {
	var posts atomic.Int32
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/sandboxes/guest/endpoints/44772", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]string{"endpoint": "http://" + r.Host + "/execd"})
	})
	mux.HandleFunc("POST /execd/command", func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := io.WriteString(w, `{"type":"stdout","text":"`); err != nil {
			return
		}
		// Model a provider-valid fragment just above the former 8 MiB wire
		// cap without allocating a copy of the full payload in the fixture.
		chunk := strings.Repeat(`\u0000`, 16<<10)
		for range 96 {
			if _, err := io.WriteString(w, chunk); err != nil {
				return
			}
		}
		_, _ = io.WriteString(w, "\"}\n\n{\"type\":\"error\",\"error\":{\"ename\":\"CommandExecError\",\"exit_code\":37}}\n\n")
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	p := testProvider(t, Config{URL: server.URL, AllowLoopbackHTTP: true})
	result, err := p.Run(t.Context(), "guest", workspace.Command{Argv: []string{"fixture-command"}})
	if err != nil || result.ExitCode != 37 || posts.Load() != 1 {
		t.Fatalf("large-output Run = %+v, %v; POSTs=%d; want exit 37 from one POST", result, err, posts.Load())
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
		if dialAddr != "" {
			dial := tr.DialContext
			tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return dial(ctx, network, dialAddr)
			}
		}
	}
}
