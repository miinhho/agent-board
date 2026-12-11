package a2ahttp_test

import (
	"crypto/sha256"
	"crypto/x509"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
)

func TestPushEnrollmentRejectsRelayAliases(t *testing.T) {
	enrollment, err := a2ahttp.NewPushEnrollment("https://relay.example/notify")
	must(t, err)
	scope := a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: "https://provider.example/agent", URL: "https://RELAY.example.:443/%6Eotify"}
	pin := sha256.Sum256([]byte("fixture"))
	if err := enrollment.Add(scope, pin, pin); err == nil {
		t.Fatal("accepted the relay's own callback as a push destination")
	}
	scope.URL = "https://receiver.example/notify"
	must(t, enrollment.Add(scope, pin, pin))
}

func TestPushPeerPinPrecedesHTTP(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	pin := sha256.Sum256(server.Certificate().Raw)
	bad := pin
	bad[0] ^= 1
	for _, expected := range [][sha256.Size]byte{bad, pin} {
		enrollment, err := a2ahttp.NewPushEnrollment("https://relay.example/notify")
		must(t, err)
		must(t, enrollment.Add(a2ahttp.PushScope{Namespace: "red", Capability: "agent", Upstream: server.URL + "/provider", URL: server.URL + "/notify"}, expected, expected))
		peers := enrollment.Transport(roots)
		t.Cleanup(peers.CloseIdleConnections)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/notify", strings.NewReader("push credential fixture"))
		must(t, err)
		res, err := peers.RoundTrip(req)
		if expected == bad {
			if err == nil || requests.Load() != 0 {
				t.Fatal("a trusted but unpinned leaf received HTTP")
			}
			continue
		}
		must(t, err)
		must(t, res.Body.Close())
		if res.StatusCode != http.StatusNoContent || requests.Load() != 1 {
			t.Fatal("the exact enrolled leaf did not receive HTTP")
		}
	}
}
