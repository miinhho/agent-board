package a2ahttp_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestDiscoveryRequiresOperatorApprovedCompatibleCard(t *testing.T) {
	store, err := gateway.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.db"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	operator := admin(alice.Namespace)
	s := gateway.NewService(store, func(p identity.Actor) bool { return p == operator })
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	endpoint := server.URL + "/agent"
	approved := a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)
	var calls atomic.Int32
	mux.HandleFunc("/agent", func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(500) })
	card := func(path string, iface *a2a.AgentInterface, auth bool) {
		c := &a2a.AgentCard{Name: "agent", Version: "1", Description: "read", DefaultInputModes: []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{}, SupportedInterfaces: []*a2a.AgentInterface{iface}}
		if auth {
			c.SecurityRequirements = a2a.SecurityRequirementsOptions{{"provider-auth": {}}}
		}
		mux.Handle(path, a2asrv.NewStaticAgentCardHandler(c))
	}
	card("/unapproved", a2a.NewAgentInterface(server.URL+"/other", a2a.TransportProtocolJSONRPC), false)
	old := *approved
	old.ProtocolVersion = "0.3"
	card("/old", &old, false)
	badPatch := *approved
	badPatch.ProtocolVersion = "1.0.bad"
	card("/bad-patch", &badPatch, false)
	approved.ProtocolVersion = "1.0.7"
	card("/binding", a2a.NewAgentInterface(endpoint, a2a.TransportProtocolHTTPJSON), false)
	card("/auth", approved, true)
	card("/card", approved, false)
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/card", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/forbidden", func(w http.ResponseWriter, _ *http.Request) { t.Error("unprivileged caller fetched a card") })
	spec := gateway.CardRegistration{Operator: alice, UpstreamID: "provider", CardURL: server.URL + "/forbidden", ApprovedEndpoints: []string{endpoint}}
	if err := s.RegisterA2ACard(t.Context(), spec, nil); !errors.Is(err, gateway.ErrForbidden) {
		t.Fatalf("nonoperator: %v", err)
	}
	spec.Operator = operator
	spec.Operator.Namespace = "other"
	if err := s.RegisterA2ACard(t.Context(), spec, nil); !errors.Is(err, gateway.ErrForbidden) {
		t.Fatalf("operator in another namespace: %v", err)
	}
	spec.Operator = operator
	for _, path := range []string{"/unapproved", "/old", "/bad-patch", "/binding", "/auth", "/redirect"} {
		spec.CardURL = server.URL + path
		if err := s.RegisterA2ACard(t.Context(), spec, nil); err == nil {
			t.Fatalf("accepted incompatible card %s", path)
		}
	}
	spec.CardURL = server.URL + "/card"
	spec.RequireStreaming = true
	if err := s.RegisterA2ACard(t.Context(), spec, nil); !errors.Is(err, gateway.ErrInvalid) {
		t.Fatalf("card lacking streaming: %v", err)
	}
	spec.RequireStreaming = false
	spec.RequirePush = true
	if err := s.RegisterA2ACard(t.Context(), spec, nil); !errors.Is(err, gateway.ErrInvalid) {
		t.Fatalf("card lacking push: %v", err)
	}
	spec.RequirePush = false
	must(t, s.RegisterA2ACard(t.Context(), spec, nil))
	allowAgent(t, s, alice)
	h, err := a2ahttp.NewHandler(s, "agent", principal(alice))
	must(t, err)
	ingress := httptest.NewServer(h)
	t.Cleanup(ingress.Close)
	invokeRPC(t, ingress.URL, "SendStreamingMessage", sendParams, -32004)
	if calls.Load() != 0 {
		t.Fatal("unsupported stream reached upstream")
	}
	must(t, s.PutUpstream(t.Context(), spec.Operator, gateway.Upstream{ID: spec.UpstreamID, Protocol: gateway.A2A, Endpoint: endpoint}))
	invokeRPC(t, ingress.URL, "SendStreamingMessage", sendParams, -32603)
	if calls.Load() != 1 {
		t.Fatal("explicit registration retained obsolete card capabilities")
	}
}
