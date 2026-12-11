package a2ahttp_test

import (
	"context"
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
	"github.com/miinhho/agent-board/internal/gateway/storage"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func TestDiscoveryRequiresOperatorApprovedCompatibleCard(t *testing.T) {
	store, err := storage.OpenSQLite(t.Context(), filepath.Join(t.TempDir(), "gateway.db"))
	must(t, err)
	t.Cleanup(func() { must(t, store.Close()) })
	operator := admin(alice.Namespace)
	s := gateway.NewService(store, func(_ context.Context, p identity.Actor) bool { return p == operator })
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	endpoint := server.URL + "/agent"
	approved := a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)
	var calls atomic.Int32
	mux.HandleFunc("/agent", func(w http.ResponseWriter, _ *http.Request) { calls.Add(1); w.WriteHeader(500) })
	card := func(path string, iface *a2a.AgentInterface) {
		c := &a2a.AgentCard{Name: "agent", Version: "1", Description: "read", DefaultInputModes: []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{}, SupportedInterfaces: []*a2a.AgentInterface{iface}}
		switch path {
		case "/auth":
			c.SecurityRequirements = a2a.SecurityRequirementsOptions{{"provider-auth": {}}}
		case "/extension":
			c.Capabilities.Extensions = []a2a.AgentExtension{{URI: "https://example.invalid/required", Required: true}}
		}
		mux.Handle(path, a2asrv.NewStaticAgentCardHandler(c))
	}
	card("/unapproved", a2a.NewAgentInterface(server.URL+"/other", a2a.TransportProtocolJSONRPC))
	old := *approved
	old.ProtocolVersion = "0.3"
	card("/old", &old)
	badPatch := *approved
	badPatch.ProtocolVersion = "1.0.bad"
	card("/bad-patch", &badPatch)
	approved.ProtocolVersion = "1.0.7"
	card("/binding", a2a.NewAgentInterface(endpoint, a2a.TransportProtocolHTTPJSON))
	card("/auth", approved)
	card("/extension", approved)
	card("/card", approved)
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/card", http.StatusTemporaryRedirect)
	})
	mux.HandleFunc("/forbidden", func(w http.ResponseWriter, _ *http.Request) { t.Error("unprivileged caller fetched a card") })
	spec := gateway.CardTarget{CardURL: server.URL + "/forbidden", ApprovedEndpoints: []string{endpoint}}
	targets := gateway.CardTargets{operator.Namespace: {"provider": spec}}
	registrar := gateway.NewCardRegistrar(s, targets, &http.Transport{})
	if _, err := registrar.RegisterA2ACard(t.Context(), alice, "provider"); !errors.Is(err, gateway.ErrForbidden) {
		t.Fatalf("nonoperator: %v", err)
	}
	other := operator
	other.Namespace = "other"
	if _, err := registrar.RegisterA2ACard(t.Context(), other, "provider"); !errors.Is(err, gateway.ErrForbidden) {
		t.Fatalf("operator in another namespace: %v", err)
	}
	register := func(target gateway.CardTarget) error {
		targets[operator.Namespace]["provider"] = target
		_, err := registrar.RegisterA2ACard(t.Context(), operator, "provider")
		return err
	}
	for _, path := range []string{"/unapproved", "/old", "/bad-patch", "/binding", "/auth", "/extension", "/redirect"} {
		spec.CardURL = server.URL + path
		if err := register(spec); err == nil {
			t.Fatalf("accepted incompatible card %s", path)
		}
	}
	spec.CardURL = server.URL + "/card"
	spec.RequireStreaming = true
	if err := register(spec); !errors.Is(err, gateway.ErrInvalid) {
		t.Fatalf("card lacking streaming: %v", err)
	}
	spec.RequireStreaming = false
	spec.RequirePush = true
	if err := register(spec); !errors.Is(err, gateway.ErrInvalid) {
		t.Fatalf("card lacking push: %v", err)
	}
	spec.RequirePush = false
	must(t, register(spec))
	allowAgent(t, s, alice)
	h, err := a2ahttp.NewHandler(s, "agent", principal(alice))
	must(t, err)
	ingress := httptest.NewServer(h)
	t.Cleanup(ingress.Close)
	invokeRPC(t, ingress.URL, "SendStreamingMessage", sendParams, -32004)
	if calls.Load() != 0 {
		t.Fatal("unsupported stream reached upstream")
	}
	must(t, s.PutUpstream(t.Context(), operator, gateway.Upstream{ID: "provider", Protocol: gateway.A2A, Endpoint: endpoint}))
	invokeRPC(t, ingress.URL, "SendStreamingMessage", sendParams, -32603)
	if calls.Load() != 1 {
		t.Fatal("explicit registration retained obsolete card capabilities")
	}
}
