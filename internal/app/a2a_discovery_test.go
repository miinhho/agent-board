package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"go.uber.org/fx"
)

type followUpAgent struct{ a2asrv.RequestHandler }

func (followUpAgent) SendMessage(_ context.Context, req *a2a.SendMessageRequest) (a2a.SendMessageResult, error) {
	task := &a2a.Task{ID: "provider-task", ContextID: "conversation", Status: a2a.TaskStatus{State: a2a.TaskStateInputRequired}}
	if req.Message.TaskID != "" {
		if req.Message.TaskID != task.ID || req.Message.ContextID != task.ContextID {
			return nil, a2a.ErrTaskNotFound
		}
		task.Status.State = a2a.TaskStateWorking
	}
	return task, nil
}
func (followUpAgent) GetTask(_ context.Context, req *a2a.GetTaskRequest) (*a2a.Task, error) {
	if req.ID != "provider-task" {
		return nil, a2a.ErrTaskNotFound
	}
	return &a2a.Task{ID: req.ID, ContextID: "conversation", Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}, Artifacts: []*a2a.Artifact{{ID: "answer", Parts: a2a.ContentParts{a2a.NewTextPart("approved")}}}}, nil
}

func TestGatewayDiscoveredAgentBlockingFollowUp(t *testing.T) {
	mux := http.NewServeMux()
	provider := httptest.NewServer(mux)
	t.Cleanup(provider.Close)
	endpoint := provider.URL + "/agent"
	mux.Handle("/.well-known/agent-card.json", a2asrv.NewStaticAgentCardHandler(&a2a.AgentCard{Name: "Approvals", Description: "Review an approval", Version: "1", DefaultInputModes: []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{}, SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(endpoint, a2a.TransportProtocolJSONRPC)}}))
	mux.Handle("/agent", a2asrv.NewJSONRPCHandler(followUpAgent{}))
	op := identity.Actor{Namespace: "approval", Principal: identity.Principal{SubjectID: "operator", Kind: identity.User}}
	token := strings.Repeat("s", 32)
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
		HTTPListen: "127.0.0.1:0", A2A: map[string]a2aRoute{"/approvals": {Namespace: op.Namespace, CapabilityID: "approval"}},
		A2ACards: []a2aCardSettings{{Namespace: op.Namespace, Operator: testPrincipal(op.Principal), UpstreamID: "provider", CardURL: provider.URL + "/.well-known/agent-card.json", ApprovedEndpoints: []string{endpoint}}},
	}}, []fixtureCredential{{Token: token, Principal: op}}, op)
	var web *gatewayHTTP
	client := gatewayv1.NewGatewayServiceClient(testConnection(t, startRole(t, Gateway, cfg, fx.Populate(&web))))
	ctx := outgoingCredential(t.Context(), token)
	_, err := client.PutCapability(ctx, &gatewayv1.PutCapabilityRequest{Namespace: op.Namespace, Capability: &gatewayv1.Capability{Id: "approval", Protocol: gatewayv1.Protocol_PROTOCOL_A2A, UpstreamId: "provider", Permission: "review"}})
	mustWork(t, err)
	_, err = client.SetGrant(ctx, &gatewayv1.SetGrantRequest{Namespace: op.Namespace, Grant: &gatewayv1.Grant{PrincipalKind: "user", SubjectId: op.SubjectID, Permission: "review"}, Allowed: true})
	mustWork(t, err)
	send := func(id a2a.TaskID, message string) *a2a.Task {
		t.Helper()
		body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":%q,"role":"ROLE_USER","taskId":%q,"parts":[{"text":%q}]}}}`, message, id, message)
		r, err := http.NewRequestWithContext(t.Context(), "POST", "http://"+web.address.String()+"/approvals", strings.NewReader(body))
		mustWork(t, err)
		r.Header.Set("Content-Type", "application/json")
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("A2A-Version", "1.0")
		res, err := http.DefaultClient.Do(r)
		mustWork(t, err)
		defer func() { _ = res.Body.Close() }()
		var reply struct {
			Result struct{ Task *a2a.Task }
			Error  json.RawMessage
		}
		mustWork(t, json.NewDecoder(res.Body).Decode(&reply))
		if res.StatusCode != 200 || reply.Result.Task == nil || reply.Error != nil {
			t.Fatalf("send failed: %d %s", res.StatusCode, reply.Error)
		}
		return reply.Result.Task
	}
	created := send("", "initiate")
	if created.ID == "" || created.ID == "provider-task" || created.Status.State != a2a.TaskStateInputRequired {
		t.Fatalf("expected interrupted local task: %+v", created)
	}
	done := send(created.ID, "confirm")
	if done.ID != created.ID || done.Status.State != a2a.TaskStateCompleted || len(done.Artifacts) != 1 || len(done.Artifacts[0].Parts) != 1 || done.Artifacts[0].Parts[0].Content != a2a.Text("approved") {
		t.Fatalf("blocking follow-up lost task or artifact: %+v", done)
	}
}

func TestGatewayDiscoveryDoesNotWriteBeforeHTTPBind(t *testing.T) {
	ctx := t.Context()
	op := identity.Actor{Namespace: "approval", Principal: identity.Principal{SubjectID: "operator", Kind: identity.User}}
	const capID, upstreamID = "approval", "provider"
	mux := http.NewServeMux()
	provider := httptest.NewServer(mux)
	t.Cleanup(provider.Close)
	replacement := provider.URL + "/replacement"
	mux.Handle("/card", a2asrv.NewStaticAgentCardHandler(&a2a.AgentCard{
		Name: "Approvals", Description: "Review an approval", Version: "1",
		DefaultInputModes: []string{"text/plain"}, DefaultOutputModes: []string{"text/plain"}, Skills: []a2a.AgentSkill{},
		SupportedInterfaces: []*a2a.AgentInterface{a2a.NewAgentInterface(replacement, a2a.TransportProtocolJSONRPC)},
	}))
	cfg := fixtureAdmission(serviceSettings{DataDir: t.TempDir(), Gateway: &gatewaySettings{
		A2ACards: []a2aCardSettings{{Namespace: op.Namespace, Operator: testPrincipal(op.Principal), UpstreamID: upstreamID, CardURL: provider.URL + "/card", ApprovedEndpoints: []string{replacement}}},
	}}, []fixtureCredential{{Token: strings.Repeat("s", 32), Principal: op}}, op)
	route := gateway.A2ATaskRoute{Endpoint: provider.URL + "/original", UpstreamID: "original-task", ContextID: "original-context"}
	taskID := func() string {
		store, err := gateway.OpenSQLite(ctx, cfg.database("gateway"))
		mustWork(t, err)
		defer func() { mustWork(t, store.Close()) }()
		mustWork(t, store.PutUpstream(ctx, op.Namespace, gateway.Upstream{ID: upstreamID, Protocol: gateway.A2A, Endpoint: route.Endpoint}))
		mustWork(t, store.PutCapability(ctx, op.Namespace, gateway.Capability{ID: capID, Protocol: gateway.A2A, UpstreamID: upstreamID, Permission: "review"}))
		mustWork(t, store.SetGrant(ctx, op.Namespace, gateway.Grant{Kind: op.Kind, SubjectID: op.SubjectID, Permission: "review"}, true))
		id, err := gateway.NewService(store, nil).BindA2ATask(ctx, op, capID, route)
		mustWork(t, err)
		return id
	}()

	occupied, err := (&net.ListenConfig{}).Listen(ctx, "tcp", "127.0.0.1:0")
	mustWork(t, err)
	t.Cleanup(func() { _ = occupied.Close() })
	cfg.Gateway.HTTPListen = occupied.Addr().String()
	start := func() error {
		t.Helper()
		options, err := configuredOptions(Config{Role: Gateway, Listen: "127.0.0.1:0", ConfigFile: writeTestSettings(t, cfg)})
		mustWork(t, err)
		app := fx.New(options, fx.NopLogger)
		err = app.Start(ctx)
		if err == nil {
			mustWork(t, app.Stop(ctx))
		}
		return err
	}
	var bindErr *net.OpError
	if err := start(); !errors.As(err, &bindErr) || bindErr.Op != "listen" || bindErr.Addr == nil || bindErr.Addr.String() != cfg.Gateway.HTTPListen {
		t.Fatalf("expected failed HTTP bind, got %v", err)
	}
	store, err := gateway.OpenSQLite(ctx, cfg.database("gateway"))
	mustWork(t, err)
	t.Cleanup(func() { mustWork(t, store.Close()) })
	got, err := gateway.NewService(store, nil).ResolveA2ATask(ctx, op, capID, taskID)
	if err != nil || got != route {
		t.Fatalf("failed HTTP bind changed the original Task route: (%+v, %v), want %+v", got, err, route)
	}

	mustWork(t, occupied.Close())
	cfg.Gateway.A2ACards[0].CardURL = provider.URL + "/missing-card"
	if err := start(); !errors.Is(err, gateway.ErrUpstream) {
		t.Fatalf("expected card discovery failure, got %v", err)
	}
	rebound, err := (&net.ListenConfig{}).Listen(ctx, "tcp", cfg.Gateway.HTTPListen)
	if err != nil {
		t.Fatalf("failed discovery leaked the Gateway HTTP listener: %v", err)
	}
	mustWork(t, rebound.Close())
}
