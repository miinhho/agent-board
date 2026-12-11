package a2ahttp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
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
	svc := registry(t)
	operator := admin(alice.Namespace)
	discovery := gateway.NewCardRegistrar(svc, gateway.CardTargets{
		operator.Namespace: {"provider": {CardURL: provider.URL + "/.well-known/agent-card.json", ApprovedEndpoints: []string{endpoint}}},
	}, &http.Transport{})
	_, err := discovery.RegisterA2ACard(t.Context(), operator, "provider")
	must(t, err)
	allowAgent(t, svc, alice)
	handler, err := a2ahttp.NewHandler(svc, "agent", principal(alice))
	must(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	send := func(id a2a.TaskID, message string) *a2a.Task {
		t.Helper()
		params := fmt.Sprintf(`{"message":{"messageId":%q,"role":"ROLE_USER","taskId":%q,"parts":[{"text":%q}]}}`, message, id, message)
		var reply struct{ Task *a2a.Task }
		must(t, json.Unmarshal(invokeRPC(t, server.URL, "SendMessage", params, 0), &reply))
		if reply.Task == nil {
			t.Fatal("SendMessage returned no task")
		}
		return reply.Task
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
