//go:build ignore

// Populate real service state shared by the four packaged consumer checks.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	ex "github.com/miinhho/agent-board/gen/go/execution/v1"
	gw "github.com/miinhho/agent-board/gen/go/gateway/v1"
	ws "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
)

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

const namespace = "sdk-smoke"

// Seed real attempt history before the application workers start, without a
// production adapter that can emit these outcomes.
func seedAdmissionHistory(ctx context.Context, path string) {
	store := must(execution.OpenSQLiteStore(ctx, path))
	defer store.Close()
	owner := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: "sdk-consumer"}}
	vars := make(map[string]string)
	for _, fixture := range []struct {
		name   string
		reason execution.AttemptReason
	}{
		{"DENIED", execution.AttemptAdmissionDenied},
		{"UNAVAILABLE", execution.AttemptAdmissionUnavailable},
	} {
		task := must(store.CreateTask(ctx, owner, fixture.name, execution.TaskSpec{
			WorkspaceID: "fixture-admission-history", Argv: []string{"fixture-admission-history"},
			Schedule: execution.Schedule{Kind: execution.ScheduleManual}, RunTimeout: time.Minute,
			AttemptTimeout: 10 * time.Second, MaxFailures: 1,
		}, nil))
		run := must(store.StartRun(ctx, owner, task.ID, fixture.name, nil, nil))
		claim := must(store.Claim(ctx, 1, false))
		if claim.Run.ID != run.ID || claim.Attempt.ID == "" {
			log.Fatalf("admission fixture claimed Run %q, want %q", claim.Run.ID, run.ID)
		}
		must(store.CompleteAttempt(ctx, claim.AttemptInput, execution.Outcome{}, &execution.AttemptNotSubmitted{
			Owner: owner, RunID: run.ID, WorkspaceID: task.Spec.WorkspaceID,
			AttemptID: claim.Attempt.ID, Reason: fixture.reason,
		}))
		if _, _, err := store.CancelRun(ctx, owner, run.ID); err != nil {
			log.Fatal(err)
		}
		vars["AGENT_BOARD_VERIFY_ADMISSION_"+fixture.name] = run.ID
	}
	if err := json.NewEncoder(os.Stdout).Encode(vars); err != nil {
		log.Fatal(err)
	}
}

func main() {
	console := os.Getenv("AGENT_BOARD_VERIFY_CONSOLE") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if len(os.Args) == 3 && os.Args[1] == "--admission-history" {
		seedAdmissionHistory(ctx, os.Args[2])
		return
	}
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+os.Getenv("AGENT_BOARD_SDK_TOKEN"))
	transport := must(credentials.NewClientTLSFromFile(os.Getenv("AGENT_BOARD_SDK_CA"), ""))
	conn := must(grpc.NewClient(os.Getenv("AGENT_BOARD_SDK_ENDPOINT"), grpc.WithTransportCredentials(transport)))
	defer conn.Close()
	tools := mcp.NewServer(&mcp.Implementation{Name: "sdk-fixture", Version: "1"}, nil)
	type Echo struct {
		Text string `json:"text"`
	}
	mcp.AddTool(tools, &mcp.Tool{Name: "echo"}, func(_ context.Context, _ *mcp.CallToolRequest, input Echo) (*mcp.CallToolResult, Echo, error) {
		return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: input.Text}}}, input, nil
	})
	mcp.AddTool(tools, &mcp.Tool{Name: "fail"}, func(_ context.Context, _ *mcp.CallToolRequest, _ Echo) (*mcp.CallToolResult, Echo, error) {
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: "fixture tool failure"}}}, Echo{}, nil
	})
	if console {
		mcp.AddTool(tools, &mcp.Tool{Name: "echo-v2"}, func(_ context.Context, _ *mcp.CallToolRequest, input Echo) (*mcp.CallToolResult, Echo, error) {
			output := Echo{Text: "revision two: " + input.Text}
			return &mcp.CallToolResult{Content: []mcp.Content{&mcp.TextContent{Text: output.Text}}}, output, nil
		})
	}
	upstream := httptest.NewServer(mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return tools }, nil))
	defer upstream.Close()
	registry := gw.NewGatewayServiceClient(conn)
	schema := []byte(`{"type":"object"}`)
	must(registry.PutUpstream(ctx, &gw.PutUpstreamRequest{Namespace: namespace, Upstream: &gw.Upstream{Id: "sdk-upstream", Endpoint: upstream.URL, Protocol: gw.Protocol_PROTOCOL_MCP}}))
	server := &gw.VirtualServer{Id: "sdk-tools"}
	for _, name := range []string{"echo", "fail"} {
		must(registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: &gw.Capability{Id: name, Revision: "r1", UpstreamId: "sdk-upstream", Protocol: gw.Protocol_PROTOCOL_MCP, UpstreamTool: name, Permission: "echo", InputSchemaJson: schema, OutputSchemaJson: schema}}))
		server.Tools = append(server.Tools, &gw.ToolBinding{Alias: name, CapabilityId: name, Revision: "r1"})
	}
	must(registry.PutVirtualServer(ctx, &gw.PutVirtualServerRequest{Namespace: namespace, VirtualServer: server}))
	must(registry.SetGrant(ctx, &gw.SetGrantRequest{Namespace: namespace, Grant: &gw.Grant{PrincipalKind: "user", SubjectId: "sdk-consumer", Permission: "echo"}, Allowed: true}))
	workspaces := ws.NewWorkspaceServiceClient(conn)
	space := must(workspaces.CreateWorkspace(ctx, &ws.CreateWorkspaceRequest{Namespace: namespace, OperationId: "fixture-space"})).GetWorkspace().GetId()
	foreignSpace := must(workspaces.CreateWorkspace(ctx, &ws.CreateWorkspaceRequest{Namespace: "sdk-other", OperationId: "fixture-space"})).GetWorkspace().GetId()
	if foreignSpace == "" || foreignSpace == space {
		log.Fatalf("fixture must create distinct Workspace bindings in both namespaces: %q, %q", space, foreignSpace)
	}
	executionConn := conn
	if address := os.Getenv("AGENT_BOARD_SDK_EXECUTION_ENDPOINT"); address != "" {
		executionConn = must(grpc.NewClient(address, grpc.WithTransportCredentials(transport)))
		defer executionConn.Close()
	}
	execution := ex.NewExecutionServiceClient(executionConn)
	task := must(execution.CreateTask(ctx, &ex.CreateTaskRequest{Namespace: namespace, OperationId: "fixture-task", Spec: &ex.TaskSpec{WorkspaceId: space, Argv: []string{"sdk-finish"}, Schedule: &ex.Schedule{Kind: ex.ScheduleKind_SCHEDULE_KIND_MANUAL}}})).GetTask().GetId()
	vars := map[string]string{"AGENT_BOARD_SDK_TASK": task, "AGENT_BOARD_SDK_WORKSPACE": space}
	if console {
		vars["AGENT_BOARD_VERIFY_FOREIGN_WORKSPACE"] = foreignSpace
		seedA2AFixtures(ctx, registry, namespace)
		var targets map[string]string
		if err := json.Unmarshal([]byte(os.Getenv("AGENT_BOARD_VERIFY_RUNTIME_REVISIONS")), &targets); err != nil {
			log.Fatal(err)
		}
		for _, revision := range []string{"r1", "r2", "r3"} {
			target := targets[revision]
			if revision == "r3" {
				target = targets["r1"]
			}
			must(registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: &gw.Capability{
				Id: "runtime-marker", Revision: revision, Permission: "fixture-runtime", InputSchemaJson: schema, OutputSchemaJson: schema,
				Command: &gw.CommandTarget{Id: "registered-marker", Revision: target},
			}}))
		}
		for _, subject := range []string{"sdk-consumer", "console-runtime-operator"} {
			must(registry.SetGrant(ctx, &gw.SetGrantRequest{Namespace: namespace, Grant: &gw.Grant{
				PrincipalKind: "user", SubjectId: subject, Permission: "fixture-runtime",
			}, Allowed: true}))
		}
		must(registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: &gw.Capability{Id: "revocable-echo", Revision: "r1", UpstreamId: "sdk-upstream", Protocol: gw.Protocol_PROTOCOL_MCP, UpstreamTool: "echo", Permission: "fixture-revocable", InputSchemaJson: schema, OutputSchemaJson: schema}}))
		must(registry.SetGrant(ctx, &gw.SetGrantRequest{Namespace: namespace, Grant: &gw.Grant{PrincipalKind: "user", SubjectId: "sdk-consumer", Permission: "fixture-revocable"}, Allowed: true}))
		const permission = "fixture-live-mcp"
		for _, capability := range []*gw.Capability{
			{Id: "console-probe", Revision: "r1", UpstreamTool: "echo", InputSchemaJson: schema, OutputSchemaJson: schema},
			{Id: "console-probe", Revision: "r2", UpstreamTool: "echo-v2", InputSchemaJson: schema, OutputSchemaJson: schema},
			{Id: "console-legacy-echo", UpstreamTool: "echo"},
		} {
			capability.UpstreamId = "sdk-upstream"
			capability.Protocol = gw.Protocol_PROTOCOL_MCP
			capability.Permission = permission
			must(registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: capability}))
		}
		must(registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: &gw.Capability{Id: "console-hidden-probe", Revision: "r1", UpstreamId: "sdk-upstream", Protocol: gw.Protocol_PROTOCOL_MCP, UpstreamTool: "echo-v2", Permission: "fixture-hidden-mcp", InputSchemaJson: schema, OutputSchemaJson: schema}}))
		for _, publication := range []*gw.VirtualServer{
			{Id: "console-mcp", Tools: []*gw.ToolBinding{
				{Alias: "published-echo", CapabilityId: "console-probe", Revision: "r1"},
			}},
			{Id: "console-mcp-legacy", Tools: []*gw.ToolBinding{
				{Alias: "legacy-echo", CapabilityId: "console-legacy-echo"},
				{Alias: "replaceable-echo", CapabilityId: "console-probe", Revision: "r1"},
				{Alias: "hidden-probe", CapabilityId: "console-hidden-probe", Revision: "r1"},
			}},
		} {
			must(registry.PutVirtualServer(ctx, &gw.PutVirtualServerRequest{Namespace: namespace, VirtualServer: publication}))
		}
		must(registry.SetGrant(ctx, &gw.SetGrantRequest{Namespace: namespace, Grant: &gw.Grant{PrincipalKind: "user", SubjectId: "sdk-consumer", Permission: permission}, Allowed: true}))
	}
	for _, op := range []string{"FIRST", "SECOND"} {
		vars["AGENT_BOARD_SDK_"+op] = must(execution.StartRun(ctx, &ex.StartRunRequest{Namespace: namespace, TaskId: task, OperationId: op, Input: bytes.Repeat([]byte{0, 255, 128, 65}, 65537)})).GetRun().GetId()
	}
	if err := json.NewEncoder(os.Stdout).Encode(vars); err != nil {
		log.Fatal(err)
	}
	// The launcher closes stdin after the consumer finishes using the MCP upstream.
	_, _ = io.Copy(io.Discard, os.Stdin)
}

func seedA2AFixtures(ctx context.Context, initial gw.GatewayServiceClient, namespace string) {
	origin := os.Getenv("AGENT_BOARD_VERIFY_A2A_ORIGIN")
	transport := must(credentials.NewClientTLSFromFile(os.Getenv("AGENT_BOARD_SDK_CA"), ""))
	conn := must(grpc.NewClient(os.Getenv("AGENT_BOARD_VERIFY_A2A_REPLACEMENT"), grpc.WithTransportCredentials(transport)))
	defer conn.Close()
	for _, target := range []struct {
		registry gw.GatewayServiceClient
		fixture  string
	}{{initial, "initial"}, {gw.NewGatewayServiceClient(conn), "replacement"}} {
		for _, entry := range []struct{ id, provider string }{
			{"console-a2a", target.fixture}, {"console-a2a-message", "message"},
		} {
			const protocol = gw.Protocol_PROTOCOL_A2A
			upstream := "fixture-" + entry.provider
			must(target.registry.PutUpstream(ctx, &gw.PutUpstreamRequest{Namespace: namespace, Upstream: &gw.Upstream{
				Id: upstream, Protocol: protocol, Endpoint: origin + "/provider/" + entry.provider,
			}}))
			must(target.registry.PutCapability(ctx, &gw.PutCapabilityRequest{Namespace: namespace, Capability: &gw.Capability{
				Id: entry.id, Protocol: protocol, UpstreamId: upstream, Permission: "fixture-live-a2a",
			}}))
		}
		must(target.registry.SetGrant(ctx, &gw.SetGrantRequest{Namespace: namespace, Grant: &gw.Grant{
			PrincipalKind: "user", SubjectId: "sdk-consumer", Permission: "fixture-live-a2a",
		}, Allowed: true}))
	}
}
