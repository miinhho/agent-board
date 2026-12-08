//go:build ignore

// The fixture runner copies this source to a standalone Go module.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	agentboard "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	roots := x509.NewCertPool()
	require(roots.AppendCertsFromPEM(must(os.ReadFile(os.Getenv("AGENT_BOARD_SDK_CA")))), "invalid fixture CA")
	transport := &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}
	endpoint := os.Getenv("AGENT_BOARD_SDK_ENDPOINT")
	client := must(agentboard.Connect(endpoint, os.Getenv("AGENT_BOARD_SDK_TOKEN"), transport))
	defer client.Close()
	reply := must(client.InvokeCapability(ctx, "echo", "r1", []byte(`{"text":"go"}`)))
	require(!reply.Failed && string(reply.OutputJson) == `{"text":"go"}`, "wrong invocation: %v", reply)
	taskID, first, second := os.Getenv("AGENT_BOARD_SDK_TASK"), os.Getenv("AGENT_BOARD_SDK_FIRST"), os.Getenv("AGENT_BOARD_SDK_SECOND")
	page := must(client.ListRunIDs(ctx, taskID, "", 1))
	require(slices.Equal(page.RunIds, []string{first}) && page.NextAfterRunId != "", "wrong first page: %v", page)
	page = must(client.ListRunIDs(ctx, taskID, page.NextAfterRunId, 1))
	require(slices.Equal(page.RunIds, []string{second}) && page.NextAfterRunId == "", "wrong last page: %v", page)
	var input bytes.Buffer
	for chunk, err := range client.ReadRun(ctx, first, agentboard.RunInput) {
		if err != nil {
			log.Fatal(err)
		}
		input.Write(chunk)
	}
	require(bytes.Equal(input.Bytes(), bytes.Repeat([]byte{0, 255, 128, 65}, 65537)), "incomplete run input")
	conn := must(grpc.NewClient(endpoint, grpc.WithTransportCredentials(credentials.NewTLS(transport))))
	defer conn.Close()
	user := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+os.Getenv("AGENT_BOARD_SDK_TOKEN"))
	consumer := must(agentboard.Connect(endpoint, os.Getenv("AGENT_BOARD_SDK_WORKLOAD_TOKEN"), transport))
	defer consumer.Close()

	gateway := gatewayv1.NewGatewayServiceClient(conn)
	_, err := gateway.ListUpstreams(ctx, &gatewayv1.ListUpstreamsRequest{})
	require(status.Code(err) == codes.Unauthenticated, "Gateway unauthenticated status: %v", err)
	upstream := &gatewayv1.Upstream{Id: "go-consumer", Endpoint: "https://example.invalid/mcp", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}
	must(gateway.PutUpstream(user, &gatewayv1.PutUpstreamRequest{Upstream: upstream}))
	items := must(gateway.ListUpstreams(user, &gatewayv1.ListUpstreamsRequest{})).GetUpstreams()
	require(slices.ContainsFunc(items, func(got *gatewayv1.Upstream) bool { return proto.Equal(upstream, got) }),
		"Gateway did not persist upstream: %v", items)
	log.Println("Gateway: authenticated upstream round-trip and Unauthenticated status")

	const topic, sub, message = "go-topic", "go-subscription", "go-message"
	payload := []byte{0x00, 0xfe, 0x80, 0x41}
	if err := consumer.Subscribe(ctx, topic, sub); err != nil {
		log.Fatal(err)
	}
	if err := client.Publish(ctx, topic, message, payload); err != nil {
		log.Fatal(err)
	}
	delivery := must(consumer.Claim(ctx, sub))
	lease := delivery.GetLease()
	require(delivery.GetMessageId() == message && bytes.Equal(delivery.GetPayload(), payload) &&
		delivery.GetPublisherTenantId() == "sdk-smoke" && delivery.GetPublisherSubjectId() == "sdk-consumer" &&
		delivery.GetPublisherKind() == "user" && lease.GetSubscriptionId() == sub && lease.GetToken() != "",
		"Inbox returned incorrect claimed delivery: %v", delivery)
	if err := consumer.Ack(ctx, lease); err != nil {
		log.Fatal(err)
	}
	err = consumer.Ack(ctx, lease)
	require(status.Code(err) == codes.FailedPrecondition, "Inbox accepted a settled lease or returned the wrong status: %v", err)
	require(must(consumer.Claim(ctx, sub)) == nil,
		"Inbox redelivered after acknowledging")
	log.Println("Inbox: raw bytes, publisher, and lease round-trip")

	workspace := workspacev1.NewWorkspaceServiceClient(conn)
	space := must(workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{OperationId: "go-workspace"})).GetWorkspace()
	gotSpace := must(client.GetWorkspace(ctx, space.GetId()))
	seconds := must(strconv.ParseInt(os.Getenv("AGENT_BOARD_SDK_EXPIRY_SECONDS"), 10, 64))
	nanos := must(strconv.ParseInt(os.Getenv("AGENT_BOARD_SDK_EXPIRY_NANOS"), 10, 32))
	require(space.GetId() != "" && proto.Equal(space, gotSpace) && space.GetImage() == "sdk:fixture" &&
		space.GetState() == "Running" && space.GetExpiresAt().GetSeconds() == seconds && space.GetExpiresAt().GetNanos() == int32(nanos),
		"Workspace returned incorrect image, state, or timestamp: create=%v get=%v", space, gotSpace)
	log.Printf("Workspace: fixture-backed create/get, expiry seconds=%d nanos=%d", seconds, nanos)

	execution := executionv1.NewExecutionServiceClient(conn)
	argv := []string{"sdk-program", "argument with spaces"}
	timeout := durationpb.New(37*time.Second + 123*time.Millisecond)
	task := must(execution.CreateTask(user, &executionv1.CreateTaskRequest{OperationId: "go-task", Spec: &executionv1.TaskSpec{
		WorkspaceId: space.GetId(), Argv: argv, RunTimeout: timeout,
		Schedule: &executionv1.Schedule{Kind: executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL},
	}})).GetTask()
	gotTask := must(execution.GetTask(user, &executionv1.GetTaskRequest{TaskId: task.GetId()})).GetTask()
	require(task.GetId() != "" && proto.Equal(task, gotTask) && task.GetSpec().GetWorkspaceId() == space.GetId() &&
		slices.Equal(task.GetSpec().GetArgv(), argv) && proto.Equal(task.GetSpec().GetRunTimeout(), timeout) &&
		task.GetSpec().GetSchedule().GetKind() == executionv1.ScheduleKind_SCHEDULE_KIND_MANUAL && task.GetInitialRunId() == "",
		"Execution returned incorrect manual task: create=%v get=%v", task, gotTask)
	_, err = execution.GetTask(user, &executionv1.GetTaskRequest{TaskId: "no-such-sdk-task"})
	require(status.Code(err) == codes.NotFound, "Execution unknown task status: %v", err)
	log.Println("Execution: manual task round-trip and NotFound status")

	commandCtx, cancelCommand := context.WithCancel(user)
	defer cancelCommand()
	commandResult := make(chan error, 1)
	go func() {
		_, err := workspace.RunCommand(commandCtx, &workspacev1.RunCommandRequest{
			WorkspaceId: space.GetId(),
			Argv:        []string{"sdk-cancel"},
		})
		commandResult <- err
	}()
	startedClient := &http.Client{Timeout: 5 * time.Second}
	started := must(startedClient.Get(os.Getenv("AGENT_BOARD_SDK_COMMAND_STARTED_URL")))
	started.Body.Close()
	require(started.StatusCode == http.StatusNoContent, "Workspace command did not start: %s", started.Status)
	cancelCommand()
	err = <-commandResult
	require(status.Code(err) == codes.Canceled, "Workspace RunCommand cancellation status: %v", err)
	log.Println("Workspace: in-flight RunCommand returned Canceled")

	must(workspace.DeleteWorkspace(user, &workspacev1.DeleteWorkspaceRequest{WorkspaceId: space.GetId()}))
	_, err = workspace.GetWorkspace(user, &workspacev1.GetWorkspaceRequest{WorkspaceId: space.GetId()})
	require(status.Code(err) == codes.NotFound, "Workspace deleted resource status: %v", err)
	log.Println("Workspace: deletion and NotFound status")
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

func require(ok bool, format string, args ...any) {
	if !ok {
		log.Fatalf(format, args...)
	}
}
