//go:build ignore

// The fixture runner copies this source to a standalone Go module.
package main

import (
	"bytes"
	"context"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"time"

	executionv1 "github.com/miinhho/agent-board/gen/go/execution/v1"
	gatewayv1 "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	conn := must(grpc.NewClient(os.Getenv("AGENT_BOARD_SDK_ENDPOINT"), grpc.WithTransportCredentials(insecure.NewCredentials())))
	defer conn.Close()
	user := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+os.Getenv("AGENT_BOARD_SDK_TOKEN"))
	worker := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+os.Getenv("AGENT_BOARD_SDK_WORKLOAD_TOKEN"))

	gateway := gatewayv1.NewGatewayServiceClient(conn)
	_, err := gateway.ListUpstreams(ctx, &gatewayv1.ListUpstreamsRequest{})
	require(status.Code(err) == codes.Unauthenticated, "Gateway unauthenticated status: %v", err)
	upstream := &gatewayv1.Upstream{Id: "go-consumer", Endpoint: "https://example.invalid/mcp", Protocol: gatewayv1.Protocol_PROTOCOL_MCP}
	must(gateway.PutUpstream(user, &gatewayv1.PutUpstreamRequest{Upstream: upstream}))
	items := must(gateway.ListUpstreams(user, &gatewayv1.ListUpstreamsRequest{})).GetUpstreams()
	require(slices.ContainsFunc(items, func(got *gatewayv1.Upstream) bool { return proto.Equal(upstream, got) }),
		"Gateway did not persist upstream: %v", items)
	log.Println("Gateway: authenticated upstream round-trip and Unauthenticated status")

	inbox := inboxv1.NewInboxServiceClient(conn)
	const topic, sub, message = "go-topic", "go-subscription", "go-message"
	payload := []byte{0x00, 0xfe, 0x80, 0x41}
	must(inbox.Subscribe(worker, &inboxv1.SubscribeRequest{Topic: topic, SubscriptionId: sub}))
	must(inbox.Publish(user, &inboxv1.PublishRequest{Topic: topic, MessageId: message, Payload: payload}))
	delivery := must(inbox.Claim(worker, &inboxv1.ClaimRequest{SubscriptionId: sub})).GetDelivery()
	lease := delivery.GetLease()
	require(delivery.GetMessageId() == message && bytes.Equal(delivery.GetPayload(), payload) &&
		delivery.GetPublisherTenantId() == "sdk-smoke" && delivery.GetPublisherSubjectId() == "sdk-consumer" &&
		delivery.GetPublisherKind() == "user" && lease.GetSubscriptionId() == sub && lease.GetToken() != "",
		"Inbox returned incorrect claimed delivery: %v", delivery)
	must(inbox.Ack(worker, &inboxv1.AckRequest{Lease: lease}))
	_, err = inbox.Ack(worker, &inboxv1.AckRequest{Lease: lease})
	require(status.Code(err) == codes.FailedPrecondition, "Inbox accepted a settled lease or returned the wrong status: %v", err)
	require(must(inbox.Claim(worker, &inboxv1.ClaimRequest{SubscriptionId: sub})).GetDelivery() == nil,
		"Inbox redelivered after acknowledging")
	log.Println("Inbox: raw bytes, publisher, and lease round-trip")

	workspace := workspacev1.NewWorkspaceServiceClient(conn)
	space := must(workspace.CreateWorkspace(user, &workspacev1.CreateWorkspaceRequest{OperationId: "go-workspace"})).GetWorkspace()
	gotSpace := must(workspace.GetWorkspace(user, &workspacev1.GetWorkspaceRequest{WorkspaceId: space.GetId()})).GetWorkspace()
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
