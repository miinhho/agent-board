package agentboard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	execution "github.com/miinhho/agent-board/gen/go/execution/v1"
	gateway "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inbox "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspace "github.com/miinhho/agent-board/gen/go/workspace/v1"
	agentboard "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type overflowingRun struct {
	execution.UnimplementedExecutionServiceServer
	input   []byte
	cancels atomic.Int32
}

func (s *overflowingRun) GetRun(_ context.Context, req *execution.GetRunRequest) (*execution.GetRunResponse, error) {
	if req.GetRunId() == "missing" {
		return nil, status.Error(codes.NotFound, "gone")
	}
	return nil, status.Error(codes.ResourceExhausted, "does not fit unary")
}

func (s *overflowingRun) ReadRun(req *execution.ReadRunRequest, stream grpc.ServerStreamingServer[execution.ReadRunResponse]) error {
	if req.GetPart() != execution.RunPart_RUN_PART_FULL {
		return status.Error(codes.InvalidArgument, "expected full snapshot")
	}
	state := "succeeded"
	if req.GetRunId() == "waiting" {
		state = "waiting"
	}
	data, err := proto.Marshal(&execution.Run{Id: req.GetRunId(), State: state, Input: s.input, ExitCode: proto.Int32(0)})
	if err != nil {
		return err
	}
	for len(data) != 0 {
		n := min(len(data), 256<<10)
		if err := stream.Send(&execution.ReadRunResponse{Data: data[:n]}); err != nil {
			return err
		}
		data = data[n:]
	}
	if req.GetRunId() == "failed-stream" {
		return status.Error(codes.DataLoss, "broken stream")
	}
	return nil
}

func (s *overflowingRun) CancelRun(context.Context, *execution.CancelRunRequest) (*execution.CancelRunResponse, error) {
	s.cancels.Add(1)
	return nil, status.Error(codes.Aborted, "unexpected cancellation")
}

func TestWaitRequiresCompleteSnapshotWithoutCancelingRun(t *testing.T) {
	server := grpc.NewServer()
	peer := &overflowingRun{input: bytes.Repeat([]byte{0xff}, (4<<20)+1)}
	execution.RegisterExecutionServiceServer(server, peer)
	app := newBoard(t, agentboard.Config{Execution: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	result, err := app.Execution.Runs.Wait(ctx, "complete", agentboard.WaitOptions{})
	if err != nil || result.ID != "complete" || result.ExitCode == nil || *result.ExitCode != 0 || !bytes.Equal(result.Input, peer.input) {
		t.Fatalf("Wait did not return the complete oversize snapshot: %v", err)
	}
	for _, tc := range []struct {
		id    string
		limit int
		code  codes.Code
	}{
		{"complete", len(peer.input), codes.ResourceExhausted},
		{"failed-stream", 0, codes.DataLoss},
		{"missing", 0, codes.NotFound},
	} {
		got, err := app.Execution.Runs.Wait(ctx, tc.id, agentboard.WaitOptions{MaxSnapshotBytes: tc.limit})
		if got != nil || status.Code(err) != tc.code {
			t.Fatalf("Wait(%q, %d) returned non-nil snapshot=%t, %v; want %v", tc.id, tc.limit, got != nil, err, tc.code)
		}
	}
	short, stop := context.WithTimeout(ctx, 80*time.Millisecond)
	defer stop()
	got, err := app.Execution.Runs.Wait(short, "waiting", agentboard.WaitOptions{})
	if got != nil || status.Code(err) != codes.DeadlineExceeded || peer.cancels.Load() != 0 {
		t.Fatalf("local deadline: non-nil snapshot=%t, %v, remote cancels=%d", got != nil, err, peer.cancels.Load())
	}
}

type temporaryWorkspace struct {
	workspace.UnimplementedWorkspaceServiceServer
	deletions chan string
}

func (p *temporaryWorkspace) CreateWorkspace(_ context.Context, req *workspace.CreateWorkspaceRequest) (*workspace.CreateWorkspaceResponse, error) {
	if req.GetOperationId() == "ambiguous" {
		return nil, status.Error(codes.Unavailable, "lost reply")
	}
	return &workspace.CreateWorkspaceResponse{Workspace: &workspace.Workspace{Id: "created"}}, nil
}

func (p *temporaryWorkspace) DeleteWorkspace(_ context.Context, req *workspace.DeleteWorkspaceRequest) (*workspace.DeleteWorkspaceResponse, error) {
	p.deletions <- req.GetWorkspaceId()
	return nil, status.Error(codes.PermissionDenied, "cleanup denied")
}

func TestTemporaryAttemptsCleanupAfterCancellationAndRetainsBothErrors(t *testing.T) {
	server := grpc.NewServer()
	peer := &temporaryWorkspace{deletions: make(chan string, 2)}
	workspace.RegisterWorkspaceServiceServer(server, peer)
	app := newBoard(t, agentboard.Config{Workspaces: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	primary := errors.New("operation failed")
	err := app.Workspaces.Temporary(ctx, "original", agentboard.WorkspaceOptions{}, func(_ context.Context, space *agentboard.Workspace) error {
		space.ID = "not the created ID"
		cancel()
		return primary
	})
	var rpcError interface{ GRPCStatus() *status.Status }
	if !errors.Is(err, primary) || !errors.As(err, &rpcError) || rpcError.GRPCStatus().Code() != codes.PermissionDenied {
		t.Fatalf("Temporary lost an error: %v", err)
	}
	select {
	case id := <-peer.deletions:
		if id != "created" {
			t.Fatalf("Temporary deleted %q, not the created Workspace", id)
		}
	default:
		t.Fatal("Temporary did not await deletion")
	}

	err = app.Workspaces.Temporary(t.Context(), "ambiguous", agentboard.WorkspaceOptions{}, func(context.Context, *agentboard.Workspace) error {
		t.Error("Temporary invoked the body despite failed creation")
		return nil
	})
	if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "lost reply" || len(peer.deletions) != 0 {
		t.Fatalf("ambiguous create did not preserve error or attempted deletion: %v", err)
	}
}

type precisionGateway struct {
	gateway.UnimplementedGatewayServiceServer
}

const jsonNumber = "9007199254740993"

func (precisionGateway) CallTool(_ context.Context, req *gateway.CallToolRequest) (*gateway.CallToolResponse, error) {
	if string(req.GetArgumentsJson()) != `{"n":`+jsonNumber+`}` {
		return nil, status.Error(codes.InvalidArgument, "request rounded the number")
	}
	return &gateway.CallToolResponse{ResultJson: []byte(`{"isError":true,"content":[{"type":"text","text":"failed"}],"structuredContent":{"n":` + jsonNumber + `}}`)}, nil
}

func TestGatewayJSONPreservesAnExactNumberAndMCPFailure(t *testing.T) {
	server := grpc.NewServer()
	gateway.RegisterGatewayServiceServer(server, precisionGateway{})
	app := newBoard(t, agentboard.Config{Gateway: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	input := agentboard.JSON{"n": json.Number(jsonNumber)}
	got, err := app.Gateway.Tools.Call(ctx, "server", "tool", input)
	if err != nil || !got.IsError || !reflect.DeepEqual(got.StructuredContent, input) || len(got.Content) != 1 || got.Content[0]["text"] != "failed" {
		t.Fatalf("MCP result was rounded, flattened, or lost: %+v, %v", got, err)
	}
}

type leaseInbox struct {
	inbox.UnimplementedInboxServiceServer
	lease       *inbox.Lease
	settlements atomic.Int32
}

func (p *leaseInbox) Claim(ctx context.Context, req *inbox.ClaimRequest) (*inbox.ClaimResponse, error) {
	if auth := metadata.ValueFromIncomingContext(ctx, "authorization"); len(auth) != 1 || auth[0] != "Bearer workload" {
		return nil, status.Error(codes.Unauthenticated, "workload override not used")
	}
	if req.GetSubscriptionId() == "wait" {
		<-ctx.Done()
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	return &inbox.ClaimResponse{Delivery: &inbox.Delivery{Lease: p.lease, MessageId: "message"}}, nil
}

func (p *leaseInbox) Reject(_ context.Context, req *inbox.RejectRequest) (*inbox.RejectResponse, error) {
	if !proto.Equal(req.GetLease(), p.lease) || req.GetReason() != "reason" {
		return nil, status.Error(codes.FailedPrecondition, "incorrect lease or reason")
	}
	p.settlements.Add(1)
	return &inbox.RejectResponse{}, nil
}

func (p *leaseInbox) Ack(context.Context, *inbox.AckRequest) (*inbox.AckResponse, error) {
	p.settlements.Add(1)
	return &inbox.AckResponse{}, nil
}

func TestSplitEndpointOverrideAndCloseLeaveDeliveryUnsettled(t *testing.T) {
	wsServer, inServer := grpc.NewServer(), grpc.NewServer()
	workspace.RegisterWorkspaceServiceServer(wsServer, workspacePeer{})
	peer := &leaseInbox{lease: &inbox.Lease{SubscriptionId: "sub", DeliveryId: "delivery", Token: "opaque", ExpiresAt: timestamppb.Now()}}
	inbox.RegisterInboxServiceServer(inServer, peer)
	timeout := 100 * time.Millisecond
	config := agentboard.Config{
		Endpoint: agentboard.Endpoint{Target: servePeer(t, wsServer), Token: "user", TLS: agentboard.TLS{Insecure: true}},
		Inbox:    agentboard.EndpointOverride{Target: servePeer(t, inServer), Token: "workload", Timeout: &timeout},
	}
	app := newBoard(t, config)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if _, err := app.Workspaces.Get(ctx, "existing"); err != nil {
		t.Fatalf("Workspace default route: %v", err)
	}
	if _, err := app.Inbox.Claim(ctx, "wait"); status.Code(err) != codes.DeadlineExceeded || ctx.Err() != nil {
		t.Fatalf("Inbox override did not scope its deadline: %v (parent %v)", err, ctx.Err())
	}
	delivery, err := app.Inbox.Claim(ctx, "sub")
	if err != nil || delivery.ID != "delivery" || !delivery.ExpiresAt.Equal(peer.lease.ExpiresAt.AsTime()) {
		t.Fatalf("Inbox override claim: %+v, %v", delivery, err)
	}
	delivery.ID, delivery.SubscriptionID = "modified", "wrong-sub"
	if err := delivery.Reject(ctx, "reason"); err != nil {
		t.Fatalf("original opaque lease was lost: %v", err)
	}
	if _, err := app.Inbox.Claim(ctx, "sub"); err != nil {
		t.Fatal(err)
	}
	if err := app.Close(); err != nil {
		t.Fatal(err)
	}
	if n := peer.settlements.Load(); n != 1 {
		t.Fatalf("close settled outstanding delivery; got %d settlements", n)
	}
	if _, err := app.Gateway.Admin.Upstreams.List(ctx); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unused Gateway opened after close: %v", err)
	}
}
