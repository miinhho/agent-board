package agentboard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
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

type attemptReasonPeer struct {
	execution.UnimplementedExecutionServiceServer
}

func (attemptReasonPeer) ListAttempts(_ context.Context, req *execution.ListAttemptsRequest) (*execution.ListAttemptsResponse, error) {
	if req.GetRunId() != "run" || req.GetNamespace() != "test" {
		return nil, status.Error(codes.InvalidArgument, "wrong run or namespace")
	}
	return &execution.ListAttemptsResponse{Attempts: []*execution.Attempt{
		{Id: "canceled", Reason: 6},
		{Id: "denied", Reason: 7},
		{Id: "unavailable", Reason: 8},
	}}, nil
}

func TestListAttemptsPreservesAdmissionReasons(t *testing.T) {
	server := grpc.NewServer()
	execution.RegisterExecutionServiceServer(server, attemptReasonPeer{})
	app := newBoard(t, agentboard.Config{Namespace: "test", Execution: localRole(servePeer(t, server))})
	got, err := app.Execution.Runs.ListAttempts(t.Context(), "run")
	if err != nil {
		t.Fatal(err)
	}
	want := []agentboard.Attempt{
		{ID: "canceled", Reason: agentboard.AttemptReasonCanceled},
		{ID: "denied", Reason: agentboard.AttemptReasonAdmissionDenied},
		{ID: "unavailable", Reason: agentboard.AttemptReasonAdmissionUnavailable},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("attempts = %+v, want %+v", got, want)
	}
}

type checkpointPeer struct {
	execution.UnimplementedExecutionServiceServer
	want *execution.SaveCheckpointRequest
}

func (p checkpointPeer) SaveCheckpoint(ctx context.Context, req *execution.SaveCheckpointRequest) (*execution.SaveCheckpointResponse, error) {
	if !proto.Equal(req, p.want) {
		return nil, status.Errorf(codes.InvalidArgument, "checkpoint request = %v, want %v", req, p.want)
	}
	auth := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(auth) == 1 {
		switch auth[0] {
		case "Bearer owner":
			return &execution.SaveCheckpointResponse{}, nil
		case "Bearer workload":
			return nil, status.Error(codes.PermissionDenied, "checkpoint requires the attempt owner")
		}
	}
	return nil, status.Error(codes.Unauthenticated, "expected the explicit Worker credential")
}

func TestWorkerCheckpointWireUsesOwnerOverrideAndActiveAttempt(t *testing.T) {
	const namespace, runID, attemptID = "test", "run-7", "active-attempt-2"
	checkpoint := []byte{0, 0xfe, 0x80, 'A'}
	server := grpc.NewServer()
	execution.RegisterExecutionServiceServer(server, checkpointPeer{want: &execution.SaveCheckpointRequest{
		Namespace: namespace, RunId: runID, AttemptId: attemptID, Checkpoint: checkpoint,
	}})
	app := newBoard(t, agentboard.Config{Namespace: namespace, Execution: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	owner := app.Execution.Worker("owner", runID, attemptID)
	if err := owner.Checkpoint(ctx, checkpoint); err != nil {
		t.Fatalf("owner checkpoint: %v", err)
	}
	workload := app.Execution.Worker("workload", runID, attemptID)
	if err := workload.Checkpoint(ctx, checkpoint); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("workload checkpoint: expected PermissionDenied, got %v", err)
	}
}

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
	id := req.GetRunId()
	if id == "mismatched" {
		id = "another-run"
	}
	data, err := proto.Marshal(&execution.Run{Id: id, State: state, Input: s.input, ExitCode: proto.Int32(0)})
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
	app := newBoard(t, agentboard.Config{Namespace: "test", Execution: localRole(servePeer(t, server))})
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
		{"mismatched", 0, codes.DataLoss},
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

	n := 0
	for data, err := range app.Execution.Runs.Read(ctx, "complete", agentboard.RunPart(1)) {
		if data != nil || status.Code(err) != codes.InvalidArgument {
			t.Fatalf("public Read exposed a wire-encoded FULL chunk or wrong error: %d bytes, %v", len(data), err)
		}
		n++
	}
	if n != 1 {
		t.Fatalf("unsupported raw Run part yielded %d errors, want one", n)
	}
}

type pagedIDs struct {
	execution.UnimplementedExecutionServiceServer
	first, second atomic.Int32
}

func (p *pagedIDs) ListRunIds(_ context.Context, req *execution.ListRunIdsRequest) (*execution.ListRunIdsResponse, error) {
	if req.GetPageSize() != 2 || (req.GetTaskId() != "task" && req.GetTaskId() != "inaccessible-page") {
		return nil, status.Error(codes.InvalidArgument, "wrong task or page size")
	}
	switch req.GetAfterRunId() {
	case "":
		p.first.Add(1)
		return &execution.ListRunIdsResponse{RunIds: []string{"first", "second"}, NextAfterRunId: "second"}, nil
	case "second":
		p.second.Add(1)
		if req.GetTaskId() == "inaccessible-page" {
			return nil, status.Error(codes.PermissionDenied, "second page is inaccessible")
		}
		return &execution.ListRunIdsResponse{RunIds: []string{"third"}}, nil
	default:
		return nil, status.Error(codes.InvalidArgument, "wrong page cursor")
	}
}

func TestRunIDsFetchesPagesLazilyAndStopsAtEarlyBreak(t *testing.T) {
	server := grpc.NewServer()
	peer := &pagedIDs{}
	execution.RegisterExecutionServiceServer(server, peer)
	app := newBoard(t, agentboard.Config{Namespace: "test", Execution: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	ids := app.Execution.Runs.IDs(ctx, "task", 2)
	if peer.first.Load() != 0 || peer.second.Load() != 0 {
		t.Fatal("creating the iterator fetched a page")
	}
	var early []string
	for id, err := range ids {
		if err != nil {
			t.Fatal(err)
		}
		early = append(early, id)
		if id == "second" {
			break
		}
	}
	if !slices.Equal(early, []string{"first", "second"}) || peer.first.Load() != 1 || peer.second.Load() != 0 {
		t.Fatalf("early traversal %v, fetched %d first and %d second pages", early, peer.first.Load(), peer.second.Load())
	}

	var all []string
	for id, err := range ids {
		if err != nil {
			t.Fatal(err)
		}
		all = append(all, id)
	}
	if !slices.Equal(all, []string{"first", "second", "third"}) || peer.first.Load() != 2 || peer.second.Load() != 1 {
		t.Fatalf("full traversal %v, fetched %d first and %d second pages", all, peer.first.Load(), peer.second.Load())
	}

	all = all[:0]
	var terminal error
	for id, err := range app.Execution.Runs.IDs(ctx, "inaccessible-page", 2) {
		if err != nil {
			if id != "" || terminal != nil {
				t.Fatalf("unexpected item with page error: %q, %v", id, err)
			}
			terminal = err
			continue
		}
		all = append(all, id)
	}
	if !slices.Equal(all, early) || status.Code(terminal) != codes.PermissionDenied || peer.second.Load() != 2 {
		t.Fatalf("traversal failed to stop on page error: IDs %v, error %v, second-page requests %d", all, terminal, peer.second.Load())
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
	app := newBoard(t, agentboard.Config{Namespace: "test", Workspaces: localRole(servePeer(t, server))})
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
	app := newBoard(t, agentboard.Config{Namespace: "test", Gateway: localRole(servePeer(t, server))})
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
	if req.GetNamespace() != "test" || !proto.Equal(req.GetLease(), p.lease) || req.GetReason() != "reason" {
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
	peer.lease.Namespace = "test"
	inbox.RegisterInboxServiceServer(inServer, peer)
	timeout := 100 * time.Millisecond
	config := agentboard.Config{
		Namespace: "test",
		Endpoint:  agentboard.Endpoint{Target: servePeer(t, wsServer), Token: "user", TLS: agentboard.TLS{Insecure: true}},
		Inbox:     agentboard.EndpointOverride{Target: servePeer(t, inServer), Token: "workload", Timeout: &timeout},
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
	if err != nil || delivery.ID != "delivery" || delivery.Namespace() != "test" || !delivery.ExpiresAt.Equal(peer.lease.ExpiresAt.AsTime()) {
		t.Fatalf("Inbox override claim: %+v, %v", delivery, err)
	}
	delivery.ID, delivery.SubscriptionID = "modified", "wrong-sub"
	if err := delivery.Reject(ctx, "reason"); err != nil {
		t.Fatalf("original opaque lease was lost: %v", err)
	}
	config.Namespace = "other"
	other := newBoard(t, config)
	if _, err := other.Inbox.Claim(ctx, "sub"); status.Code(err) != codes.DataLoss {
		t.Fatalf("accepted a foreign lease from a peer: %v", err)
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

type gatewayInventoryPeer struct {
	gateway.UnimplementedGatewayServiceServer
}

func (gatewayInventoryPeer) ListManagedMcpTargets(_ context.Context, req *gateway.ListManagedMcpTargetsRequest) (*gateway.ListManagedMcpTargetsResponse, error) {
	switch req.GetNamespace() {
	case "operator":
		return &gateway.ListManagedMcpTargetsResponse{Targets: []*gateway.ManagedMcpTarget{
			{CapabilityId: "draw", Target: &gateway.ManagedMcpTarget_McpUpstream{
				McpUpstream: &gateway.McpUpstreamTarget{UpstreamId: "mcp", Tool: "paint"},
			}},
			{CapabilityId: "draw", Revision: "v2", Target: &gateway.ManagedMcpTarget_Command{
				Command: &gateway.CommandTarget{Id: "render", Revision: "r1"},
			}},
		}}, nil
	case "malformed":
		return &gateway.ListManagedMcpTargetsResponse{Targets: []*gateway.ManagedMcpTarget{
			{CapabilityId: "draw"},
		}}, nil
	default:
		return nil, status.Error(codes.PermissionDenied, "operator authority required")
	}
}

func (gatewayInventoryPeer) ListVirtualServers(_ context.Context, req *gateway.ListVirtualServersRequest) (*gateway.ListVirtualServersResponse, error) {
	if req.GetNamespace() != "operator" {
		return nil, status.Error(codes.InvalidArgument, "unexpected namespace")
	}
	return &gateway.ListVirtualServersResponse{Ids: []string{"visible"}}, nil
}

func (gatewayInventoryPeer) ListManagedVirtualServers(_ context.Context, req *gateway.ListManagedVirtualServersRequest) (*gateway.ListManagedVirtualServersResponse, error) {
	if req.GetNamespace() != "operator" {
		return nil, status.Error(codes.InvalidArgument, "unexpected namespace")
	}
	return &gateway.ListManagedVirtualServersResponse{Ids: []string{"ungranted", "visible"}}, nil
}

func TestGatewayDiscoveryAndManagedInventoryUseDistinctWireCalls(t *testing.T) {
	server := grpc.NewServer()
	gateway.RegisterGatewayServiceServer(server, gatewayInventoryPeer{})
	app := newBoard(t, agentboard.Config{Namespace: "operator", Gateway: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	servers := app.Gateway.Admin.VirtualServers
	if got, err := servers.List(ctx); err != nil || !slices.Equal(got, []string{"visible"}) {
		t.Fatalf("caller discovery: expected only the visible server, got %v, %v", got, err)
	}
	if got, err := servers.ListManaged(ctx); err != nil || !slices.Equal(got, []string{"ungranted", "visible"}) {
		t.Fatalf("managed inventory: expected both configured servers, got %v, %v", got, err)
	}
}

func TestListManagedMcpTargets(t *testing.T) {
	server := grpc.NewServer()
	gateway.RegisterGatewayServiceServer(server, gatewayInventoryPeer{})
	target := servePeer(t, server)
	for _, tc := range []struct {
		namespace string
		code      codes.Code
		want      []agentboard.ManagedMcpTarget
	}{
		{namespace: "operator", want: []agentboard.ManagedMcpTarget{
			{CapabilityID: "draw", McpUpstream: &agentboard.McpUpstreamTarget{UpstreamID: "mcp", Tool: "paint"}},
			{CapabilityID: "draw", Revision: "v2", Command: &agentboard.CommandTarget{ID: "render", Revision: "r1"}},
		}},
		{namespace: "workload", code: codes.PermissionDenied},
		{namespace: "malformed", code: codes.DataLoss},
	} {
		t.Run(tc.namespace, func(t *testing.T) {
			app := newBoard(t, agentboard.Config{Namespace: tc.namespace, Gateway: localRole(target)})
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			got, err := app.Gateway.Admin.Capabilities.ListManagedMcpTargets(ctx)
			if status.Code(err) != tc.code || !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("ListManagedMcpTargets = %#v, %v; want %#v, %s", got, err, tc.want, tc.code)
			}
		})
	}
}
