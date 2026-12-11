//go:build ignore

// Runs an installed SDK against the assignment wire contract without changing
// production service registration or asserting server persistence behavior.
package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sync/atomic"
	"time"

	wire "github.com/miinhho/agent-board/gen/go/execution/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const owner, workload, namespace = "owner", "workload", "sdk-assignment"

const (
	sawGet uint32 = 1 << iota
	sawSet
	sawClear
	sawStaleClear
)

type assignmentPeer struct {
	wire.UnimplementedExecutionWorkloadAssignmentServiceServer
	seen atomic.Uint32
}

func assignment(workloadID string, revision int64) *wire.WorkloadAssignment {
	return &wire.WorkloadAssignment{Namespace: namespace, OwnerId: owner, WorkloadId: workloadID, Revision: revision}
}

func (p *assignmentPeer) GetWorkloadAssignment(_ context.Context, req *wire.GetWorkloadAssignmentRequest) (*wire.GetWorkloadAssignmentResponse, error) {
	if req.GetNamespace() != namespace || req.GetOwnerId() != owner {
		return nil, status.Error(codes.InvalidArgument, "wrong assignment namespace or owner")
	}
	p.seen.Or(sawGet)
	return &wire.GetWorkloadAssignmentResponse{Assignment: assignment("", 0)}, nil
}

func (p *assignmentPeer) SetWorkloadAssignment(_ context.Context, req *wire.SetWorkloadAssignmentRequest) (*wire.SetWorkloadAssignmentResponse, error) {
	if req.GetNamespace() != namespace || req.GetOwnerId() != owner || req.GetWorkloadId() != workload ||
		req.GetRequestId() != "set-initial" || req.ExpectedRevision == nil || req.GetExpectedRevision() != 0 {
		return nil, status.Error(codes.InvalidArgument, "wrong initial assignment request or omitted revision")
	}
	p.seen.Or(sawSet)
	return &wire.SetWorkloadAssignmentResponse{Receipt: &wire.WorkloadAssignmentReceipt{
		RequestId: req.GetRequestId(), Action: wire.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_SET,
		Assignment: assignment(workload, 1),
	}}, nil
}

func (p *assignmentPeer) ClearWorkloadAssignment(_ context.Context, req *wire.ClearWorkloadAssignmentRequest) (*wire.ClearWorkloadAssignmentResponse, error) {
	if req.GetNamespace() != namespace || req.GetOwnerId() != owner || req.ExpectedRevision == nil || req.GetExpectedRevision() != 1 {
		return nil, status.Error(codes.InvalidArgument, "wrong clear assignment request or omitted revision")
	}
	if req.GetRequestId() == "stale-clear" {
		p.seen.Or(sawStaleClear)
		return nil, status.Error(codes.Aborted, "assignment revision changed")
	}
	if req.GetRequestId() != "clear-workload" {
		return nil, status.Error(codes.InvalidArgument, "wrong clear request ID")
	}
	p.seen.Or(sawClear)
	return &wire.ClearWorkloadAssignmentResponse{Receipt: &wire.WorkloadAssignmentReceipt{
		RequestId: req.GetRequestId(), ExpectedRevision: 1, Action: wire.WorkloadAssignmentAction_WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
		Assignment: assignment("", 2),
	}}, nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: assignment_fixture <consumer> [args...]")
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	token := rand.Text()
	credential := "Bearer " + token
	server := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if supplied := metadata.ValueFromIncomingContext(ctx, "authorization"); len(supplied) != 1 || supplied[0] != credential {
			return nil, status.Error(codes.PermissionDenied, "wrong Execution operator credential")
		}
		return next(ctx, req)
	}))
	peer := &assignmentPeer{}
	wire.RegisterExecutionWorkloadAssignmentServiceServer(server, peer)
	go server.Serve(listener)
	defer server.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[1], os.Args[2:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Env = append(os.Environ(),
		"AGENT_BOARD_ASSIGNMENT_VERIFY=1",
		"AGENT_BOARD_ASSIGNMENT_ENDPOINT="+listener.Addr().String(),
		"AGENT_BOARD_ASSIGNMENT_TOKEN="+token,
	)
	if err := cmd.Run(); err != nil {
		return err
	}
	if seen := peer.seen.Load(); seen != sawGet|sawSet|sawClear|sawStaleClear {
		return fmt.Errorf("assignment consumer did not complete verified get, set, clear and stale clear (saw %#b)", seen)
	}
	fmt.Println("Installed SDK verified Workload Assignment routing, revisions and receipts")
	return nil
}
