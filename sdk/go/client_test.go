package agentboard_test

import (
	"context"
	"net"
	"testing"
	"time"

	execution "github.com/miinhho/agent-board/gen/go/execution/v1"
	workspace "github.com/miinhho/agent-board/gen/go/workspace/v1"
	agentboard "github.com/miinhho/agent-board/sdk/go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type runPeer struct {
	execution.UnimplementedExecutionServiceServer
	stopped chan struct{}
}

func (p *runPeer) ReadRun(req *execution.ReadRunRequest, stream grpc.ServerStreamingServer[execution.ReadRunResponse]) error {
	auth := metadata.ValueFromIncomingContext(stream.Context(), "authorization")
	if len(auth) != 1 || auth[0] != "Bearer local-test" {
		return status.Error(codes.Unauthenticated, "wrong caller")
	}
	if req.GetPart() != execution.RunPart_RUN_PART_INPUT || req.GetRunId() != "run" {
		return status.Error(codes.NotFound, "unknown input")
	}
	if err := stream.Send(&execution.ReadRunResponse{Data: []byte("first")}); err != nil {
		return err
	}
	<-stream.Context().Done()
	close(p.stopped)
	return stream.Context().Err()
}

func servePeer(t *testing.T, server *grpc.Server) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

func newBoard(t *testing.T, config agentboard.Config) *agentboard.AgentBoard {
	t.Helper()
	client, err := agentboard.New(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	return client
}

type workspacePeer struct {
	workspace.UnimplementedWorkspaceServiceServer
}

func (workspacePeer) GetWorkspace(_ context.Context, req *workspace.GetWorkspaceRequest) (*workspace.GetWorkspaceResponse, error) {
	switch req.WorkspaceId {
	case "malformed":
		return &workspace.GetWorkspaceResponse{}, nil
	case "existing":
		return &workspace.GetWorkspaceResponse{Workspace: &workspace.Workspace{Id: "existing", Image: "sample"}}, nil
	default:
		return nil, status.Error(codes.NotFound, "workspace does not exist")
	}
}

func TestGetWorkspaceRequiresResourceOnSuccess(t *testing.T) {
	server := grpc.NewServer()
	workspace.RegisterWorkspaceServiceServer(server, workspacePeer{})
	app := newBoard(t, agentboard.Config{Namespace: "test", Workspaces: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := app.Workspaces.Get(ctx, "existing")
	if err != nil || got.ID != "existing" || got.Image != "sample" {
		t.Fatalf("existing workspace = %v, %v", got, err)
	}
	got, err = app.Workspaces.Get(ctx, "malformed")
	if got != nil || status.Code(err) != codes.Internal {
		t.Fatalf("missing response field = %v, %v; want Internal", got, err)
	}
	got, err = app.Workspaces.Get(ctx, "absent")
	if got != nil || status.Code(err) != codes.NotFound || status.Convert(err).Message() != "workspace does not exist" {
		t.Fatalf("missing resource = %v, %v; want upstream NotFound", got, err)
	}
}

func TestPartialReadCancelsOnlyTheStream(t *testing.T) {
	server := grpc.NewServer()
	peer := &runPeer{stopped: make(chan struct{})}
	execution.RegisterExecutionServiceServer(server, peer)
	app := newBoard(t, agentboard.Config{Namespace: "test", Execution: localRole(servePeer(t, server))})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for chunk, err := range app.Execution.Runs.Read(ctx, "run", agentboard.RunInput) {
		if err != nil || string(chunk) != "first" {
			t.Fatalf("first chunk: %q, %v", chunk, err)
		}
		break
	}
	select {
	case <-peer.stopped:
	case <-ctx.Done():
		t.Fatal("server did not observe partial-read cancellation")
	}
	for _, err := range app.Execution.Runs.Read(ctx, "missing", agentboard.RunInput) {
		if status.Code(err) != codes.NotFound {
			t.Fatalf("read error = %v, want NotFound", err)
		}
		return
	}
	t.Fatal("missing run silently ended stream")
}

func localRole(target string) agentboard.EndpointOverride {
	return agentboard.EndpointOverride{Target: target, Token: "local-test", TLS: &agentboard.TLS{Insecure: true}}
}
