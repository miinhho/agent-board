package agentboard_test

import (
	"context"
	"net"
	"testing"
	"time"

	execution "github.com/miinhho/agent-board/gen/go/execution/v1"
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
	if req.GetPart() != agentboard.RunInput || req.GetRunId() != "run" {
		return status.Error(codes.NotFound, "unknown input")
	}
	if err := stream.Send(&execution.ReadRunResponse{Data: []byte("first")}); err != nil {
		return err
	}
	<-stream.Context().Done()
	close(p.stopped)
	return stream.Context().Err()
}

func TestPartialReadCancelsOnlyTheStream(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	peer := &runPeer{stopped: make(chan struct{})}
	execution.RegisterExecutionServiceServer(server, peer)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	client, err := agentboard.ConnectInsecure(listener.Addr().String(), "local-test")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for chunk, err := range client.ReadRun(ctx, "run", agentboard.RunInput) {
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
	for _, err := range client.ReadRun(ctx, "missing", agentboard.RunInput) {
		if status.Code(err) != codes.NotFound {
			t.Fatalf("read error = %v, want NotFound", err)
		}
		return
	}
	t.Fatal("missing run silently ended stream")
}
