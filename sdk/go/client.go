// Package agentboard provides authenticated clients for the Agent Board services.
package agentboard

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"iter"

	execution "github.com/miinhho/agent-board/gen/go/execution/v1"
	gateway "github.com/miinhho/agent-board/gen/go/gateway/v1"
	inbox "github.com/miinhho/agent-board/gen/go/inbox/v1"
	workspace "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Client shares a connection across all workflows. Close it when done.
type Client struct{ conn *grpc.ClientConn }

type bearer struct {
	headers map[string]string
	secure  bool
}

func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return b.headers, nil
}
func (b bearer) RequireTransportSecurity() bool { return b.secure }

// Connect uses TLS. A nil config uses the system roots and verifies the server name.
func Connect(target, token string, config *tls.Config) (*Client, error) {
	return connect(target, token, credentials.NewTLS(config), true)
}

// ConnectInsecure sends the token in plaintext. Use only with a trusted local endpoint.
func ConnectInsecure(target, token string) (*Client, error) {
	return connect(target, token, insecure.NewCredentials(), false)
}
func connect(target, token string, transport credentials.TransportCredentials, secure bool) (*Client, error) {
	if token == "" {
		return nil, errors.New("empty Agent Board token")
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(transport), grpc.WithPerRPCCredentials(bearer{map[string]string{"authorization": "Bearer " + token}, secure}))
	if err != nil {
		return nil, err
	}
	return &Client{conn}, nil
}
func (c *Client) Close() error { return c.conn.Close() }

// InvokeCapability preserves the tool's Failed flag independently of RPC errors.
func (c *Client) InvokeCapability(ctx context.Context, id, revision string, inputJSON []byte) (*gateway.InvokeCapabilityResponse, error) {
	return gateway.NewGatewayServiceClient(c.conn).InvokeCapability(ctx, &gateway.InvokeCapabilityRequest{CapabilityId: id, Revision: revision, InputJson: inputJSON})
}
func (c *Client) Publish(ctx context.Context, topic, messageID string, payload []byte) error {
	_, err := inbox.NewInboxServiceClient(c.conn).Publish(ctx, &inbox.PublishRequest{Topic: topic, MessageId: messageID, Payload: payload})
	return err
}
func (c *Client) Subscribe(ctx context.Context, topic, subscriptionID string) error {
	_, err := inbox.NewInboxServiceClient(c.conn).Subscribe(ctx, &inbox.SubscribeRequest{Topic: topic, SubscriptionId: subscriptionID})
	return err
}

// Claim returns nil without an error when the subscription is empty.
func (c *Client) Claim(ctx context.Context, subscriptionID string) (*inbox.Delivery, error) {
	reply, err := inbox.NewInboxServiceClient(c.conn).Claim(ctx, &inbox.ClaimRequest{SubscriptionId: subscriptionID})
	return reply.GetDelivery(), err
}
func (c *Client) Ack(ctx context.Context, lease *inbox.Lease) error {
	_, err := inbox.NewInboxServiceClient(c.conn).Ack(ctx, &inbox.AckRequest{Lease: lease})
	return err
}
func (c *Client) GetWorkspace(ctx context.Context, id string) (*workspace.Workspace, error) {
	reply, err := workspace.NewWorkspaceServiceClient(c.conn).GetWorkspace(ctx, &workspace.GetWorkspaceRequest{WorkspaceId: id})
	if err != nil {
		return nil, err
	}
	if reply.GetWorkspace() == nil {
		return nil, status.Error(codes.Internal, "GetWorkspace returned no workspace")
	}
	return reply.GetWorkspace(), nil
}

// ListRunIDs fetches a single page; pass NextAfterRunId as the next cursor.
func (c *Client) ListRunIDs(ctx context.Context, taskID, after string, size int32) (*execution.ListRunIdsResponse, error) {
	return execution.NewExecutionServiceClient(c.conn).ListRunIds(ctx, &execution.ListRunIdsRequest{TaskId: taskID, AfterRunId: after, PageSize: size})
}

// RunPart selects the bytes returned by ReadRun.
type RunPart = execution.RunPart

const (
	RunFull          = execution.RunPart_RUN_PART_FULL
	RunInput         = execution.RunPart_RUN_PART_INPUT
	RunCheckpoint    = execution.RunPart_RUN_PART_CHECKPOINT
	RunSignalPayload = execution.RunPart_RUN_PART_SIGNAL_PAYLOAD
)

// ReadRun yields one chunk at a time and cancels the RPC if iteration stops early.
func (c *Client) ReadRun(ctx context.Context, id string, part RunPart) iter.Seq2[[]byte, error] {
	return func(yield func([]byte, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		stream, err := execution.NewExecutionServiceClient(c.conn).ReadRun(ctx, &execution.ReadRunRequest{RunId: id, Part: part})
		if err != nil {
			yield(nil, err)
			return
		}
		for {
			reply, err := stream.Recv()
			if err == io.EOF {
				return
			}
			if err != nil {
				yield(nil, err)
				return
			}
			if !yield(reply.GetData(), nil) {
				return
			}
		}
	}
}
