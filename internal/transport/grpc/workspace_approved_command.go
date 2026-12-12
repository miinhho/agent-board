package grpctransport

import (
	"context"
	"encoding/json"
	"time"

	workspacev1 "github.com/miinhho/agent-board/gen/go/workspace/v1"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/platform/rpcwire"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type approvedCommandHandler func(context.Context, identity.Actor, string, string, json.RawMessage) (json.RawMessage, error)

type ApprovedCommandServer struct {
	workspacev1.UnimplementedApprovedCommandServiceServer
	invoke     approvedCommandHandler
	delegation *auth.Delegation
	policy     identity.Namespaces
}

func NewApprovedCommandServer(invoke approvedCommandHandler, delegation *auth.Delegation, policy identity.Namespaces) *ApprovedCommandServer {
	return &ApprovedCommandServer{invoke: invoke, delegation: delegation, policy: policy}
}

func (s *ApprovedCommandServer) InvokeApprovedCommand(ctx context.Context, req *workspacev1.InvokeApprovedCommandRequest) (*workspacev1.InvokeApprovedCommandResponse, error) {
	actor, err := rpcauth.Actor(ctx)
	if err != nil {
		return nil, err
	}
	id, revision := req.GetCommandId(), req.GetRevision()
	tokens := metadata.ValueFromIncomingContext(ctx, WorkspaceCommandDelegationHeader)
	if s.delegation == nil || len(tokens) != 1 {
		return nil, status.Error(codes.PermissionDenied, "approved command delegation required")
	}
	owner, err := s.delegation.VerifyCommand(tokens[0], actor, id, revision, time.Now())
	if err != nil {
		return nil, status.Error(codes.PermissionDenied, auth.ErrDelegation.Error())
	}
	if _, err := s.policy.Admit(owner.Namespace, owner.Principal); err != nil {
		return nil, status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	}
	result, err := s.invoke(ctx, owner, id, revision, req.GetArgumentsJson())
	if err != nil {
		return nil, rpcwire.PublicError(err,
			rpcwire.ErrorCode{Err: workspace.ErrNotFound, Code: codes.NotFound},
			rpcwire.ErrorCode{Err: command.ErrInvalidCommandInput, Code: codes.InvalidArgument},
			rpcwire.ErrorCode{Err: workspace.ErrCommandOutputOverflow, Code: codes.ResourceExhausted},
			rpcwire.ErrorCode{Err: workspace.ErrCommandNonzeroExit, Code: codes.Aborted},
			rpcwire.ErrorCode{Err: workspace.ErrCommandDeadline, Code: codes.DeadlineExceeded},
			rpcwire.ErrorCode{Err: workspace.ErrInvalidCommandOutput, Code: codes.DataLoss},
			rpcwire.ErrorCode{Err: workspace.ErrCommandUnavailable, Code: codes.Unavailable})
	}
	return &workspacev1.InvokeApprovedCommandResponse{ResultJson: result}, nil
}

type ApprovedCommandClient struct {
	client     workspacev1.ApprovedCommandServiceClient
	delegation *auth.Delegation
}

func NewApprovedCommandClient(conn grpc.ClientConnInterface, delegation *auth.Delegation) *ApprovedCommandClient {
	return &ApprovedCommandClient{client: workspacev1.NewApprovedCommandServiceClient(conn), delegation: delegation}
}

func (c *ApprovedCommandClient) Invoke(ctx context.Context, actor identity.Actor, worker, bearer string, target gateway.CommandTarget, input json.RawMessage, timeout time.Duration, maxOutput int) (json.RawMessage, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	token, err := c.delegation.IssueCommand(actor, worker, target.ID, target.Revision, time.Now())
	if err != nil {
		return nil, gateway.ErrNotFound
	}
	ctx = metadata.AppendToOutgoingContext(rpcauth.Outgoing(ctx, bearer), WorkspaceCommandDelegationHeader, token)
	response, err := c.client.InvokeApprovedCommand(ctx, &workspacev1.InvokeApprovedCommandRequest{
		Namespace: actor.Namespace, CommandId: target.ID, Revision: target.Revision, ArgumentsJson: input,
	}, grpc.MaxCallRecvMsgSize(maxOutput+32))
	switch status.Code(err) {
	case codes.OK:
		return response.GetResultJson(), nil
	case codes.NotFound, codes.PermissionDenied:
		return nil, gateway.ErrNotFound
	case codes.InvalidArgument:
		return nil, gateway.ErrInvalid
	case codes.Canceled:
		return nil, context.Canceled
	case codes.DeadlineExceeded:
		return nil, context.DeadlineExceeded
	case codes.Aborted:
		return nil, gateway.ErrCommandExit
	case codes.ResourceExhausted:
		return nil, gateway.ErrCommandOverflow
	case codes.DataLoss:
		return nil, gateway.ErrCommandOutput
	default:
		return nil, err
	}
}
