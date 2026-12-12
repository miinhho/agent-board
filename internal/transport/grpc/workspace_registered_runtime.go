package grpctransport

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/command"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"github.com/miinhho/agent-board/internal/transport/grpc/wire/registeredruntimev1"
	"github.com/miinhho/agent-board/internal/workspace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	RegisteredRuntimeMaxRequestBytes  = gateway.MaxCommandInput + 10<<10 // Pin, grant, and protobuf framing.
	RegisteredRuntimeMaxResponseBytes = gateway.MaxCommandOutput + 8
)

type registeredRuntimeServer struct {
	registeredruntimev1.UnimplementedRegisteredRuntimeServer
	commands            *workspace.RegisteredCommands
	source              access.RegisteredRuntimeSource
	grant               *auth.RegisteredRuntimeGrant
	authority, workload string
}

// RegisterRegisteredRuntimeServer must only be called on the private receiver
// that pins the Gateway client certificate and limits the wire message sizes.
func RegisterRegisteredRuntimeServer(reg grpc.ServiceRegistrar, commands *workspace.RegisteredCommands, source access.RegisteredRuntimeSource, grant *auth.RegisteredRuntimeGrant, authority, expectedWorkload string) error {
	if reg == nil || commands == nil || source == nil || grant == nil || authority == "" || authority != grant.AuthorityID() || !validRuntimeWorkload(expectedWorkload) {
		return command.ErrRegisteredUnavailable
	}
	registeredruntimev1.RegisterRegisteredRuntimeServer(reg, &registeredRuntimeServer{
		commands: commands, source: source, grant: grant, authority: authority, workload: expectedWorkload,
	})
	return nil
}

func (s *registeredRuntimeServer) Invoke(ctx context.Context, req *registeredruntimev1.InvokeRequest) (*registeredruntimev1.InvokeResponse, error) {
	wire := req.GetPin()
	pin := command.RegisteredPin{
		Namespace: wire.GetNamespace(), CapabilityID: wire.GetCapabilityId(), CapabilityRevision: wire.GetCapabilityRevision(),
		CommandID: wire.GetCommandId(), CommandRevision: wire.GetCommandRevision(), Mode: wire.GetMode(), Digest: wire.GetDigest(),
	}
	if pin.Validate() != nil {
		return nil, registeredRuntimeStatus(command.ErrRegisteredDenied)
	}
	actor, credentialID, err := s.grant.Verify(req.GetGrant(), s.workload, auth.RegisteredTarget(pin), time.Now())
	if err != nil {
		return nil, registeredRuntimeStatus(command.ErrRegisteredDenied)
	}
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, registeredRuntimeStatus(command.ErrRegisteredDenied)
	}
	input := req.GetArgumentsJson()
	if len(input) > gateway.MaxCommandInput {
		return nil, registeredRuntimeStatus(command.ErrInvalidCommandInput)
	}
	result, err := s.commands.Invoke(ctx, actor, pin, input, func(ctx context.Context) error {
		call, cancel := context.WithTimeout(ctx, access.DecisionTimeout)
		defer cancel()
		err := s.source.AdmitRegisteredRuntime(call, bearer, access.RegisteredRuntimeAdmission{
			AuthorityID: s.authority, Namespace: actor.Namespace, OwnerID: actor.SubjectID,
			CredentialID: credentialID, WorkloadID: s.workload,
		})
		if call.Err() != nil {
			return call.Err()
		}
		if errors.Is(err, access.ErrPermissionDenied) || errors.Is(err, access.ErrUnauthenticated) {
			return command.ErrRegisteredDenied
		}
		return err
	})
	if err != nil {
		return nil, registeredRuntimeStatus(err)
	}
	if len(result) > gateway.MaxCommandOutput {
		return nil, registeredRuntimeStatus(command.ErrCommandOutputOverflow)
	}
	return &registeredruntimev1.InvokeResponse{ResultJson: result}, nil
}

// RegisteredRuntimeClient uses a dedicated workload credential, never the
// originating user's bearer. The caller supplies a non-retrying pinned conn.
type RegisteredRuntimeClient struct {
	client   registeredruntimev1.RegisteredRuntimeClient
	grant    *auth.RegisteredRuntimeGrant
	workload string
	bearer   func(context.Context) (string, error)
}

func NewRegisteredRuntimeClient(conn grpc.ClientConnInterface, grant *auth.RegisteredRuntimeGrant, workload string, bearer func(context.Context) (string, error)) (*RegisteredRuntimeClient, error) {
	if conn == nil || grant == nil || grant.AuthorityID() == "" || !validRuntimeWorkload(workload) || bearer == nil {
		return nil, command.ErrRegisteredUnavailable
	}
	return &RegisteredRuntimeClient{client: registeredruntimev1.NewRegisteredRuntimeClient(conn), grant: grant, workload: workload, bearer: bearer}, nil
}

func validRuntimeWorkload(workload string) bool {
	return (identity.Principal{Kind: identity.Workload, SubjectID: workload}).Valid()
}

func (c *RegisteredRuntimeClient) Invoke(ctx context.Context, actor identity.Actor, credentialID string, pin command.RegisteredPin, input json.RawMessage) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if pin.Validate() != nil {
		return nil, command.ErrRegisteredDenied
	}
	if len(input) > gateway.MaxCommandInput {
		return nil, command.ErrInvalidCommandInput
	}
	bearer, err := c.bearer(ctx)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil || len(bearer) > 256 || auth.ValidateBearerToken(bearer) != nil {
		return nil, command.ErrRegisteredUnavailable
	}
	grant, err := c.grant.Issue(actor, c.workload, credentialID, auth.RegisteredTarget(pin), time.Now())
	if err != nil {
		return nil, command.ErrRegisteredDenied
	}
	ctx = metadata.NewOutgoingContext(ctx, metadata.Pairs("authorization", "Bearer "+bearer))
	response, err := c.client.Invoke(ctx, &registeredruntimev1.InvokeRequest{
		Pin: &registeredruntimev1.RegisteredPin{
			Namespace: pin.Namespace, CapabilityId: pin.CapabilityID, CapabilityRevision: pin.CapabilityRevision,
			CommandId: pin.CommandID, CommandRevision: pin.CommandRevision, Mode: pin.Mode, Digest: pin.Digest,
		}, ArgumentsJson: input, Grant: grant,
	}, grpc.MaxCallSendMsgSize(RegisteredRuntimeMaxRequestBytes), grpc.MaxCallRecvMsgSize(RegisteredRuntimeMaxResponseBytes))
	if err != nil {
		return nil, registeredRuntimeError(err)
	}
	if len(response.GetResultJson()) > gateway.MaxCommandOutput {
		return nil, command.ErrCommandOutputOverflow
	}
	return response.GetResultJson(), nil
}

func registeredRuntimeStatus(err error) error {
	switch {
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, context.Canceled.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())
	case errors.Is(err, command.ErrRegisteredDenied):
		return status.Error(codes.PermissionDenied, command.ErrRegisteredDenied.Error())
	case errors.Is(err, command.ErrRegisteredOverload):
		return status.Error(codes.ResourceExhausted, command.ErrRegisteredOverload.Error())
	case errors.Is(err, command.ErrInvalidCommandInput):
		return status.Error(codes.InvalidArgument, command.ErrInvalidCommandInput.Error())
	case errors.Is(err, command.ErrCommandOutputOverflow):
		return status.Error(codes.OutOfRange, command.ErrCommandOutputOverflow.Error())
	case errors.Is(err, command.ErrCommandNonzeroExit):
		return status.Error(codes.Aborted, command.ErrCommandNonzeroExit.Error())
	case errors.Is(err, command.ErrInvalidCommandOutput):
		return status.Error(codes.DataLoss, command.ErrInvalidCommandOutput.Error())
	default:
		return status.Error(codes.Unavailable, command.ErrRegisteredUnavailable.Error())
	}
}

func registeredRuntimeError(err error) error {
	switch status.Code(err) {
	case codes.Canceled:
		return context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded
	case codes.PermissionDenied, codes.Unauthenticated, codes.NotFound:
		return command.ErrRegisteredDenied
	case codes.ResourceExhausted:
		return command.ErrRegisteredOverload
	case codes.InvalidArgument:
		return command.ErrInvalidCommandInput
	case codes.OutOfRange:
		return command.ErrCommandOutputOverflow
	case codes.Aborted:
		return command.ErrCommandNonzeroExit
	case codes.DataLoss:
		return command.ErrInvalidCommandOutput
	default:
		return command.ErrRegisteredUnavailable
	}
}
