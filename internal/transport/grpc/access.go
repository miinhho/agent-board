package grpctransport

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const AuthorityIDHeader = "x-agent-board-authority-id"

type accessManagementSource interface {
	accessCallerSource
	AuthorityID() string
	CreatePrincipal(context.Context, string, string, identity.Principal) (access.Receipt, error)
	DisablePrincipal(context.Context, string, string, identity.Principal) (access.Receipt, error)
	CreateNamespace(context.Context, string, string, string) (access.Receipt, error)
	SetAssignment(context.Context, string, string, identity.Principal, string, access.Role) (access.Receipt, error)
	SetAssignmentIfCurrent(context.Context, string, string, identity.Principal, string, access.Role, access.AssignmentState) (access.Receipt, error)
	RemoveAssignment(context.Context, string, string, identity.Principal, string) (access.Receipt, error)
	SetAdmin(context.Context, string, string, identity.Principal, *bool) (access.Receipt, error)
	IssueCredential(context.Context, string, string, identity.Principal, func() (access.CredentialSpec, error)) (access.Issuance, error)
	RevokeCredential(context.Context, string, string, identity.Principal, string) (access.Receipt, error)
	ListPrincipals(context.Context, string, string, access.PageRequest[identity.Principal]) (access.Page[access.PrincipalMetadata, identity.Principal], error)
	ListNamespaces(context.Context, string, access.PageRequest[string]) (access.Page[string, string], error)
	GetPrincipal(context.Context, string, identity.Principal, access.PageRequest[string], access.PageRequest[string]) (access.PrincipalDetail, error)
	GetNamespace(context.Context, string, string, access.PageRequest[identity.Principal]) (access.NamespaceDetail, error)
	ListAudit(context.Context, string, access.PageRequest[int64]) (access.Page[access.AuditEvent, int64], error)
	GetManagementReceipt(context.Context, string, func() (access.ReceiptKey, error)) (access.Receipt, error)
}

type accessServer struct {
	accessv1.UnimplementedAccessServiceServer
	accessv1.UnimplementedAccessManagementServiceServer
	source accessManagementSource
}

// AccessReceiver exposes the listener lifecycle without allowing callers to
// register additional gRPC services on an Access listener.
type AccessReceiver struct{ rpc *grpc.Server }

func (r *AccessReceiver) Serve(lis net.Listener) error { return r.rpc.Serve(lis) }
func (r *AccessReceiver) Stop()                        { r.rpc.Stop() }
func (r *AccessReceiver) GracefulStop()                { r.rpc.GracefulStop() }

// NewAccessServer registers public caller discovery and Access management.
func NewAccessServer(source accessManagementSource, config *tls.Config) (*AccessReceiver, error) {
	if source == nil || source.AuthorityID() == "" || config == nil ||
		(len(config.Certificates) == 0 && config.GetCertificate == nil && config.GetConfigForClient == nil) {
		return nil, errors.New("access RPC requires an authority and server TLS certificate")
	}
	rpc := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(requireAccessAuthority(source.AuthorityID())))
	server := &accessServer{source: source}
	accessv1.RegisterAccessServiceServer(rpc, server)
	accessv1.RegisterAccessManagementServiceServer(rpc, server)
	return &AccessReceiver{rpc: rpc}, nil
}

type accessBearerKey struct{}

func requireAccessAuthority(authorityID string, separateCredentials ...string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return nil, errAccessUnavailable
		}
		tlsPeer, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || !tlsPeer.State.HandshakeComplete {
			return nil, errAccessUnavailable
		}
		pins := metadata.ValueFromIncomingContext(ctx, AuthorityIDHeader)
		if len(pins) != 1 || pins[0] != authorityID {
			return nil, errAccessAuthorityMismatch
		}
		headers := metadata.ValueFromIncomingContext(ctx, "authorization")
		if slices.Contains(separateCredentials, info.FullMethod) {
			if len(headers) != 0 {
				return nil, errAccessUnauthenticated
			}
			return next(ctx, req)
		}
		bearer, err := rpcauth.Bearer(headers)
		if err != nil {
			return nil, errAccessUnauthenticated
		}
		return next(context.WithValue(ctx, accessBearerKey{}, bearer), req)
	}
}

func accessCredential(ctx context.Context) string { return ctx.Value(accessBearerKey{}).(string) }

var (
	errAccessInvalidArgument   = status.Error(codes.InvalidArgument, "invalid access request")
	errAccessUnauthenticated   = status.Error(codes.Unauthenticated, "invalid or missing bearer credential")
	errAccessPermissionDenied  = status.Error(codes.PermissionDenied, "access denied")
	errAccessNotFound          = status.Error(codes.NotFound, "access record not found")
	errAccessConflict          = status.Error(codes.AlreadyExists, "access record conflicts with request")
	errAccessUnavailable       = status.Error(codes.Unavailable, "access authority unavailable")
	errAccessAuthorityMismatch = accessStatusReason(codes.Unavailable, "access authority pin does not match", "AUTHORITY_MISMATCH")
	errAccessLastAdmin         = accessStatusReason(codes.FailedPrecondition, "last enabled administrator needs a usable nonexpiring credential", "LAST_ADMIN")
	errAccessAssignmentChanged = accessStatusReason(codes.FailedPrecondition, "assignment no longer matches the expected role", "ASSIGNMENT_CHANGED")
	errAccessReceiptUnknown    = accessStatusReason(codes.NotFound, "no matching committed receipt; outcome unknown", "OUTCOME_UNKNOWN")
)

func accessStatusReason(code codes.Code, message, reason string) error {
	st, err := status.New(code, message).WithDetails(&errdetails.ErrorInfo{Domain: "access.v1", Reason: reason})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

func accessWireError(err error) error {
	switch {
	case errors.Is(err, access.ErrInvalidArgument):
		return errAccessInvalidArgument
	case errors.Is(err, access.ErrUnauthenticated):
		return errAccessUnauthenticated
	case errors.Is(err, access.ErrPermissionDenied):
		return errAccessPermissionDenied
	case errors.Is(err, access.ErrNotFound):
		return errAccessNotFound
	case errors.Is(err, access.ErrConflict):
		return errAccessConflict
	case errors.Is(err, access.ErrAuthorityMismatch):
		return errAccessAuthorityMismatch
	case errors.Is(err, access.ErrLastAdmin):
		return errAccessLastAdmin
	case errors.Is(err, access.ErrAssignmentChanged):
		return errAccessAssignmentChanged
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "access request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "access request deadline exceeded")
	default:
		return errAccessUnavailable
	}
}
