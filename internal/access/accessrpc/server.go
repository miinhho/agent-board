package accessrpc

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"strings"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

const AuthorityIDHeader = "x-agent-board-authority-id"

type server struct {
	accessv1.UnimplementedAccessServiceServer
	accessv1.UnimplementedAccessManagementServiceServer
	store *access.Store
}

// Receiver exposes the TLS listener lifecycle without exposing gRPC registration
// or another serving path.
type Receiver struct{ rpc *grpc.Server }

func (r *Receiver) Serve(lis net.Listener) error { return r.rpc.Serve(lis) }
func (r *Receiver) Stop()                        { r.rpc.Stop() }
func (r *Receiver) GracefulStop()                { r.rpc.GracefulStop() }

// NewServer owns Access RPC registration. The caller owns the listener, store,
// and lifecycle; this server never registers management on a domain endpoint.
func NewServer(store *access.Store, config *tls.Config) (*Receiver, error) {
	return newServer(store, config, nil)
}

func newServer(store *access.Store, config *tls.Config, registerDecision func(grpc.ServiceRegistrar)) (*Receiver, error) {
	if store == nil || config == nil || (len(config.Certificates) == 0 && config.GetCertificate == nil && config.GetConfigForClient == nil) {
		return nil, errors.New("access RPC requires a store and server TLS certificate")
	}
	rpc := grpc.NewServer(grpc.Creds(credentials.NewTLS(config)), grpc.WaitForHandlers(true), grpc.UnaryInterceptor(requireAuthority(store.AuthorityID(), "")))
	s := &server{store: store}
	accessv1.RegisterAccessServiceServer(rpc, s)
	accessv1.RegisterAccessManagementServiceServer(rpc, s)
	if registerDecision != nil {
		registerDecision(rpc)
	}
	return &Receiver{rpc: rpc}, nil
}

type bearerKey struct{}

func requireAuthority(authorityID, bearerlessMethod string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return nil, errUnavailable
		}
		tlsPeer, ok := p.AuthInfo.(credentials.TLSInfo)
		if !ok || !tlsPeer.State.HandshakeComplete {
			return nil, errUnavailable
		}
		pins := metadata.ValueFromIncomingContext(ctx, AuthorityIDHeader)
		if len(pins) != 1 || pins[0] != authorityID {
			return nil, errAuthorityMismatch
		}
		headers := metadata.ValueFromIncomingContext(ctx, "authorization")
		if bearerlessMethod != "" && info.FullMethod == bearerlessMethod {
			if len(headers) != 0 {
				return nil, errUnauthenticated
			}
			return next(ctx, req)
		}
		if len(headers) != 1 {
			return nil, errUnauthenticated
		}
		scheme, bearer, ok := strings.Cut(headers[0], " ")
		if !ok || !strings.EqualFold(scheme, "bearer") || bearer == "" {
			return nil, errUnauthenticated
		}
		return next(context.WithValue(ctx, bearerKey{}, bearer), req)
	}
}

func credential(ctx context.Context) string { return ctx.Value(bearerKey{}).(string) }

func (s *server) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	return ReadCaller(ctx, s.store, credential(ctx))
}

// ReadCaller projects discovery only; it does not authorize a scoped operation.
func ReadCaller(ctx context.Context, store *access.Store, bearer string) (*accessv1.GetCallerResponse, error) {
	caller, err := store.GetCaller(ctx, bearer)
	if err != nil {
		return nil, wireError(err)
	}
	res := &accessv1.GetCallerResponse{
		SubjectId: caller.Principal.SubjectID, PrincipalKind: string(caller.Principal.Kind),
		AuthorityId: caller.AuthorityID, AccessAdmin: caller.AccessAdmin,
	}
	if len(caller.Assignments) != 0 {
		res.Namespaces = make([]string, len(caller.Assignments))
		res.Admissions = make([]*accessv1.NamespaceAdmission, len(caller.Assignments))
		for i, a := range caller.Assignments {
			res.Namespaces[i] = a.Namespace
			res.Admissions[i] = &accessv1.NamespaceAdmission{Namespace: a.Namespace, Role: encodeRole(a.Role)}
		}
	}
	return res, nil
}

var (
	errInvalidArgument   = status.Error(codes.InvalidArgument, "invalid access request")
	errUnauthenticated   = status.Error(codes.Unauthenticated, "invalid or missing bearer credential")
	errPermissionDenied  = status.Error(codes.PermissionDenied, "access denied")
	errNotFound          = status.Error(codes.NotFound, "access record not found")
	errConflict          = status.Error(codes.AlreadyExists, "access record conflicts with request")
	errUnavailable       = status.Error(codes.Unavailable, "access authority unavailable")
	errAuthorityMismatch = statusReason(codes.Unavailable, "access authority pin does not match", "AUTHORITY_MISMATCH")
	errLastAdmin         = statusReason(codes.FailedPrecondition, "last enabled administrator needs a usable nonexpiring credential", "LAST_ADMIN")
	errAssignmentChanged = statusReason(codes.FailedPrecondition, "assignment no longer matches the expected role", "ASSIGNMENT_CHANGED")
	errReceiptUnknown    = statusReason(codes.NotFound, "no matching committed receipt; outcome unknown", "OUTCOME_UNKNOWN")
)

func statusReason(code codes.Code, message, reason string) error {
	st, err := status.New(code, message).WithDetails(&errdetails.ErrorInfo{Domain: "access.v1", Reason: reason})
	if err != nil {
		panic(err)
	}
	return st.Err()
}

func wireError(err error) error {
	switch {
	case errors.Is(err, access.ErrInvalidArgument):
		return errInvalidArgument
	case errors.Is(err, access.ErrUnauthenticated):
		return errUnauthenticated
	case errors.Is(err, access.ErrPermissionDenied):
		return errPermissionDenied
	case errors.Is(err, access.ErrNotFound):
		return errNotFound
	case errors.Is(err, access.ErrConflict):
		return errConflict
	case errors.Is(err, access.ErrLastAdmin):
		return errLastAdmin
	case errors.Is(err, access.ErrAssignmentChanged):
		return errAssignmentChanged
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, "access request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, "access request deadline exceeded")
	default:
		return errUnavailable
	}
}
