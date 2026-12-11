package grpctransport

import (
	"context"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type accessCallerSource interface {
	GetCaller(context.Context, string) (access.CallerSnapshot, error)
}

type configuredAccessCaller struct {
	accessv1.UnimplementedAccessServiceServer
	policy identity.Namespaces
}

func RegisterConfiguredAccessCaller(server grpc.ServiceRegistrar, policy identity.Namespaces) {
	accessv1.RegisterAccessServiceServer(server, configuredAccessCaller{policy: policy})
}

func (s configuredAccessCaller) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	principal, ok := auth.Principal(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "missing verified caller")
	}
	return &accessv1.GetCallerResponse{
		SubjectId: principal.SubjectID, PrincipalKind: string(principal.Kind), Namespaces: s.policy.AdmittedNames(principal),
	}, nil
}

type liveAccessCaller struct {
	accessv1.UnimplementedAccessServiceServer
	authority string
	read      func(context.Context, string) (access.CallerSnapshot, error)
}

func RegisterLiveAccessCaller(server grpc.ServiceRegistrar, authority string, read func(context.Context, string) (access.CallerSnapshot, error)) {
	accessv1.RegisterAccessServiceServer(server, liveAccessCaller{authority: authority, read: read})
}

func (s liveAccessCaller) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	bearer, err := rpcauth.Bearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, rpcauth.Timeout)
	defer cancel()
	caller, err := s.read(call, bearer)
	if err != nil {
		return nil, AccessAdmissionError(ctx, err)
	}
	if caller.AuthorityID != s.authority || !caller.Principal.Valid() {
		return nil, status.Error(codes.Unavailable, "Access discovery unavailable")
	}
	if err := call.Err(); err != nil {
		return nil, AccessAdmissionError(ctx, err)
	}
	return encodeAccessCaller(caller), nil
}

func (s *accessServer) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	return readAccessCaller(ctx, s.source)
}

func (s *accessGatewayServer) GetCaller(ctx context.Context, _ *accessv1.GetCallerRequest) (*accessv1.GetCallerResponse, error) {
	return readAccessCaller(ctx, s.source)
}

// readAccessCaller projects discovery only; it does not authorize a scoped operation.
func readAccessCaller(ctx context.Context, source accessCallerSource) (*accessv1.GetCallerResponse, error) {
	caller, err := source.GetCaller(ctx, accessCredential(ctx))
	if err != nil {
		return nil, accessWireError(err)
	}
	return encodeAccessCaller(caller), nil
}

func encodeAccessCaller(caller access.CallerSnapshot) *accessv1.GetCallerResponse {
	res := &accessv1.GetCallerResponse{
		SubjectId: caller.Principal.SubjectID, PrincipalKind: string(caller.Principal.Kind),
		AuthorityId: caller.AuthorityID, AccessAdmin: caller.AccessAdmin,
	}
	if len(caller.Assignments) != 0 {
		res.Namespaces = make([]string, len(caller.Assignments))
		res.Admissions = make([]*accessv1.NamespaceAdmission, len(caller.Assignments))
		for i, a := range caller.Assignments {
			res.Namespaces[i] = a.Namespace
			res.Admissions[i] = &accessv1.NamespaceAdmission{Namespace: a.Namespace, Role: encodeAccessRole(a.Role)}
		}
	}
	return res
}

// GetCaller reads discovery data, not an authorization for a scoped operation.
func (c *GatewayAdmissionClient) GetCaller(ctx context.Context, bearer string) (access.CallerSnapshot, error) {
	res, err := c.rpc.GetCaller(c.requestContext(ctx, bearer), &accessv1.GetCallerRequest{})
	if err != nil {
		return access.CallerSnapshot{}, err
	}
	principal := identity.Principal{Kind: identity.Kind(res.GetPrincipalKind()), SubjectID: res.GetSubjectId()}
	caller := access.CallerSnapshot{Caller: access.Caller{
		AuthorityID: res.GetAuthorityId(), Principal: principal, AccessAdmin: res.GetAccessAdmin(),
	}}
	if admissions := res.GetAdmissions(); len(admissions) != 0 {
		caller.Assignments = make([]access.Assignment, len(admissions))
		for i, a := range admissions {
			caller.Assignments[i] = access.Assignment{Principal: principal, Namespace: a.GetNamespace(), Role: decodeAccessRole(a.GetRole())}
		}
	}
	return caller, nil
}
