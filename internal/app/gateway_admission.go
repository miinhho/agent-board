package app

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type scopedAdmission interface {
	Admit(context.Context, string, string) (access.Admission, error)
}

// The composition owner supplies either its joined Access store or a dedicated
// split Access client. Domain endpoints own neither resource.
type gatewayAdmission struct {
	authority      string
	source         scopedAdmission
	caller         func(context.Context, string) (*accessv1.GetCallerResponse, error)
	pushCredential func(context.Context, string, identity.Actor, string) error
	installed      bool
}

type operatorKey struct{}

func admissionBearer(headers []string) (string, error) {
	if len(headers) != 1 {
		return "", status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	scheme, bearer, ok := strings.Cut(headers[0], " ")
	if !ok || !strings.EqualFold(scheme, "bearer") || len(bearer) > 256 || auth.ValidateBearerToken(bearer) != nil {
		return "", status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	return bearer, nil
}

const admissionTimeout = 3 * time.Second

func (a *gatewayAdmission) decide(ctx context.Context, bearer, namespace string) (access.Admission, error) {
	return decideScope(ctx, a.source, a.authority, bearer, namespace)
}

func decideScope(ctx context.Context, source scopedAdmission, authority, bearer, namespace string) (access.Admission, error) {
	if !identity.ValidNamespace(namespace) {
		return access.Admission{}, status.Error(codes.InvalidArgument, identity.ErrInvalidNamespace.Error())
	}
	decisionCtx, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	admission, err := source.Admit(decisionCtx, bearer, namespace)
	if err != nil {
		return access.Admission{}, admissionError(ctx, err)
	}
	if admission.AuthorityID != authority || admission.Namespace != namespace ||
		!admission.Principal.Valid() || admission.CredentialID == "" || (admission.Role != access.Member && admission.Role != access.Operator) {
		return access.Admission{}, status.Error(codes.Unavailable, "Access admission unavailable")
	}
	if err := decisionCtx.Err(); err != nil {
		return access.Admission{}, admissionError(ctx, err)
	}
	return admission, nil
}

func (a *gatewayAdmission) checkPushCredential(ctx context.Context, owner identity.Actor, ref gateway.PushCredentialRef) error {
	if ref.AuthorityID != a.authority {
		return gateway.ErrForbidden
	}
	call, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	err := a.pushCredential(call, ref.AuthorityID, owner, ref.CredentialID)
	if err == nil && call.Err() == nil {
		return nil
	}
	if errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied {
		return gateway.ErrForbidden
	}
	return gateway.ErrAuthorityUnavailable
}

func (a *gatewayAdmission) admit(ctx context.Context, bearer, namespace string) (context.Context, error) {
	admission, err := a.decide(ctx, bearer, namespace)
	if err != nil {
		return nil, err
	}
	actor := identity.Actor{Principal: admission.Principal, Namespace: admission.Namespace}
	ctx = context.WithValue(ctx, actorKey{}, actor)
	if admission.Role == access.Operator {
		ctx = context.WithValue(ctx, operatorKey{}, actor)
	}
	if a.installed {
		ctx = a2ahttp.WithPushCredential(ctx, gateway.PushCredentialRef{AuthorityID: admission.AuthorityID, CredentialID: admission.CredentialID})
		ctx = gateway.WithDispatchAdmission(ctx, func(call context.Context, requireOperator bool) error {
			current, err := a.decide(call, bearer, namespace)
			if call.Err() != nil {
				return call.Err()
			}
			switch status.Code(err) {
			case codes.OK:
				if current.Principal == actor.Principal && current.CredentialID == admission.CredentialID &&
					(!requireOperator || current.Role == access.Operator) {
					return nil
				}
				return gateway.ErrForbidden
			case codes.Unauthenticated, codes.PermissionDenied:
				return gateway.ErrForbidden
			default:
				return gateway.ErrAuthorityUnavailable
			}
		})
	}
	return ctx, nil
}

func (a *gatewayAdmission) admitCaller(ctx context.Context) (*accessv1.GetCallerResponse, error) {
	bearer, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	call, cancel := context.WithTimeout(ctx, admissionTimeout)
	defer cancel()
	reply, err := a.caller(call, bearer)
	if err != nil {
		return nil, admissionError(ctx, err)
	}
	principal := identity.Principal{Kind: identity.Kind(reply.GetPrincipalKind()), SubjectID: reply.GetSubjectId()}
	if reply.GetAuthorityId() != a.authority || !principal.Valid() {
		return nil, status.Error(codes.Unavailable, "Access discovery unavailable")
	}
	if err := call.Err(); err != nil {
		return nil, admissionError(ctx, err)
	}
	return reply, nil
}

func decisionOperator(ctx context.Context, actor identity.Actor) bool {
	operator, ok := ctx.Value(operatorKey{}).(identity.Actor)
	return ok && operator == actor
}

func admissionError(ctx context.Context, err error) error {
	switch ctx.Err() {
	case context.Canceled:
		return status.Error(codes.Canceled, "caller canceled admission")
	case context.DeadlineExceeded:
		return status.Error(codes.DeadlineExceeded, "caller admission deadline expired")
	}
	switch {
	case errors.Is(err, access.ErrUnauthenticated) || status.Code(err) == codes.Unauthenticated:
		return status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	case errors.Is(err, access.ErrPermissionDenied) || status.Code(err) == codes.PermissionDenied:
		return status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	case errors.Is(err, access.ErrInvalidArgument) || status.Code(err) == codes.InvalidArgument:
		return status.Error(codes.InvalidArgument, identity.ErrInvalidNamespace.Error())
	default:
		return status.Error(codes.Unavailable, "Access admission unavailable")
	}
}

func (a *gatewayAdmission) unary() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		switch info.FullMethod {
		case accessv1.AccessService_GetCaller_FullMethodName, healthpb.Health_Check_FullMethodName, healthpb.Health_List_FullMethodName:
			return next(ctx, req)
		}
		scoped, err := a.admitRPC(ctx, req)
		if err != nil {
			return nil, err
		}
		return next(scoped, req)
	}
}

func (a *gatewayAdmission) admitRPC(ctx context.Context, req any) (context.Context, error) {
	request, ok := req.(interface{ GetNamespace() string })
	if !ok {
		return nil, status.Error(codes.Internal, "resource RPC has no namespace field")
	}
	bearer, err := admissionBearer(metadata.ValueFromIncomingContext(ctx, "authorization"))
	if err != nil {
		return nil, err
	}
	return a.admit(ctx, bearer, request.GetNamespace())
}

func (s resolvedSettings) gatewayHTTPAuth(next http.Handler) http.Handler {
	if s.gatewayAdmission != nil {
		return next
	}
	return s.credentials.HTTP(next)
}

func (s resolvedSettings) admitGatewayHTTP(w http.ResponseWriter, r *http.Request, namespace string, protectStream bool) (context.Context, bool) {
	ctx := r.Context()
	if s.gatewayAdmission == nil {
		principal, _ := auth.Principal(ctx)
		actor, err := s.identity.Admit(namespace, principal)
		if err == nil {
			return context.WithValue(ctx, actorKey{}, actor), true
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, identity.ErrNamespaceDenied.Error(), http.StatusForbidden)
		return nil, false
	}

	a := s.gatewayAdmission
	bearer, err := admissionBearer(r.Header.Values("Authorization"))
	if err == nil {
		var scoped context.Context
		scoped, err = a.admit(ctx, bearer, namespace)
		if err == nil {
			if protectStream && !a.installed {
				actor, _ := actorFrom(scoped)
				scoped = a2ahttp.WithStreamAdmission(scoped, func(call context.Context) error {
					current, err := a.decide(call, bearer, actor.Namespace)
					switch status.Code(err) {
					case codes.OK:
						if current.Principal == actor.Principal {
							return nil
						}
						return gateway.ErrForbidden
					case codes.Unauthenticated, codes.PermissionDenied:
						return gateway.ErrForbidden
					default:
						return err
					}
				})
			}
			return scoped, true
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	code := http.StatusServiceUnavailable
	switch status.Code(err) {
	case codes.Unauthenticated:
		w.Header().Set("WWW-Authenticate", "Bearer")
		code = http.StatusUnauthorized
	case codes.PermissionDenied:
		code = http.StatusForbidden
	case codes.InvalidArgument:
		code = http.StatusBadRequest
	}
	http.Error(w, status.Convert(err).Message(), code)
	return nil, false
}
