package app

import (
	"context"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/rpcauth"
	grpctransport "github.com/miinhho/agent-board/internal/transport/grpc"
)

type registeredRuntimeOriginKey struct{}

// The composition owner supplies either its joined Access store or a dedicated
// split Access client. Domain endpoints own neither resource.
type gatewayAdmission struct {
	authority      string
	source         access.ScopeSource
	caller         func(context.Context, string) (access.CallerSnapshot, error)
	pushCredential func(context.Context, string, identity.Actor, string) error
	inventory      access.InventoryAdmitter
	registered     bool
}

func (a *gatewayAdmission) admit(ctx context.Context, bearer, namespace string) (context.Context, error) {
	decide := func(call context.Context) (access.Admission, error) {
		return access.ReadScope(call, a.source, a.authority, bearer, namespace)
	}
	admission, err := decide(ctx)
	if err != nil {
		return nil, err
	}
	ctx = grpctransport.WithDecision(ctx, admission)
	ctx = a2ahttp.WithPushCredential(ctx, gateway.PushCredentialRef{AuthorityID: admission.AuthorityID, CredentialID: admission.CredentialID})
	ctx = gateway.WithDispatchAdmission(ctx, gateway.LiveDispatch(admission, decide))
	if a.registered {
		ctx = context.WithValue(ctx, registeredRuntimeOriginKey{}, admission)
	}
	return ctx, nil
}

func (a *gatewayAdmission) admitInventory(ctx context.Context, bearer, namespace string) (context.Context, error) {
	if a.inventory == nil || len(bearer) > access.MaxInventoryTokenBytes {
		return nil, access.ErrUnauthenticated
	}
	call, cancel := context.WithTimeout(ctx, access.DecisionTimeout)
	defer cancel()
	decision, err := a.inventory(call, bearer, namespace)
	if call.Err() != nil {
		return nil, call.Err()
	}
	if err != nil {
		return nil, err
	}
	if decision.AuthorityID != a.authority || decision.Actor.Namespace != namespace ||
		decision.Actor.Kind != identity.User || !decision.Actor.Valid() {
		return nil, access.ErrAuthorityMismatch
	}
	return rpcauth.WithScopedActor(ctx, decision.Actor, true), nil
}
