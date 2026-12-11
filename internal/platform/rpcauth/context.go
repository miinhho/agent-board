package rpcauth

import (
	"context"
	"time"

	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type actorKey struct{}

type admittedActor struct {
	actor    identity.Actor
	operator bool
}

func Actor(ctx context.Context) (identity.Actor, error) {
	if admission, ok := ctx.Value(actorKey{}).(admittedActor); ok {
		return admission.actor, nil
	}
	return identity.Actor{}, status.Error(codes.Unauthenticated, "missing verified caller")
}

func WithActor(ctx context.Context, actor identity.Actor) context.Context {
	return WithScopedActor(ctx, actor, false)
}

// WithScopedActor records a verified actor and their role for this namespace.
func WithScopedActor(ctx context.Context, actor identity.Actor, operator bool) context.Context {
	return context.WithValue(ctx, actorKey{}, admittedActor{actor: actor, operator: operator})
}

func IsOperator(ctx context.Context, actor identity.Actor) bool {
	admission, ok := ctx.Value(actorKey{}).(admittedActor)
	return ok && admission.operator && admission.actor == actor
}

func Bearer(headers []string) (string, error) {
	if len(headers) != 1 {
		return "", status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	bearer, err := auth.ParseBearer(headers[0])
	if err != nil || len(bearer) > 256 || auth.ValidateBearerToken(bearer) != nil {
		return "", status.Error(codes.Unauthenticated, auth.ErrUnauthenticated.Error())
	}
	return bearer, nil
}

const Timeout = 3 * time.Second
