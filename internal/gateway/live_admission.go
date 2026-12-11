package gateway

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/access"
)

// LiveDispatch rechecks the same credential and scope before a side effect.
// Ingress owns authentication and supplies a decision from the selected authority.
func LiveDispatch(admitted access.Admission, decide func(context.Context) (access.Admission, error)) DispatchAdmission {
	return func(ctx context.Context, requireOperator bool) error {
		current, err := decide(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		switch {
		case err == nil:
			if current.Caller == admitted.Caller && current.Namespace == admitted.Namespace &&
				(!requireOperator || current.Role == access.Operator) {
				return nil
			}
			return ErrForbidden
		case errors.Is(err, access.ErrUnauthenticated), errors.Is(err, access.ErrPermissionDenied):
			return ErrForbidden
		default:
			return ErrAuthorityUnavailable
		}
	}
}
