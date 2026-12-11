package gateway

import (
	"context"
	"errors"
)

// ErrAuthorityUnavailable distinguishes a fresh Access refusal during an
// authority outage from a broken upstream or an authorization denial.
var ErrAuthorityUnavailable = errors.New("gateway Access authority unavailable")

// DispatchAdmission rechecks a verified caller at the outbound boundary.
// requireOperator is reserved for operator-only operations such as Card discovery.
type DispatchAdmission func(ctx context.Context, requireOperator bool) error

type dispatchAdmissionKey struct{}

func WithDispatchAdmission(ctx context.Context, check DispatchAdmission) context.Context {
	return context.WithValue(ctx, dispatchAdmissionKey{}, check)
}

// DispatchAdmissionFrom returns nil for callers outside the installed profile.
// Adapters capture the check before discarding other ingress context values.
func DispatchAdmissionFrom(ctx context.Context) DispatchAdmission {
	check, _ := ctx.Value(dispatchAdmissionKey{}).(DispatchAdmission)
	return check
}
