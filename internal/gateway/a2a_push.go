package gateway

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// PushTask is a request-scoped handle for a caller authorized on the original route.
type PushTask struct {
	A2ATaskRoute
	PushBindings
}

type PushBindings interface {
	Reserve(context.Context, PushBinding, time.Time) (PushReservation, error)
	Settle(context.Context, PushReservation, PushOutcome) error
	Binding(context.Context, string) (PushBinding, error)
	Bindings(ctx context.Context, after string, n int, accessBound bool) ([]PushBinding, error)
	Remove(context.Context, PushBinding) error
}

// A2ATransportStore persists atomic discovery registrations and per-task push
// configuration. A delivery lookup must also verify the owner's current route.
type A2ATransportStore interface {
	RegisterA2AInterface(context.Context, string, string, string, bool, bool) error
	A2AFeatures(context.Context, identity.Actor, string, string) (bool, bool, error)
	PushBindingsForTask(string) PushBindings
	ResolvePushDelivery(context.Context, [sha256.Size]byte) (PushDelivery, error)
}

// PushCredentialRef identifies the Access credential that authorized creation.
// It is not a bearer and never authorizes a task without current checks.
type PushCredentialRef struct{ AuthorityID, CredentialID string }

func (r PushCredentialRef) Bound() bool { return r.AuthorityID != "" && r.CredentialID != "" }

type PushBinding struct {
	ID, RemoteID, Destination, Token string
	RelayURL                         string
	Access                           PushCredentialRef
}

// ValidCredentialRef reports whether the binding has a complete Access reference.
func (b PushBinding) ValidCredentialRef() bool {
	if b.Access == (PushCredentialRef{}) {
		return b.RelayURL == ""
	}
	return b.Access.Bound() && len(b.Access.AuthorityID) <= 128 && len(b.Access.CredentialID) <= 128 && ValidateA2AHTTPS(b.RelayURL) == nil
}

// A pending reservation retains its provider ID and credential until acknowledged.
// Active replays no longer need a recoverable credential.
type PushReservation struct {
	PushBinding
	Credential string
	Retry      bool
	// Attempt is the storage-issued fence for the current provider request.
	Attempt string
}

type PushOutcome int

const (
	PushUncertain PushOutcome = iota
	PushRejected
	PushConfirmed
)

func (s *Service) ResolvePushTask(ctx context.Context, p identity.Actor, capability, id string) (PushTask, error) {
	r, err := s.ResolveA2ATask(ctx, p, capability, id)
	if err != nil {
		return PushTask{}, err
	}
	return PushTask{r, s.store.PushBindingsForTask(id)}, nil
}

type PushDelivery struct {
	Owner            identity.Actor
	Capability, Task string
	A2ATaskRoute
	PushBinding
}

// ResolvePushDelivery authenticates the provider's per-configuration bearer, then
// checks the task owner's current grant and endpoint before every callback.
func (s *Service) ResolvePushDelivery(ctx context.Context, bearer string) (PushDelivery, error) {
	return s.store.ResolvePushDelivery(ctx, sha256.Sum256([]byte(bearer)))
}
