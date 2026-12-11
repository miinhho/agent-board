// Package execution owns the Task, Run, and Attempt lifecycle.
package execution

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// ErrStaleLease means the lease is no longer current. Retrying settlement with
// the same token cannot succeed, even if the previous settlement was accepted.
var ErrStaleLease = errors.New("inbox delivery lease is no longer current")

// Inbox is the delivery interface consumed by Execution. The local and remote
// implementations authenticate the caller and the delivery's publisher.
type Inbox interface {
	// Claim leases a delivery. A false result means nothing was available.
	Claim(ctx context.Context, subscriptionID string) (Delivery, bool, error)
	// Ack settles a delivery only if its lease is still current. Execution calls
	// it after committing the signal and any resulting Run transition.
	// Return ErrStaleLease if the lease is no longer current.
	Ack(ctx context.Context, lease Lease) error
	// Reject settles a permanently invalid delivery under its current lease.
	// Return ErrStaleLease if the lease is no longer current.
	Reject(ctx context.Context, lease Lease, reason string) error
}

// Lease identifies a claim; an old token cannot settle a newer claim.
type Lease struct {
	Namespace      string
	SubscriptionID string
	DeliveryID     string
	Token          string
	ExpiresAt      time.Time
}

// Delivery carries an authenticated publisher and the unchanged event payload.
// A message ID is stable across redelivery; a lease token is not.
type Delivery struct {
	Lease
	MessageID            string
	Publisher            identity.Principal
	Payload              []byte
	PublisherTraceparent string // Optional correlation metadata, never publisher authority.
}

// ProgramRunner runs the attempt as its owner. Remote Workspace calls must
// carry narrowly scoped delegation that Workspace can verify independently.
// Return promptly on cancellation; the external program may outlive the call.
type ProgramRunner interface {
	Run(context.Context, AttemptInput) (Outcome, error)
}

// AttemptNotSubmitted may be returned directly by a trusted runner only when
// it did not send the launch or verified Workspace's exact no-start proof.
// Transport errors and undifferentiated status codes are not proof.
type AttemptNotSubmitted struct {
	Owner                         identity.Actor
	RunID, WorkspaceID, AttemptID string
	Reason                        AttemptReason
}

func (e *AttemptNotSubmitted) Error() string { return string(e.Reason) }

func (e *AttemptNotSubmitted) matches(in AttemptInput) bool {
	return (e.Reason == AttemptAdmissionDenied || e.Reason == AttemptAdmissionUnavailable) &&
		e.Owner == in.Run.Owner && e.RunID == in.Run.ID &&
		e.WorkspaceID == in.Spec.WorkspaceID && e.AttemptID == in.Attempt.ID
}

// ProgramStopper receives the exact target from an already-authorized durable
// stop. It must report confirmation only for that target. An unavailable
// stopper leaves the request pending for reconciliation, independent of the
// user's connection.
type ProgramStopper interface {
	StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (confirmed bool, err error)
}

// CommandClaimStopper is the installed runner's cleanup capability. It receives
// only committed, leased stops; the Run workload is historical provenance.
type CommandClaimStopper interface {
	StopClaim(context.Context, CommandStopClaim) (confirmed bool, err error)
}
