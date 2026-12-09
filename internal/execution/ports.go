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

// ProgramStopper reports confirmation only for the specified attempt. An
// unavailable stopper leaves the durable request pending for another CancelRun.
type ProgramStopper interface {
	StopAttempt(ctx context.Context, owner identity.Actor, workspaceID, attemptID string) (confirmed bool, err error)
}
