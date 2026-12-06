// Package execution owns the Task, Run, and Attempt lifecycle.
package execution

import (
	"context"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

// Inbox is the delivery interface consumed by Execution. The local and remote
// implementations authenticate the caller and the delivery's publisher.
type Inbox interface {
	// Claim leases a delivery. A false result means nothing was available.
	Claim(ctx context.Context, subscriptionID string) (Delivery, bool, error)
	// Ack settles a delivery only if its lease is still current. Execution calls
	// it after committing the signal and any resulting Run transition.
	Ack(ctx context.Context, lease Lease) error
	// Reject settles a permanently invalid delivery under its current lease.
	Reject(ctx context.Context, lease Lease, reason string) error
}

// Lease identifies a claim; an old token cannot settle a newer claim.
type Lease struct {
	SubscriptionID string
	DeliveryID     string
	Token          string
	ExpiresAt      time.Time
}

// Delivery carries an authenticated publisher and the unchanged event payload.
// A message ID is stable across redelivery; a lease token is not.
type Delivery struct {
	Lease
	MessageID string
	Publisher identity.Principal
	Payload   []byte
}

// WorkspaceRunner is the capability Execution uses to run a program in an
// existing workspace. A cancelled call is not proof that the program stopped.
type WorkspaceRunner interface {
	Run(ctx context.Context, command WorkspaceCommand) (WorkspaceResult, error)
}

// WorkspaceCommand identifies the attempt and specifies an executable with
// arguments, not an implicit shell command.
type WorkspaceCommand struct {
	WorkspaceID string
	RunID       string
	AttemptID   string
	Argv        []string
}

// WorkspaceResult reports a program exit, including a nonzero exit code.
// Transport or provider failures are errors, not program exits.
type WorkspaceResult struct {
	ExitCode int
}
