package workspace

import (
	"context"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

var ErrManagedAttemptConflict = errors.New("workspace managed attempt binding or evidence conflicts")

// ManagedAttemptBinding is the immutable relation authenticated by the managed
// launch receiver. CommandID is an Execution binding ID, not a provider handle.
type ManagedAttemptBinding struct {
	AuthorityID, ExecutionID, WorkspaceServiceID string
	Owner                                        identity.Actor
	Workload                                     identity.Principal
	RunID, AttemptID, WorkspaceID, CommandID     string
}

func (b ManagedAttemptBinding) valid() bool {
	if b.Owner.Kind != identity.User || b.Workload.Kind != identity.Workload || !identity.ValidNamespace(b.Owner.Namespace) {
		return false
	}
	for _, id := range [...]string{b.AuthorityID, b.ExecutionID, b.WorkspaceServiceID, b.Owner.SubjectID,
		b.Workload.SubjectID, b.RunID, b.AttemptID, b.WorkspaceID, b.CommandID} {
		if !managedAttemptID(id) {
			return false
		}
	}
	return true
}

func managedAttemptID(id string) bool { return id != "" && len(id) <= 256 && safeText(id) }

type ManagedAttemptState string

const (
	ManagedAttemptUnknown  ManagedAttemptState = ""
	ManagedAttemptPrepared ManagedAttemptState = "prepared"
	ManagedAttemptReserved ManagedAttemptState = "submit_reserved"
	ManagedAttemptNoSubmit ManagedAttemptState = "sealed_no_submit"
	ManagedAttemptNoStart  ManagedAttemptState = "stopped_before_submit"
	ManagedAttemptStopping ManagedAttemptState = "stop_pending"
	ManagedAttemptExited   ManagedAttemptState = "exit_confirmed"
)

type ManagedAdmissionRejection string

const (
	ManagedAdmissionDenied      ManagedAdmissionRejection = "admission_denied"
	ManagedAdmissionUnavailable ManagedAdmissionRejection = "admission_unavailable"
)

// ManagedProviderCommand combines the configured connector identity, the
// Workspace-owned resource ID and, when observed, the provider command handle.
// It is evidence, not authorization to invoke a provider operation.
type ManagedProviderCommand struct {
	ConnectorID, ResourceID, Handle string
}

// ManagedAttemptEvidence is only a committed Workspace result. Unknown is not
// no-start: the managed launch may not have reached Workspace yet.
type ManagedAttemptEvidence struct {
	State           ManagedAttemptState
	AdmissionReason ManagedAdmissionRejection
	ProviderCommand ManagedProviderCommand
}

// Read returns only the evidence for the exact binding. It does not register
// or reserve a command, including when the binding is unknown.
func (s *ManagedAttemptStore) Read(ctx context.Context, binding ManagedAttemptBinding) (ManagedAttemptEvidence, error) {
	key, err := managedBindingKey(binding)
	if err != nil {
		return ManagedAttemptEvidence{}, err
	}
	return readManagedAttempt(s.db.QueryRowContext(ctx, s.queries.read, key.attempt[:]), key)
}

// ReserveSubmission grants submission only to the caller whose transition
// from prepared commits while its Workspace remains active. An inactive
// Workspace fences a prepared attempt without claiming an Access refusal.
func (s *ManagedAttemptStore) ReserveSubmission(ctx context.Context, binding ManagedAttemptBinding) (bool, error) {
	won := false
	evidence, err := s.change(ctx, binding, func(current *ManagedAttemptEvidence) error {
		if current.State == ManagedAttemptPrepared {
			current.State = ManagedAttemptReserved
			won = true
		}
		return nil
	})
	return won && evidence.State == ManagedAttemptReserved, err
}

// SealNoSubmit records an admission refusal only while submission has not been
// reserved. The result may instead be the conflicting, already committed state.
func (s *ManagedAttemptStore) SealNoSubmit(ctx context.Context, binding ManagedAttemptBinding, reason ManagedAdmissionRejection) (ManagedAttemptEvidence, error) {
	if reason != ManagedAdmissionDenied && reason != ManagedAdmissionUnavailable {
		return ManagedAttemptEvidence{}, ErrInvalidArgument
	}
	return s.change(ctx, binding, func(current *ManagedAttemptEvidence) error {
		if current.State == ManagedAttemptPrepared {
			current.State, current.AdmissionReason = ManagedAttemptNoSubmit, reason
		}
		return nil
	})
}

// RequestStop fences a known prepared command or leaves a reserved command
// pending. It never registers an unknown binding or confirms provider exit.
func (s *ManagedAttemptStore) RequestStop(ctx context.Context, binding ManagedAttemptBinding) (ManagedAttemptEvidence, error) {
	return s.change(ctx, binding, func(current *ManagedAttemptEvidence) error {
		switch current.State {
		case ManagedAttemptPrepared:
			current.State = ManagedAttemptNoStart
		case ManagedAttemptReserved:
			current.State = ManagedAttemptStopping
		}
		return nil
	})
}

// BindHandle records the identity observed by the provider callback. A pending
// stop stays pending when its handle arrives; this method never interrupts it.
func (s *ManagedAttemptStore) BindHandle(ctx context.Context, binding ManagedAttemptBinding, command ManagedProviderCommand) (ManagedAttemptEvidence, error) {
	if command.Handle == "" || !safeText(command.Handle) {
		return ManagedAttemptEvidence{}, ErrInvalidArgument
	}
	return s.change(ctx, binding, func(current *ManagedAttemptEvidence) error {
		switch current.State {
		case ManagedAttemptReserved, ManagedAttemptStopping, ManagedAttemptExited:
			if current.ProviderCommand.ConnectorID != command.ConnectorID || current.ProviderCommand.ResourceID != command.ResourceID ||
				(current.ProviderCommand.Handle != "" && current.ProviderCommand.Handle != command.Handle) {
				return ErrManagedAttemptConflict
			}
			current.ProviderCommand.Handle = command.Handle
			return nil
		default:
			return ErrManagedAttemptConflict
		}
	})
}

// RecordExit persists externally verified terminal evidence for the stored
// command. It is not a provider status check or an interrupt acknowledgment.
func (s *ManagedAttemptStore) RecordExit(ctx context.Context, binding ManagedAttemptBinding, command ManagedProviderCommand) (ManagedAttemptEvidence, error) {
	if command.Handle == "" {
		return ManagedAttemptEvidence{}, ErrInvalidArgument
	}
	return s.change(ctx, binding, func(current *ManagedAttemptEvidence) error {
		if current.ProviderCommand != command {
			return ErrManagedAttemptConflict
		}
		switch current.State {
		case ManagedAttemptReserved, ManagedAttemptStopping:
			current.State = ManagedAttemptExited
		case ManagedAttemptExited:
		default:
			return ErrManagedAttemptConflict
		}
		return nil
	})
}
