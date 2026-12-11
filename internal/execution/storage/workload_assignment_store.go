package storage

import (
	"context"
	"database/sql"
	"errors"
	"github.com/miinhho/agent-board/internal/execution"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const workloadAssignmentVersion = 1

type WorkloadAssignmentStore struct{ *sqlStore }

var _ execution.InstalledStore = (*WorkloadAssignmentStore)(nil)

func (s *WorkloadAssignmentStore) writeAssignment(ctx context.Context, namespace string, operation func(queries) error) error {
	return s.write(ctx, func(q queries) error {
		if err := q.lockAssignmentNamespace(ctx, namespace); err != nil {
			return err
		}
		return operation(q)
	})
}

func (q queries) lockAssignmentNamespace(ctx context.Context, namespace string) error {
	switch q.driver {
	case "mysql":
		// A duplicate-key error takes a shared record lock in InnoDB.
		// Acquire the exclusive lock directly to avoid a promotion deadlock.
		_, err := q.exec(ctx, qUpsertAssignmentNamespace, q.value(namespace))
		return err
	case "postgres":
		if _, err := q.insertUnique(ctx, qEnsureAssignmentNamespace, q.value(namespace)); err != nil {
			return err
		}
		var found string
		return q.one(ctx, qLockAssignmentNamespace, q.value(namespace)).Scan(&found)
	default: // SQLite already holds the write lock.
		return nil
	}
}

func (s *WorkloadAssignmentStore) ReadWorkloadAssignment(ctx context.Context, namespace, ownerID string) (execution.WorkloadAssignment, error) {
	return readWorkloadAssignment(ctx, s.queries, namespace, ownerID)
}

func readWorkloadAssignment(ctx context.Context, q queries, namespace, ownerID string) (execution.WorkloadAssignment, error) {
	out := execution.WorkloadAssignment{Namespace: namespace, OwnerID: ownerID}

	var storedOwner string
	err := q.one(ctx, qReadAssignment, q.value(namespace), q.key(ownerID)).Scan(&storedOwner, &out.WorkloadID, &out.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return execution.WorkloadAssignment{}, err
	}
	if storedOwner != ownerID {
		return execution.WorkloadAssignment{}, execution.ErrConflict
	}
	return out, nil
}

func (s *WorkloadAssignmentStore) PrepareWorkloadAssignment(ctx context.Context, actor identity.Actor, intent execution.AssignmentIntent) (receipt execution.WorkloadAssignmentReceipt, found bool, err error) {
	err = s.writeAssignment(ctx, actor.Namespace, func(q queries) error {
		var lookupErr error
		receipt, found, lookupErr = replayWorkloadAssignment(ctx, q, actor, intent)
		if found || lookupErr != nil {
			return lookupErr
		}
		return checkAssignmentIntent(ctx, q, actor.Namespace, intent)
	})
	return receipt, found, err
}

func replayWorkloadAssignment(ctx context.Context, q queries, actor identity.Actor, intent execution.AssignmentIntent) (execution.WorkloadAssignmentReceipt, bool, error) {
	out := execution.WorkloadAssignmentReceipt{Assignment: execution.WorkloadAssignment{Namespace: actor.Namespace}}

	var storedOperator string
	err := q.one(ctx, qReplayAssignment,
		q.value(actor.Namespace), q.key(actor.SubjectID), q.key(intent.RequestID)).Scan(&storedOperator, &out.RequestID, &out.Action, &out.Assignment.OwnerID,
		&out.Assignment.WorkloadID, &out.ExpectedRevision, &out.Assignment.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return execution.WorkloadAssignmentReceipt{}, false, nil
	}
	if err != nil {
		return execution.WorkloadAssignmentReceipt{}, false, err
	}
	if storedOperator != actor.SubjectID || out.RequestID != intent.RequestID || out.Action != intent.Action ||
		out.Assignment.OwnerID != intent.OwnerID || out.Assignment.WorkloadID != intent.WorkloadID || out.ExpectedRevision != intent.Expected {
		return execution.WorkloadAssignmentReceipt{}, false, execution.ErrConflict
	}
	return out, true, nil
}

func (s *WorkloadAssignmentStore) WriteWorkloadAssignment(ctx context.Context, actor identity.Actor, intent execution.AssignmentIntent, validationErr error) (execution.WorkloadAssignmentReceipt, error) {
	var receipt execution.WorkloadAssignmentReceipt
	err := s.writeAssignment(ctx, actor.Namespace, func(q queries) error {
		prior, found, err := replayWorkloadAssignment(ctx, q, actor, intent)
		if found || err != nil {
			receipt = prior
			return err
		}
		if err := checkAssignmentIntent(ctx, q, actor.Namespace, intent); err != nil {
			return err
		}
		if validationErr != nil {
			return validationErr
		}
		if intent.Action == execution.WorkloadAssignmentSet {
			if err := reserveAssignmentWorkload(ctx, q, actor.Namespace, intent.OwnerID, intent.WorkloadID); err != nil {
				return err
			}
		}
		committed := intent.Expected + 1
		if intent.Expected == 0 {
			if err := insertWorkloadAssignment(ctx, q, actor.Namespace, intent.OwnerID, intent.WorkloadID, committed); err != nil {
				return err
			}
		} else {

			if _, err := q.exec(ctx, qUpdateAssignment, q.value(intent.WorkloadID), committed, q.value(actor.Namespace), q.key(intent.OwnerID)); err != nil {
				return err
			}
		}
		if _, err := q.exec(ctx, qWriteAssignmentReceipt, q.value(actor.Namespace), q.value(actor.SubjectID), q.value(intent.RequestID), intent.Action,
			q.value(intent.OwnerID), q.value(intent.WorkloadID), intent.Expected, committed); err != nil {
			return err
		}
		receipt = execution.WorkloadAssignmentReceipt{
			RequestID: intent.RequestID, Action: intent.Action, ExpectedRevision: intent.Expected,
			Assignment: execution.WorkloadAssignment{Namespace: actor.Namespace, OwnerID: intent.OwnerID, WorkloadID: intent.WorkloadID, Revision: committed},
		}
		return nil
	})
	if err != nil {
		return execution.WorkloadAssignmentReceipt{}, err
	}
	return receipt, nil
}

func checkAssignmentIntent(ctx context.Context, q queries, namespace string, intent execution.AssignmentIntent) error {
	if !execution.ValidAssignmentID(intent.OwnerID) || (intent.Action == execution.WorkloadAssignmentSet && !execution.ValidAssignmentID(intent.WorkloadID)) {
		return execution.ErrInvalid
	}
	current, err := readWorkloadAssignment(ctx, q, namespace, intent.OwnerID)
	if err != nil {
		return err
	}
	if current.Revision != intent.Expected {
		return execution.ErrAssignmentRevision
	}
	return nil
}

func reserveAssignmentWorkload(ctx context.Context, q queries, namespace, ownerID, workloadID string) error {
	if _, err := q.insertUnique(ctx, qInsertAssignmentWorkloadOwner, q.value(namespace), q.value(workloadID), q.value(ownerID)); err != nil {
		return err
	}

	var storedWorkload, originalOwner string
	if err := q.one(ctx, qReadAssignmentWorkloadOwner, q.value(namespace), q.key(workloadID)).Scan(&storedWorkload, &originalOwner); err != nil {
		return err
	}
	if storedWorkload != workloadID || originalOwner != ownerID {
		return execution.ErrAssignmentUnavailable
	}
	return nil
}

func insertWorkloadAssignment(ctx context.Context, q queries, namespace, ownerID, workloadID string, revision execution.AssignmentRevision) error {
	_, err := q.exec(ctx, qInsertAssignment, q.value(namespace), q.value(ownerID), q.value(workloadID), revision)
	return err
}

func (s *WorkloadAssignmentStore) TaskInboxConsumer(ctx context.Context, owner identity.Actor, taskID string) (string, error) {
	if !verifiedUser(owner) {
		return "", execution.ErrUnauthorized
	}
	var workloadID string
	q := s.queries
	err := q.one(ctx, qTaskInboxConsumer,
		q.value(taskID), q.value(owner.Namespace), q.value(owner.SubjectID)).Scan(&workloadID)
	return workloadID, asNotFound(err)
}

func recordAssignmentFormat(ctx context.Context, q queries) error {
	_, err := q.exec(ctx, qRecordAssignmentFormat, workloadAssignmentVersion)
	return err
}
