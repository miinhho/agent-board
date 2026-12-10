package execution

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"slices"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

//go:embed schema/sqlite_workload_assignment.sql
var sqliteAssignmentSchema string

const sqliteAssignmentVersion = 1

type WorkloadAssignmentSQLiteStore struct{ store *sqlStore }

type WorkloadAssignmentSeed struct {
	Namespace, OwnerID, WorkloadID string
}

type WorkloadAssignmentCutover struct {
	// Seeds come from the verified pre-cutover owner-to-worker configuration, not Inbox discovery.
	Seeds []WorkloadAssignmentSeed
	Admit WorkloadAssignmentAdmission
	// LookupInboxConsumer returns not registered only after an authoritative Inbox lookup.
	LookupInboxConsumer func(ctx context.Context, namespace, subscriptionID string) (workloadID string, registered bool, err error)
}

// OpenSQLiteWithWorkloadAssignments opts into the managed schema. Old writers
// must be stopped before cutover; they don't pin Task consumers. A completed
// cutover never imports seeds or consults the old Inbox mapping again.
func OpenSQLiteWithWorkloadAssignments(ctx context.Context, path string, cutover WorkloadAssignmentCutover) (*WorkloadAssignmentSQLiteStore, error) {
	base, err := openSQLiteStore(ctx, path)
	if err != nil {
		return nil, err
	}
	store := &WorkloadAssignmentSQLiteStore{store: base}
	if err := store.upgrade(ctx, cutover); err != nil {
		return nil, errors.Join(fmt.Errorf("upgrade Execution workload assignments: %w", err), store.Close())
	}
	return store, nil
}

func (s *WorkloadAssignmentSQLiteStore) Close() error { return s.store.Close() }

func (s *WorkloadAssignmentSQLiteStore) readWorkloadAssignment(ctx context.Context, namespace, ownerID string) (WorkloadAssignment, error) {
	return readWorkloadAssignment(ctx, s.store.queries, namespace, ownerID)
}

func readWorkloadAssignment(ctx context.Context, q queries, namespace, ownerID string) (WorkloadAssignment, error) {
	out := WorkloadAssignment{Namespace: namespace, OwnerID: ownerID}
	err := q.QueryRowContext(ctx, `SELECT workload_id, revision FROM execution_workload_assignments
		WHERE namespace = ? AND owner_id = ?`, namespace, ownerID).Scan(&out.WorkloadID, &out.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	return out, err
}

func (s *WorkloadAssignmentSQLiteStore) prepareWorkloadAssignment(ctx context.Context, actor identity.Actor, intent assignmentIntent) (receipt WorkloadAssignmentReceipt, found bool, err error) {
	err = s.store.write(ctx, func(q queries) error {
		var lookupErr error
		receipt, found, lookupErr = replayWorkloadAssignment(ctx, q, actor, intent)
		if found || lookupErr != nil {
			return lookupErr
		}
		return checkAssignmentIntent(ctx, q, actor.Namespace, intent)
	})
	return receipt, found, err
}

func replayWorkloadAssignment(ctx context.Context, q queries, actor identity.Actor, intent assignmentIntent) (WorkloadAssignmentReceipt, bool, error) {
	out := WorkloadAssignmentReceipt{RequestID: intent.requestID, Assignment: WorkloadAssignment{Namespace: actor.Namespace}}
	err := q.QueryRowContext(ctx, `SELECT action, owner_id, workload_id, expected_revision, committed_revision
		FROM execution_workload_assignment_receipts WHERE namespace = ? AND operator_id = ? AND request_id = ?`,
		actor.Namespace, actor.SubjectID, intent.requestID).Scan(&out.Action, &out.Assignment.OwnerID,
		&out.Assignment.WorkloadID, &out.ExpectedRevision, &out.Assignment.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return WorkloadAssignmentReceipt{}, false, nil
	}
	if err != nil {
		return WorkloadAssignmentReceipt{}, false, err
	}
	if out.Action != intent.action || out.Assignment.OwnerID != intent.ownerID ||
		out.Assignment.WorkloadID != intent.workloadID || out.ExpectedRevision != intent.expected {
		return WorkloadAssignmentReceipt{}, false, ErrConflict
	}
	return out, true, nil
}

func (s *WorkloadAssignmentSQLiteStore) writeWorkloadAssignment(ctx context.Context, actor identity.Actor, intent assignmentIntent, validationErr error) (WorkloadAssignmentReceipt, error) {
	var receipt WorkloadAssignmentReceipt
	// BEGIN IMMEDIATE is the SQLite write gate, including for a namespace with no assignment row.
	err := s.store.write(ctx, func(q queries) error {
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
		if intent.action == WorkloadAssignmentSet {
			if err := reserveAssignmentWorkload(ctx, q, actor.Namespace, intent.ownerID, intent.workloadID); err != nil {
				return err
			}
		}
		committed := intent.expected + 1
		if _, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignments (namespace, owner_id, workload_id, revision)
			VALUES (?, ?, ?, ?) ON CONFLICT (namespace, owner_id) DO UPDATE SET workload_id = excluded.workload_id, revision = excluded.revision`,
			actor.Namespace, intent.ownerID, intent.workloadID, committed); err != nil {
			return err
		}
		if _, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignment_receipts
			(namespace, operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, actor.Namespace, actor.SubjectID, intent.requestID, intent.action,
			intent.ownerID, intent.workloadID, intent.expected, committed); err != nil {
			return err
		}
		receipt = WorkloadAssignmentReceipt{
			RequestID: intent.requestID, Action: intent.action, ExpectedRevision: intent.expected,
			Assignment: WorkloadAssignment{Namespace: actor.Namespace, OwnerID: intent.ownerID, WorkloadID: intent.workloadID, Revision: committed},
		}
		return nil
	})
	if err != nil {
		return WorkloadAssignmentReceipt{}, err
	}
	return receipt, nil
}

func checkAssignmentIntent(ctx context.Context, q queries, namespace string, intent assignmentIntent) error {
	if !validAssignmentID(intent.ownerID) || (intent.action == WorkloadAssignmentSet && !validAssignmentID(intent.workloadID)) {
		return ErrInvalid
	}
	current, err := readWorkloadAssignment(ctx, q, namespace, intent.ownerID)
	if err != nil {
		return err
	}
	if current.Revision != intent.expected {
		return ErrAssignmentRevision
	}
	return nil
}

func reserveAssignmentWorkload(ctx context.Context, q queries, namespace, ownerID, workloadID string) error {
	if _, err := q.ExecContext(ctx, `INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id)
		VALUES (?, ?, ?) ON CONFLICT (namespace, workload_id) DO NOTHING`, namespace, workloadID, ownerID); err != nil {
		return err
	}
	var originalOwner string
	if err := q.QueryRowContext(ctx, `SELECT owner_id FROM execution_assignment_workload_owners
		WHERE namespace = ? AND workload_id = ?`, namespace, workloadID).Scan(&originalOwner); err != nil {
		return err
	}
	if originalOwner != ownerID {
		return ErrAssignmentUnavailable
	}
	return nil
}

func (s *WorkloadAssignmentSQLiteStore) TaskInboxConsumer(ctx context.Context, owner identity.Actor, taskID string) (string, error) {
	if !verifiedUser(owner) {
		return "", ErrUnauthorized
	}
	var workloadID string
	err := s.store.QueryRowContext(ctx, `SELECT c.workload_id FROM execution_task_inbox_consumers c
		JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = ? AND t.namespace = ? AND t.owner = ?`,
		taskID, owner.Namespace, owner.SubjectID).Scan(&workloadID)
	return workloadID, asNotFound(err)
}

func (s *WorkloadAssignmentSQLiteStore) upgrade(ctx context.Context, cutover WorkloadAssignmentCutover) error {
	current, err := sqliteAssignmentCurrent(ctx, s.store.queries)
	if err != nil {
		return err
	}
	if current {
		return ensureTaskDiscoveryIndex(ctx, s.store.queries)
	}
	legacy, err := sqliteAssignmentSignalTasks(ctx, s.store.queries)
	if err != nil {
		return err
	}
	seeds := slices.Clone(cutover.Seeds)
	owners, err := validateAssignmentCutover(ctx, seeds, legacy, cutover)
	if err != nil {
		return err
	}
	return s.store.write(ctx, func(q queries) error {
		if current, err := sqliteAssignmentCurrent(ctx, q); current || err != nil {
			return err
		}
		// An earlier read must not leave a concurrently added legacy Task unpinned.
		current, err := sqliteAssignmentSignalTasks(ctx, q)
		if err != nil {
			return err
		}
		if !slices.Equal(current, legacy) {
			return fmt.Errorf("%w: legacy Inbox bindings changed during upgrade", ErrAssignmentCutover)
		}
		if err := ensureTaskDiscoveryIndex(ctx, q); err != nil {
			return err
		}
		if _, err := q.ExecContext(ctx, sqliteAssignmentSchema); err != nil {
			return err
		}
		for _, seed := range seeds {
			if err := reserveAssignmentWorkload(ctx, q, seed.Namespace, seed.OwnerID, seed.WorkloadID); err != nil {
				return errors.Join(ErrAssignmentCutover, err)
			}
			if _, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignments (namespace, owner_id, workload_id, revision)
				VALUES (?, ?, ?, 1)`, seed.Namespace, seed.OwnerID, seed.WorkloadID); err != nil {
				return err
			}
		}
		for _, task := range legacy {
			if _, err := q.ExecContext(ctx, `INSERT INTO execution_task_inbox_consumers (task_id, workload_id) VALUES (?, ?)`,
				task.id, owners[task.owner]); err != nil {
				return err
			}
		}
		_, err = q.ExecContext(ctx, `INSERT INTO execution_workload_assignment_format (id, version) VALUES (1, ?)`, sqliteAssignmentVersion)
		return err
	})
}

func sqliteAssignmentCurrent(ctx context.Context, q queries) (bool, error) {
	var exists bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_schema
		WHERE type = 'table' AND name = 'execution_workload_assignment_format')`).Scan(&exists); err != nil || !exists {
		return false, err
	}
	var version int
	if err := q.QueryRowContext(ctx, `SELECT version FROM execution_workload_assignment_format WHERE id = 1`).Scan(&version); err != nil {
		return false, err
	}
	if version != sqliteAssignmentVersion {
		return false, fmt.Errorf("%w: unsupported assignment format %d", ErrAssignmentCutover, version)
	}
	return true, nil
}

type assignmentOwner struct{ namespace, id string }

type legacyInboxTask struct {
	id, subscription string
	owner            assignmentOwner
}

func sqliteAssignmentSignalTasks(ctx context.Context, q queries) ([]legacyInboxTask, error) {
	rows, err := q.QueryContext(ctx, `SELECT id, namespace, owner, subscription FROM execution_tasks WHERE subscription <> '' ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []legacyInboxTask
	for rows.Next() {
		var task legacyInboxTask
		if err := rows.Scan(&task.id, &task.owner.namespace, &task.owner.id, &task.subscription); err != nil {
			return nil, err
		}
		out = append(out, task)
	}
	return out, rows.Err()
}

func validateAssignmentCutover(ctx context.Context, seeds []WorkloadAssignmentSeed, legacy []legacyInboxTask, cutover WorkloadAssignmentCutover) (map[assignmentOwner]string, error) {
	owners := make(map[assignmentOwner]string, len(seeds))
	for _, seed := range seeds {
		owner := assignmentOwner{seed.Namespace, seed.OwnerID}
		if !identity.ValidNamespace(seed.Namespace) || !validAssignmentID(seed.OwnerID) || !validAssignmentID(seed.WorkloadID) ||
			owners[owner] != "" || cutover.Admit == nil {
			return nil, fmt.Errorf("%w: invalid, duplicate, or unverified assignment seed", ErrAssignmentCutover)
		}
		if err := cutover.Admit(ctx, seed.Namespace, seed.OwnerID, seed.WorkloadID); err != nil {
			return nil, errors.Join(ErrAssignmentCutover, err)
		}
		owners[owner] = seed.WorkloadID
	}
	for _, task := range legacy {
		expected := owners[task.owner]
		if expected == "" || cutover.LookupInboxConsumer == nil {
			return nil, fmt.Errorf("%w: no verified prior consumer for Task %q", ErrAssignmentCutover, task.id)
		}
		actual, registered, err := cutover.LookupInboxConsumer(ctx, task.owner.namespace, task.subscription)
		if err != nil {
			return nil, fmt.Errorf("%w: look up Inbox consumer for Task %q: %w", ErrAssignmentCutover, task.id, err)
		}
		if (registered && actual != expected) || (!registered && actual != "") {
			return nil, fmt.Errorf("%w: Inbox consumer disagrees with the prior assignment for Task %q", ErrAssignmentCutover, task.id)
		}
	}
	return owners, nil
}
