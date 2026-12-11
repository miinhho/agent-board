package execution

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const workloadAssignmentVersion = 1

type WorkloadAssignmentStore struct{ store *sqlStore }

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

func (s *WorkloadAssignmentStore) Close() error { return s.store.Close() }

func (s *WorkloadAssignmentStore) write(ctx context.Context, namespace string, operation func(queries) error) error {
	return s.store.write(ctx, func(q queries) error {
		if err := q.lockAssignmentNamespace(ctx, namespace); err != nil {
			return err
		}
		return operation(q)
	})
}

func (q queries) lockAssignmentNamespace(ctx context.Context, namespace string) error {
	const ensureNamespace = `INSERT INTO execution_workload_assignment_namespaces (namespace) VALUES (?)`
	switch q.driver {
	case "mysql":
		// A duplicate-key error takes a shared record lock in InnoDB.
		// Acquire the exclusive lock directly to avoid a promotion deadlock.
		_, err := q.ExecContext(ctx, ensureNamespace+` ON DUPLICATE KEY UPDATE namespace = namespace`, q.value(namespace))
		return err
	case "postgres":
		if _, err := q.insertUnique(ctx, ensureNamespace, q.value(namespace)); err != nil {
			return err
		}
		var found string
		return q.QueryRowContext(ctx, `SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = ? FOR UPDATE`, q.value(namespace)).Scan(&found)
	default: // SQLite already holds the write lock.
		return nil
	}
}

// Server identities can exceed native index keys. Hashes locate rows; every
// found key is compared to the raw value before use.
func assignmentKey(q queries, rawColumn, hashColumn, value string) (string, any) {
	if q.driver == "" {
		return rawColumn, value
	}
	return hashColumn, q.key(value)
}

func (s *WorkloadAssignmentStore) readWorkloadAssignment(ctx context.Context, namespace, ownerID string) (WorkloadAssignment, error) {
	return readWorkloadAssignment(ctx, s.store.queries, namespace, ownerID)
}

func readWorkloadAssignment(ctx context.Context, q queries, namespace, ownerID string) (WorkloadAssignment, error) {
	out := WorkloadAssignment{Namespace: namespace, OwnerID: ownerID}
	keyColumn, key := assignmentKey(q, "owner_id", "owner_hash", ownerID)
	var storedOwner string
	err := q.QueryRowContext(ctx, `SELECT owner_id, workload_id, revision FROM execution_workload_assignments
		WHERE namespace = ? AND `+keyColumn+` = ?`, q.value(namespace), key).Scan(&storedOwner, &out.WorkloadID, &out.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return out, nil
	}
	if err != nil {
		return WorkloadAssignment{}, err
	}
	if storedOwner != ownerID {
		return WorkloadAssignment{}, ErrConflict
	}
	return out, nil
}

func (s *WorkloadAssignmentStore) prepareWorkloadAssignment(ctx context.Context, actor identity.Actor, intent assignmentIntent) (receipt WorkloadAssignmentReceipt, found bool, err error) {
	err = s.write(ctx, actor.Namespace, func(q queries) error {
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
	out := WorkloadAssignmentReceipt{Assignment: WorkloadAssignment{Namespace: actor.Namespace}}
	operatorColumn, operator := assignmentKey(q, "operator_id", "operator_hash", actor.SubjectID)
	requestColumn, request := assignmentKey(q, "request_id", "request_hash", intent.requestID)
	var storedOperator string
	err := q.QueryRowContext(ctx, `SELECT operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision
		FROM execution_workload_assignment_receipts WHERE namespace = ? AND `+operatorColumn+` = ? AND `+requestColumn+` = ?`,
		q.value(actor.Namespace), operator, request).Scan(&storedOperator, &out.RequestID, &out.Action, &out.Assignment.OwnerID,
		&out.Assignment.WorkloadID, &out.ExpectedRevision, &out.Assignment.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return WorkloadAssignmentReceipt{}, false, nil
	}
	if err != nil {
		return WorkloadAssignmentReceipt{}, false, err
	}
	if storedOperator != actor.SubjectID || out.RequestID != intent.requestID || out.Action != intent.action ||
		out.Assignment.OwnerID != intent.ownerID || out.Assignment.WorkloadID != intent.workloadID || out.ExpectedRevision != intent.expected {
		return WorkloadAssignmentReceipt{}, false, ErrConflict
	}
	return out, true, nil
}

func (s *WorkloadAssignmentStore) writeWorkloadAssignment(ctx context.Context, actor identity.Actor, intent assignmentIntent, validationErr error) (WorkloadAssignmentReceipt, error) {
	var receipt WorkloadAssignmentReceipt
	err := s.write(ctx, actor.Namespace, func(q queries) error {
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
		if intent.expected == 0 {
			if err := insertWorkloadAssignment(ctx, q, actor.Namespace, intent.ownerID, intent.workloadID, committed); err != nil {
				return err
			}
		} else {
			keyColumn, key := assignmentKey(q, "owner_id", "owner_hash", intent.ownerID)
			if _, err := q.ExecContext(ctx, `UPDATE execution_workload_assignments SET workload_id = ?, revision = ?
				WHERE namespace = ? AND `+keyColumn+` = ?`, q.value(intent.workloadID), committed, q.value(actor.Namespace), key); err != nil {
				return err
			}
		}
		if _, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignment_receipts
			(namespace, operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, q.value(actor.Namespace), q.value(actor.SubjectID), q.value(intent.requestID), intent.action,
			q.value(intent.ownerID), q.value(intent.workloadID), intent.expected, committed); err != nil {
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
	if _, err := q.insertUnique(ctx, `INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id)
		VALUES (?, ?, ?)`, q.value(namespace), q.value(workloadID), q.value(ownerID)); err != nil {
		return err
	}
	keyColumn, key := assignmentKey(q, "workload_id", "workload_hash", workloadID)
	var storedWorkload, originalOwner string
	if err := q.QueryRowContext(ctx, `SELECT workload_id, owner_id FROM execution_assignment_workload_owners
		WHERE namespace = ? AND `+keyColumn+` = ?`, q.value(namespace), key).Scan(&storedWorkload, &originalOwner); err != nil {
		return err
	}
	if storedWorkload != workloadID || originalOwner != ownerID {
		return ErrAssignmentUnavailable
	}
	return nil
}

func insertWorkloadAssignment(ctx context.Context, q queries, namespace, ownerID, workloadID string, revision AssignmentRevision) error {
	_, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignments (namespace, owner_id, workload_id, revision)
		VALUES (?, ?, ?, ?)`, q.value(namespace), q.value(ownerID), q.value(workloadID), revision)
	return err
}

func (s *WorkloadAssignmentStore) TaskInboxConsumer(ctx context.Context, owner identity.Actor, taskID string) (string, error) {
	if !verifiedUser(owner) {
		return "", ErrUnauthorized
	}
	var workloadID string
	q := s.store.queries
	err := q.QueryRowContext(ctx, `SELECT c.workload_id FROM execution_task_inbox_consumers c
		JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = ? AND t.namespace = ? AND t.owner = ?`,
		q.value(taskID), q.value(owner.Namespace), q.value(owner.SubjectID)).Scan(&workloadID)
	return workloadID, asNotFound(err)
}

func assignmentFormatCurrent(ctx context.Context, q queries, catalog string) (bool, error) {
	var exists bool
	if err := q.QueryRowContext(ctx, catalog).Scan(&exists); err != nil || !exists {
		return false, err
	}
	var version int
	err := q.QueryRowContext(ctx, `SELECT version FROM execution_workload_assignment_format WHERE id = 1`).Scan(&version)
	if q.driver == "mysql" && errors.Is(err, sql.ErrNoRows) {
		// MySQL's DDL can commit independently of the backfill and completion row.
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if version != workloadAssignmentVersion {
		return false, fmt.Errorf("%w: unsupported assignment format %d", ErrAssignmentCutover, version)
	}
	return true, nil
}

type assignmentOwner struct{ namespace, id string }

type legacyInboxTask struct {
	id, subscription string
	owner            assignmentOwner
}

const assignmentTasks = `SELECT id, namespace, owner, subscription FROM execution_tasks`
const unlockedAssignmentTasks = assignmentTasks + ` WHERE subscription <> '' ORDER BY id`

func readAssignmentTasks(ctx context.Context, q queries, stmt string) ([]legacyInboxTask, error) {
	rows, err := q.QueryContext(ctx, stmt)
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
		if task.subscription != "" {
			out = append(out, task)
		}
	}
	return out, rows.Err()
}

type assignmentCutoverPlan struct {
	seeds  []WorkloadAssignmentSeed
	legacy []legacyInboxTask
	owners map[assignmentOwner]string
}

func prepareAssignmentCutover(ctx context.Context, q queries, cutover WorkloadAssignmentCutover) (assignmentCutoverPlan, error) {
	legacy, err := readAssignmentTasks(ctx, q, unlockedAssignmentTasks)
	if err != nil {
		return assignmentCutoverPlan{}, err
	}
	seeds := slices.Clone(cutover.Seeds)
	owners := make(map[assignmentOwner]string, len(seeds))
	for _, seed := range seeds {
		owner := assignmentOwner{seed.Namespace, seed.OwnerID}
		if !identity.ValidNamespace(seed.Namespace) || !validAssignmentID(seed.OwnerID) || !validAssignmentID(seed.WorkloadID) ||
			owners[owner] != "" || cutover.Admit == nil {
			return assignmentCutoverPlan{}, fmt.Errorf("%w: invalid, duplicate, or unverified assignment seed", ErrAssignmentCutover)
		}
		if err := cutover.Admit(ctx, seed.Namespace, seed.OwnerID, seed.WorkloadID); err != nil {
			return assignmentCutoverPlan{}, errors.Join(ErrAssignmentCutover, err)
		}
		owners[owner] = seed.WorkloadID
	}
	for _, task := range legacy {
		expected := owners[task.owner]
		if expected == "" || cutover.LookupInboxConsumer == nil {
			return assignmentCutoverPlan{}, fmt.Errorf("%w: no verified prior consumer for Task %q", ErrAssignmentCutover, task.id)
		}
		actual, registered, err := cutover.LookupInboxConsumer(ctx, task.owner.namespace, task.subscription)
		if err != nil {
			return assignmentCutoverPlan{}, fmt.Errorf("%w: look up Inbox consumer for Task %q: %w", ErrAssignmentCutover, task.id, err)
		}
		if (registered && actual != expected) || (!registered && actual != "") {
			return assignmentCutoverPlan{}, fmt.Errorf("%w: Inbox consumer disagrees with the prior assignment for Task %q", ErrAssignmentCutover, task.id)
		}
	}
	return assignmentCutoverPlan{seeds: seeds, legacy: legacy, owners: owners}, nil
}

func (p assignmentCutoverPlan) checkTasks(ctx context.Context, q queries, stmt string) error {
	current, err := readAssignmentTasks(ctx, q, stmt)
	if err != nil {
		return err
	}
	if !slices.Equal(current, p.legacy) {
		return fmt.Errorf("%w: legacy Inbox bindings changed during upgrade", ErrAssignmentCutover)
	}
	return nil
}

func (p assignmentCutoverPlan) commit(ctx context.Context, q queries) error {
	for _, seed := range p.seeds {
		if err := reserveAssignmentWorkload(ctx, q, seed.Namespace, seed.OwnerID, seed.WorkloadID); err != nil {
			return errors.Join(ErrAssignmentCutover, err)
		}
		if err := insertWorkloadAssignment(ctx, q, seed.Namespace, seed.OwnerID, seed.WorkloadID, 1); err != nil {
			return err
		}
	}
	for _, task := range p.legacy {
		if _, err := q.ExecContext(ctx, `INSERT INTO execution_task_inbox_consumers (task_id, workload_id) VALUES (?, ?)`,
			q.value(task.id), q.value(p.owners[task.owner])); err != nil {
			return err
		}
	}
	return recordAssignmentFormat(ctx, q)
}

func recordAssignmentFormat(ctx context.Context, q queries) error {
	_, err := q.ExecContext(ctx, `INSERT INTO execution_workload_assignment_format (id, version) VALUES (1, ?)`, workloadAssignmentVersion)
	return err
}
