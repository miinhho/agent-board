-- name: SetCheckpoint :exec
UPDATE execution_runs SET checkpoint = ? WHERE id = ?;

-- name: TaskSubscription :one
SELECT subscription FROM execution_tasks WHERE id = ?;

-- name: InsertWait :execresult
INSERT INTO execution_waits (run_id, `key`, prepared_by) VALUES (?, ?, ?);

-- name: WaitPreparation :one
SELECT prepared_by, registered_by FROM execution_waits WHERE run_id = ? AND `key` = ?;

-- name: PrepareWait :exec
UPDATE execution_waits SET prepared_by = ? WHERE run_id = ? AND `key` = ?;

-- name: WaitRegistration :one
SELECT prepared_by, registered_by, message_id, payload FROM execution_waits WHERE run_id = ? AND `key` = ?;

-- name: RegisterWait :exec
UPDATE execution_waits SET registered_by = ? WHERE run_id = ? AND `key` = ?;

-- name: ParkRun :exec
UPDATE execution_runs SET status = 'waiting', active_attempt = '', attempt_ends = 0, wait_key = ?, checkpoint = COALESCE(?, checkpoint), `signal` = NULL WHERE id = ?;

-- name: WakeRun :exec
UPDATE execution_runs SET status = 'queued', `signal` = ?, ready_at = ? WHERE id = ?;

-- name: PendingStopAttempt :one
SELECT attempt_id FROM execution_command_stops WHERE run_id = ?;

-- name: RecordCommandStop :exec
INSERT INTO execution_command_stops (run_id, attempt_id, state)
		SELECT run_id, id, CASE WHEN command_tracked THEN 'pending' ELSE 'unconfirmed' END
		FROM execution_attempts WHERE id = ? AND (command_tracked OR ?);

-- name: FinishAttempt :exec
UPDATE execution_attempts SET status = ?, finished_at = ?, exit_code = ?, error = ? WHERE id = ?;

-- name: FinishRun :exec
UPDATE execution_runs SET status = ?, finished_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?;

-- name: IncrementFailures :exec
UPDATE execution_runs SET failures = failures + 1 WHERE id = ?;

-- name: RetryRun :exec
UPDATE execution_runs SET status = 'queued', ready_at = ?, exit_code = ?, error = ?, active_attempt = '', attempt_ends = 0 WHERE id = ?;

-- name: DeferRun :exec
UPDATE execution_runs SET status = 'queued', ready_at = ?, active_attempt = '',
		attempt_ends = 0, error = ? WHERE id = ?;

-- name: InsertStopLease :execresult
INSERT INTO execution_command_stop_dispatch (run_id, lease_id, lease_until, retry_at)
			VALUES (?, ?, ?, 0);

-- name: StopTarget :one
SELECT t.namespace, t.owner, t.spec, r.trace_context
			FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ?;

-- name: LockPendingStop :one
SELECT run_id FROM execution_command_stops WHERE run_id = ? AND attempt_id = ? AND state = 'pending' FOR UPDATE;

-- name: ConfirmStop :exec
UPDATE execution_command_stops SET state = 'confirmed' WHERE run_id = ?;

-- name: InboxAssignmentPin :one
SELECT c.workload_id FROM execution_task_inbox_consumers c
JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = ? AND t.namespace = ? AND t.owner = ? AND t.subscription = ?;

-- name: RunWorkload :one
SELECT workload_id FROM execution_run_workloads WHERE run_id = ?;

-- name: HasMissingRunWorkloads :one
SELECT EXISTS (SELECT 1 FROM execution_runs r
		LEFT JOIN execution_run_workloads w ON w.run_id = r.id
		WHERE w.workload_id IS NULL OR w.workload_id = ?);

-- name: InstalledServerPhase :one
SELECT COUNT(*) <> 0, COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND phase = 'ready' THEN 1 END) = 1 FROM execution_installed_format;

-- name: VerifyInstalledServerData :one
SELECT
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 THEN 1 END) = 1 FROM execution_capacity),
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND version = ? THEN 1 END) = 1 FROM execution_workload_assignment_format);

-- name: PublishCapacity :exec
INSERT INTO execution_capacity (id) VALUES (1);

-- name: PublishServerFormat :exec
INSERT INTO execution_installed_format (id, phase) VALUES (1, 'ready');

-- name: EnsureCapacity :execresult
INSERT INTO execution_capacity (id) VALUES (1);

-- name: ActiveAttempts :many
SELECT a.id FROM execution_attempts a JOIN execution_runs r ON r.id = a.run_id
WHERE a.id IN (?) AND r.status = 'running' AND r.active_attempt = a.id;

-- name: LockCapacity :one
SELECT id FROM execution_capacity WHERE id=1 FOR UPDATE;

-- name: InsertAttempt :exec
INSERT INTO execution_attempts (id, run_id, number, status, started_at, deadline, command_tracked) VALUES (?, ?, ?, ?, ?, ?, ?);

-- name: StartAttempt :exec
UPDATE execution_runs SET status = 'running', active_attempt = ?, attempt_ends = ?, attempt_count = ?, exit_code = NULL, error = '' WHERE id = ?;

-- name: LockTaskOccurrences :many
SELECT id, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= ? AND next_at > ? ORDER BY next_at, id LIMIT 32 FOR UPDATE SKIP LOCKED;

-- name: TaskOccurrenceCandidates :many
SELECT id, namespace, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= ? AND next_at > ? ORDER BY next_at, id LIMIT 32 FOR UPDATE SKIP LOCKED;

-- name: SetTaskNextOccurrence :exec
UPDATE execution_tasks SET next_at = ? WHERE id = ?;

-- name: SignalReceipt :one
SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = ? AND message_id = ?;

-- name: InsertSignalReceipt :exec
INSERT INTO execution_receipts (task_id, message_id, run_id, wait_key, payload_hash) VALUES (?, ?, ?, ?, ?);

-- name: WaitSignal :one
SELECT prepared_by, registered_by, message_id FROM execution_waits WHERE run_id = ? AND `key` = ?;

-- name: BufferWake :exec
UPDATE execution_waits SET message_id = ?, payload = ? WHERE run_id = ? AND `key` = ?;

-- name: InboxBindings :many
SELECT id, namespace, owner, subscription FROM execution_tasks
		WHERE subscription <> '' ORDER BY namespace, owner, subscription;

-- name: ReplayTask :one
SELECT id, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = ? AND owner = ? AND request_key = ?;

-- name: InsertTask :execresult
INSERT INTO execution_tasks (id, namespace, owner, request_key, spec, created_at, subscription, next_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?);

-- name: InsertTaskInboxConsumer :exec
INSERT INTO execution_task_inbox_consumers (task_id, workload_id) VALUES (?, ?);

-- name: SetTaskInitialRun :exec
UPDATE execution_tasks SET initial_run_id = ? WHERE id = ?;

-- name: LockRun :one
SELECT r.id FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
			WHERE r.id = ? AND t.namespace = ? AND t.owner = ? FOR UPDATE OF r;

-- name: RunCursor :one
SELECT rowid FROM execution_runs WHERE task_id = ? AND id = ?;

-- name: ListRunIDs :many
SELECT id FROM execution_runs WHERE task_id = ? AND rowid > ? ORDER BY rowid LIMIT ?;

-- name: InsertRun :exec
INSERT INTO execution_runs (id, task_id, `trigger`, trigger_key, status, created_at, ready_at, deadline, input, finished_at, error, trace_context) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);

-- name: InsertRunWorkload :exec
INSERT INTO execution_run_workloads (run_id, workload_id) VALUES (?, ?);

-- name: WriteAssignmentReceipt :exec
INSERT INTO execution_workload_assignment_receipts
			(namespace, operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?);

-- name: InsertAssignmentWorkloadOwner :execresult
INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id)
		VALUES (?, ?, ?);

-- name: InsertAssignment :exec
INSERT INTO execution_workload_assignments (namespace, owner_id, workload_id, revision)
		VALUES (?, ?, ?, ?);

-- name: TaskInboxConsumer :one
SELECT c.workload_id FROM execution_task_inbox_consumers c
		JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = ? AND t.namespace = ? AND t.owner = ?;

-- name: RecordAssignmentFormat :exec
INSERT INTO execution_workload_assignment_format (id, version) VALUES (1, ?);

-- name: ServerClock :one
SELECT CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP()) + MICROSECOND(CURRENT_TIMESTAMP(6)) AS SIGNED) AS sampled_at;

-- name: OwnerTask :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = ? AND namespace = ? AND owner = ?;

-- name: OwnerTaskForUpdate :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = ? AND namespace = ? AND owner = ? FOR UPDATE;

-- name: TaskCreatedAt :one
SELECT created_at FROM execution_tasks WHERE id = ? AND namespace = ? AND owner = ?;

-- name: CheckTaskOwner :one
SELECT 1 FROM execution_tasks WHERE id = ? AND namespace = ? AND owner = ?;

-- name: LockTaskOwner :one
SELECT 1 FROM execution_tasks WHERE id = ? AND namespace = ? AND owner = ? FOR UPDATE;

-- name: OwnerRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.`signal`, r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.id = ? AND t.namespace = ? AND t.owner = ?;

-- name: TaskRuns :many
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.`signal`, r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.task_id = ? ORDER BY r.created_at, r.id;

-- name: ReplayManualRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.`signal`, r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.task_id = ? AND r.`trigger` = 'manual' AND r.trigger_key = ?;

-- name: RunInput :one
SELECT r.`input` FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.namespace = ? AND t.owner = ?;

-- name: RunCheckpoint :one
SELECT r.`checkpoint` FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.namespace = ? AND t.owner = ?;

-- name: RunSignal :one
SELECT r.`signal` FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = ? AND t.namespace = ? AND t.owner = ?;

-- name: ListAttempts :many
SELECT r.status, r.ready_at, r.deadline, CAST(TIMESTAMPDIFF(MICROSECOND, '1970-01-01 00:00:00', UTC_TIMESTAMP()) + MICROSECOND(CURRENT_TIMESTAMP(6)) AS SIGNED) AS sampled_at,
 a.id, a.number, a.status AS attempt_status, a.started_at, a.deadline AS attempt_deadline, a.finished_at, a.exit_code, a.error
 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
 LEFT JOIN execution_attempts a ON a.run_id = r.id
 WHERE r.id = ? AND t.namespace = ? AND t.owner = ? ORDER BY a.number;

-- name: ListAttemptsAt :many
SELECT r.status, r.ready_at, r.deadline, CAST(? AS SIGNED) AS sampled_at,
 a.id, a.number, a.status AS attempt_status, a.started_at, a.deadline AS attempt_deadline, a.finished_at, a.exit_code, a.error
 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
 LEFT JOIN execution_attempts a ON a.run_id = r.id
 WHERE r.id = ? AND t.namespace = ? AND t.owner = ? ORDER BY a.number;

-- name: VisibleWake :one
SELECT
 (SELECT next_at FROM execution_tasks WHERE next_at <> 0 AND next_at > sqlc.arg(schedule_after) ORDER BY next_at LIMIT 1) AS schedule_at,
 (SELECT r.ready_at FROM execution_runs r WHERE CAST(sqlc.arg(include_claim) AS SIGNED) = 1 AND r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > sqlc.arg(sampled)
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < sqlc.arg(capacity) AND r.ready_at > sqlc.arg(claim_after) ORDER BY r.ready_at LIMIT 1) AS claim_at,
 (SELECT expiry.deadline FROM execution_runs expiry WHERE expiry.status IN ('queued', 'running', 'waiting') AND expiry.deadline > sqlc.arg(deadline_after) ORDER BY expiry.deadline LIMIT 1) AS deadline_at,
 (SELECT leased.attempt_ends FROM execution_runs leased WHERE leased.status = 'running' AND leased.attempt_ends > sqlc.arg(lease_after) ORDER BY leased.attempt_ends LIMIT 1) AS lease_at;

-- name: AvailableWake :one
SELECT
 (SELECT next_at FROM execution_tasks WHERE CAST(sqlc.arg(probe_schedule) AS SIGNED) = 1 AND next_at <> 0 AND next_at <= sqlc.arg(schedule_through) AND next_at > sqlc.arg(schedule_after) ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED) AS schedule_at,
 (SELECT r.ready_at FROM execution_runs r WHERE CAST(sqlc.arg(probe_claim) AS SIGNED) = 1 AND r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > sqlc.arg(sampled)
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < sqlc.arg(capacity) AND r.ready_at <= sqlc.arg(claim_through) AND r.ready_at > sqlc.arg(claim_after) ORDER BY r.ready_at LIMIT 1 FOR UPDATE SKIP LOCKED) AS claim_at,
 (SELECT expiry.deadline FROM execution_runs expiry WHERE CAST(sqlc.arg(probe_deadline) AS SIGNED) = 1 AND expiry.status IN ('queued', 'running', 'waiting') AND expiry.deadline <= sqlc.arg(deadline_through) AND expiry.deadline > sqlc.arg(deadline_after) ORDER BY expiry.deadline LIMIT 1 FOR UPDATE SKIP LOCKED) AS deadline_at,
 (SELECT leased.attempt_ends FROM execution_runs leased WHERE CAST(sqlc.arg(probe_lease) AS SIGNED) = 1 AND leased.status = 'running' AND leased.attempt_ends <= sqlc.arg(lease_through) AND leased.attempt_ends > sqlc.arg(lease_after) ORDER BY leased.attempt_ends LIMIT 1 FOR UPDATE SKIP LOCKED) AS lease_at;

-- name: ClaimRunnableRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.`signal`, r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > ?
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < ? AND r.ready_at <= ? AND r.ready_at > ? ORDER BY r.ready_at, r.id LIMIT 1 FOR UPDATE OF r SKIP LOCKED;

-- name: ClaimOverdueRuns :many
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r.`signal`, r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE (r.status IN ('queued', 'running', 'waiting') AND r.deadline <= ? AND r.deadline > ?)
		OR (r.status = 'running' AND r.attempt_ends <= ? AND r.attempt_ends > ?)
		ORDER BY r.deadline, r.id LIMIT 32 FOR UPDATE OF r SKIP LOCKED;

-- name: TaskByID :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = ?;

-- name: LockTaskOccurrence :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = ? AND namespace = ? AND next_at = ? FOR UPDATE SKIP LOCKED;

-- name: NextCommandStop :one
SELECT MIN(CASE WHEN COALESCE(d.lease_until, 0) > COALESCE(d.retry_at, 0)
	THEN d.lease_until ELSE COALESCE(d.retry_at, 0) END)
	FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending';

-- name: HasStopDue :one
SELECT 1 FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= ? AND COALESCE(d.retry_at, 0) <= ? LIMIT 1;

-- name: ClaimDueStop :one
SELECT cs.run_id, cs.attempt_id FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= ? AND COALESCE(d.retry_at, 0) <= ? ORDER BY COALESCE(d.retry_at, 0), cs.run_id LIMIT 1 FOR UPDATE OF cs SKIP LOCKED;

-- name: ClaimExactStop :one
SELECT cs.run_id, cs.attempt_id FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= ? AND cs.run_id = ? AND cs.attempt_id = ? LIMIT 1 FOR UPDATE OF cs SKIP LOCKED;

-- name: LeaseExactStop :execresult
UPDATE execution_command_stop_dispatch SET lease_id = ?, lease_until = ? WHERE run_id = ? AND lease_until <= ?;

-- name: LeaseDueStop :execresult
UPDATE execution_command_stop_dispatch SET lease_id = ?, lease_until = ? WHERE run_id = ? AND lease_until <= ? AND retry_at <= ?;

-- name: DeleteStopLease :execresult
DELETE FROM execution_command_stop_dispatch WHERE run_id = ? AND lease_id = ? AND lease_until > ?;

-- name: RetryStopLease :execresult
UPDATE execution_command_stop_dispatch SET lease_id = '', lease_until = 0, retry_at = ? WHERE run_id = ? AND lease_id = ? AND lease_until > ?;

-- name: UpsertAssignmentNamespace :exec
INSERT INTO execution_workload_assignment_namespaces (namespace) VALUES (?) ON DUPLICATE KEY UPDATE namespace = namespace;

-- name: ReadAssignment :one
SELECT owner_id, workload_id, revision FROM execution_workload_assignments WHERE namespace = ? AND owner_hash = ?;

-- name: ReplayAssignment :one
SELECT operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision FROM execution_workload_assignment_receipts WHERE namespace = ? AND operator_hash = ? AND request_hash = ?;

-- name: UpdateAssignment :exec
UPDATE execution_workload_assignments SET workload_id = ?, revision = ? WHERE namespace = ? AND owner_hash = ?;

-- name: ReadAssignmentWorkloadOwner :one
SELECT workload_id, owner_id FROM execution_assignment_workload_owners WHERE namespace = ? AND workload_hash = ?;

-- name: ListTasks :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = ? AND owner = ? AND namespace_hash = ? AND owner_hash = ? ORDER BY created_at DESC, id DESC LIMIT ?;

-- name: SeekTasks :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = ? AND owner = ? AND namespace_hash = ? AND owner_hash = ? AND (created_at < ? OR (created_at = ? AND id < ?)) ORDER BY created_at DESC, id DESC LIMIT ?;

-- name: RunSummary :one
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ? FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = ? AND t.owner = ? AND r.id = ?;

-- name: RunSummaryCursor :one
SELECT r.created_at FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE t.namespace = ? AND t.owner = ? AND r.id = ?;

-- name: TaskRunSummaryCursor :one
SELECT r.created_at FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE t.namespace = ? AND t.owner = ? AND r.task_id = ? AND r.id = ?;

-- name: ListRunSummaries :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ? FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = ? AND t.owner = ? ORDER BY r.created_at DESC, r.id DESC LIMIT ?;

-- name: ListRunSummariesForTask :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ? FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = ? AND t.owner = ? AND r.task_id = ? ORDER BY r.created_at DESC, r.id DESC LIMIT ?;

-- name: ListRunSummariesAfter :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ? FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = ? AND t.owner = ? AND (r.created_at < ? OR (r.created_at = ? AND r.id < ?)) ORDER BY r.created_at DESC, r.id DESC LIMIT ?;

-- name: ListRunSummariesForTaskAfter :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= ? THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > ? FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = ? AND t.owner = ? AND r.task_id = ? AND (r.created_at < ? OR (r.created_at = ? AND r.id < ?)) ORDER BY r.created_at DESC, r.id DESC LIMIT ?;

-- name: TaskSummaryParents :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = ? AND owner = ? AND id IN (?);
