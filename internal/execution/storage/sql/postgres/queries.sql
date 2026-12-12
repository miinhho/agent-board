-- name: SetCheckpoint :exec
UPDATE execution_runs SET checkpoint = $1 WHERE id = $2;

-- name: TaskSubscription :one
SELECT subscription FROM execution_tasks WHERE id = $1;

-- name: InsertWait :execresult
INSERT INTO execution_waits (run_id, "key", prepared_by) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING;

-- name: WaitPreparation :one
SELECT prepared_by, registered_by FROM execution_waits WHERE run_id = $1 AND "key" = $2;

-- name: PrepareWait :exec
UPDATE execution_waits SET prepared_by = $1 WHERE run_id = $2 AND "key" = $3;

-- name: WaitRegistration :one
SELECT prepared_by, registered_by, message_id, payload FROM execution_waits WHERE run_id = $1 AND "key" = $2;

-- name: RegisterWait :exec
UPDATE execution_waits SET registered_by = $1 WHERE run_id = $2 AND "key" = $3;

-- name: ParkRun :exec
UPDATE execution_runs SET status = 'waiting', active_attempt = '', attempt_ends = 0, wait_key = $1, checkpoint = COALESCE($2, checkpoint), "signal" = NULL WHERE id = $3;

-- name: WakeRun :exec
UPDATE execution_runs SET status = 'queued', "signal" = $1, ready_at = $2 WHERE id = $3;

-- name: PendingStopAttempt :one
SELECT attempt_id FROM execution_command_stops WHERE run_id = $1;

-- name: RecordCommandStop :exec
INSERT INTO execution_command_stops (run_id, attempt_id, state)
		SELECT run_id, id, CASE WHEN command_tracked THEN 'pending' ELSE 'unconfirmed' END
		FROM execution_attempts WHERE id = $1 AND (command_tracked OR $2);

-- name: FinishAttempt :exec
UPDATE execution_attempts SET status = $1, finished_at = $2, exit_code = $3, error = $4 WHERE id = $5;

-- name: FinishRun :exec
UPDATE execution_runs SET status = $1, finished_at = $2, exit_code = $3, error = $4, active_attempt = '', attempt_ends = 0 WHERE id = $5;

-- name: IncrementFailures :exec
UPDATE execution_runs SET failures = failures + 1 WHERE id = $1;

-- name: RetryRun :exec
UPDATE execution_runs SET status = 'queued', ready_at = $1, exit_code = $2, error = $3, active_attempt = '', attempt_ends = 0 WHERE id = $4;

-- name: DeferRun :exec
UPDATE execution_runs SET status = 'queued', ready_at = $1, active_attempt = '',
		attempt_ends = 0, error = $2 WHERE id = $3;

-- name: InsertStopLease :execresult
INSERT INTO execution_command_stop_dispatch (run_id, lease_id, lease_until, retry_at)
			VALUES ($1, $2, $3, 0) ON CONFLICT DO NOTHING;

-- name: StopTarget :one
SELECT t.namespace, t.owner, t.spec, r.trace_context
			FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = $1;

-- name: LockPendingStop :one
SELECT run_id FROM execution_command_stops WHERE run_id = $1 AND attempt_id = $2 AND state = 'pending' FOR UPDATE;

-- name: ConfirmStop :exec
UPDATE execution_command_stops SET state = 'confirmed' WHERE run_id = $1;

-- name: InboxAssignmentPin :one
SELECT c.workload_id FROM execution_task_inbox_consumers c
JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = $1 AND t.namespace = $2 AND t.owner = $3 AND t.subscription = $4;

-- name: RunWorkload :one
SELECT workload_id FROM execution_run_workloads WHERE run_id = $1;

-- name: HasMissingRunWorkloads :one
SELECT EXISTS (SELECT 1 FROM execution_runs r
		LEFT JOIN execution_run_workloads w ON w.run_id = r.id
		WHERE w.workload_id IS NULL OR w.workload_id = $1);

-- name: InstalledServerPhase :one
SELECT COUNT(*) <> 0, COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND phase = 'ready' THEN 1 END) = 1 FROM execution_installed_format;

-- name: VerifyInstalledServerData :one
SELECT
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 THEN 1 END) = 1 FROM execution_capacity),
		(SELECT COUNT(*) = 1 AND COUNT(CASE WHEN id = 1 AND version = $1 THEN 1 END) = 1 FROM execution_workload_assignment_format);

-- name: PublishCapacity :exec
INSERT INTO execution_capacity (id) VALUES (1);

-- name: PublishServerFormat :exec
INSERT INTO execution_installed_format (id, phase) VALUES (1, 'ready');

-- name: EnsureCapacity :execresult
INSERT INTO execution_capacity (id) VALUES (1) ON CONFLICT DO NOTHING;

-- name: ActiveAttempts :many
SELECT a.id FROM execution_attempts a JOIN execution_runs r ON r.id = a.run_id
WHERE a.id IN ($1) AND r.status = 'running' AND r.active_attempt = a.id;

-- name: LockCapacity :one
SELECT id FROM execution_capacity WHERE id=1 FOR UPDATE;

-- name: InsertAttempt :exec
INSERT INTO execution_attempts (id, run_id, number, status, started_at, deadline, command_tracked) VALUES ($1, $2, $3, $4, $5, $6, $7);

-- name: StartAttempt :exec
UPDATE execution_runs SET status = 'running', active_attempt = $1, attempt_ends = $2, attempt_count = $3, exit_code = NULL, error = '' WHERE id = $4;

-- name: LockTaskOccurrences :many
SELECT id, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= $1 AND next_at > $2 ORDER BY next_at, id LIMIT 32 FOR UPDATE SKIP LOCKED;

-- name: TaskOccurrenceCandidates :many
SELECT id, namespace, next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= $1 AND next_at > $2 ORDER BY next_at, id LIMIT 32 FOR UPDATE SKIP LOCKED;

-- name: SetTaskNextOccurrence :exec
UPDATE execution_tasks SET next_at = $1 WHERE id = $2;

-- name: SignalReceipt :one
SELECT run_id, wait_key, payload_hash FROM execution_receipts WHERE task_id = $1 AND message_id = $2;

-- name: InsertSignalReceipt :exec
INSERT INTO execution_receipts (task_id, message_id, run_id, wait_key, payload_hash) VALUES ($1, $2, $3, $4, $5);

-- name: WaitSignal :one
SELECT prepared_by, registered_by, message_id FROM execution_waits WHERE run_id = $1 AND "key" = $2;

-- name: BufferWake :exec
UPDATE execution_waits SET message_id = $1, payload = $2 WHERE run_id = $3 AND "key" = $4;

-- name: InboxBindings :many
SELECT id, namespace, owner, subscription FROM execution_tasks
		WHERE subscription <> '' ORDER BY namespace, owner, subscription;

-- name: ReplayTask :one
SELECT id, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = $1 AND owner = $2 AND request_key = $3;

-- name: InsertTask :execresult
INSERT INTO execution_tasks (id, namespace, owner, request_key, spec, created_at, subscription, next_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING;

-- name: InsertTaskInboxConsumer :exec
INSERT INTO execution_task_inbox_consumers (task_id, workload_id) VALUES ($1, $2);

-- name: SetTaskInitialRun :exec
UPDATE execution_tasks SET initial_run_id = $1 WHERE id = $2;

-- name: LockRun :one
SELECT r.id FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
			WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3 FOR UPDATE OF r;

-- name: RunCursor :one
SELECT rowid FROM execution_runs WHERE task_id = $1 AND id = $2;

-- name: ListRunIDs :many
SELECT id FROM execution_runs WHERE task_id = $1 AND rowid > $2 ORDER BY rowid LIMIT $3;

-- name: InsertRun :exec
INSERT INTO execution_runs (id, task_id, "trigger", trigger_key, status, created_at, ready_at, deadline, input, finished_at, error, trace_context) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12);

-- name: InsertRunWorkload :exec
INSERT INTO execution_run_workloads (run_id, workload_id) VALUES ($1, $2);

-- name: LockAssignmentNamespace :one
SELECT namespace FROM execution_workload_assignment_namespaces WHERE namespace = $1 FOR UPDATE;

-- name: WriteAssignmentReceipt :exec
INSERT INTO execution_workload_assignment_receipts
			(namespace, operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8);

-- name: InsertAssignmentWorkloadOwner :execresult
INSERT INTO execution_assignment_workload_owners (namespace, workload_id, owner_id)
		VALUES ($1, $2, $3) ON CONFLICT DO NOTHING;

-- name: InsertAssignment :exec
INSERT INTO execution_workload_assignments (namespace, owner_id, workload_id, revision)
		VALUES ($1, $2, $3, $4);

-- name: TaskInboxConsumer :one
SELECT c.workload_id FROM execution_task_inbox_consumers c
		JOIN execution_tasks t ON t.id = c.task_id WHERE t.id = $1 AND t.namespace = $2 AND t.owner = $3;

-- name: RecordAssignmentFormat :exec
INSERT INTO execution_workload_assignment_format (id, version) VALUES (1, $1);

-- name: ServerClock :one
SELECT (EXTRACT(EPOCH FROM clock_timestamp()) * 1000000)::bigint AS sampled_at;

-- name: OwnerTask :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = $1 AND namespace = $2 AND owner = $3;

-- name: OwnerTaskForUpdate :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = $1 AND namespace = $2 AND owner = $3 FOR UPDATE;

-- name: TaskCreatedAt :one
SELECT created_at FROM execution_tasks WHERE id = $1 AND namespace = $2 AND owner = $3;

-- name: CheckTaskOwner :one
SELECT 1 FROM execution_tasks WHERE id = $1 AND namespace = $2 AND owner = $3;

-- name: LockTaskOwner :one
SELECT 1 FROM execution_tasks WHERE id = $1 AND namespace = $2 AND owner = $3 FOR UPDATE;

-- name: OwnerRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3;

-- name: TaskRuns :many
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.task_id = $1 ORDER BY r.created_at, r.id;

-- name: ReplayManualRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.task_id = $1 AND r."trigger" = 'manual' AND r.trigger_key = $2;

-- name: RunInput :one
SELECT r."input" FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3;

-- name: RunCheckpoint :one
SELECT r."checkpoint" FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3;

-- name: RunSignal :one
SELECT r."signal" FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3;

-- name: ListAttempts :many
SELECT r.status, r.ready_at, r.deadline, (EXTRACT(EPOCH FROM statement_timestamp()) * 1000000)::bigint AS sampled_at,
 a.id, a.number, a.status AS attempt_status, a.started_at, a.deadline AS attempt_deadline, a.finished_at, a.exit_code, a.error
 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
 LEFT JOIN execution_attempts a ON a.run_id = r.id
 WHERE r.id = $1 AND t.namespace = $2 AND t.owner = $3 ORDER BY a.number;

-- name: ListAttemptsAt :many
SELECT r.status, r.ready_at, r.deadline, CAST($1 AS BIGINT) AS sampled_at,
 a.id, a.number, a.status AS attempt_status, a.started_at, a.deadline AS attempt_deadline, a.finished_at, a.exit_code, a.error
 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id
 LEFT JOIN execution_attempts a ON a.run_id = r.id
 WHERE r.id = $2 AND t.namespace = $3 AND t.owner = $4 ORDER BY a.number;

-- name: VisibleWake :one
SELECT
 (SELECT next_at FROM execution_tasks WHERE next_at <> 0 AND next_at > $1 ORDER BY next_at LIMIT 1) AS schedule_at,
 CASE WHEN $2::boolean THEN (SELECT r.ready_at FROM execution_runs r WHERE r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > $3
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < $4 AND r.ready_at > $5 ORDER BY r.ready_at LIMIT 1) END AS claim_at,
 (SELECT expiry.deadline FROM execution_runs expiry WHERE expiry.status IN ('queued', 'running', 'waiting') AND expiry.deadline > $6 ORDER BY expiry.deadline LIMIT 1) AS deadline_at,
 (SELECT leased.attempt_ends FROM execution_runs leased WHERE leased.status = 'running' AND leased.attempt_ends > $7 ORDER BY leased.attempt_ends LIMIT 1) AS lease_at;

-- name: AvailableWake :one
SELECT
 CASE WHEN $1::boolean THEN (SELECT next_at FROM execution_tasks WHERE next_at <> 0 AND next_at <= $2 AND next_at > $3 ORDER BY next_at LIMIT 1 FOR UPDATE SKIP LOCKED) END AS schedule_at,
 CASE WHEN $4::boolean THEN (SELECT r.ready_at FROM execution_runs r WHERE r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > $5
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < $6 AND r.ready_at <= $7 AND r.ready_at > $8 ORDER BY r.ready_at LIMIT 1 FOR UPDATE SKIP LOCKED) END AS claim_at,
 CASE WHEN $9::boolean THEN (SELECT expiry.deadline FROM execution_runs expiry WHERE expiry.status IN ('queued', 'running', 'waiting') AND expiry.deadline <= $10 AND expiry.deadline > $11 ORDER BY expiry.deadline LIMIT 1 FOR UPDATE SKIP LOCKED) END AS deadline_at,
 CASE WHEN $12::boolean THEN (SELECT leased.attempt_ends FROM execution_runs leased WHERE leased.status = 'running' AND leased.attempt_ends <= $13 AND leased.attempt_ends > $14 ORDER BY leased.attempt_ends LIMIT 1 FOR UPDATE SKIP LOCKED) END AS lease_at;

-- name: ClaimRunnableRun :one
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE r.status = 'queued' AND r.deadline > r.ready_at AND r.deadline > $1
	AND (SELECT count(*) FROM execution_runs active WHERE active.status = 'running') < $2 AND r.ready_at <= $3 AND r.ready_at > $4 ORDER BY r.ready_at, r.id LIMIT 1 FOR UPDATE OF r SKIP LOCKED;

-- name: ClaimOverdueRuns :many
SELECT r.id, r.task_id, t.namespace, t.owner, r.status, r.created_at, r.ready_at, r.deadline, r.finished_at,
  r.active_attempt, r.attempt_count, r.failures, r.wait_key, r.input, r.checkpoint, r."signal", r.exit_code, r.error, r.attempt_ends, r.trace_context, COALESCE(cs.state, '')
  FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE (r.status IN ('queued', 'running', 'waiting') AND r.deadline <= $1 AND r.deadline > $2)
		OR (r.status = 'running' AND r.attempt_ends <= $3 AND r.attempt_ends > $4)
		ORDER BY r.deadline, r.id LIMIT 32 FOR UPDATE OF r SKIP LOCKED;

-- name: TaskByID :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = $1;

-- name: LockTaskOccurrence :one
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE id = $1 AND namespace = $2 AND next_at = $3 FOR UPDATE SKIP LOCKED;

-- name: NextCommandStop :one
SELECT MIN(CASE WHEN COALESCE(d.lease_until, 0) > COALESCE(d.retry_at, 0)
	THEN d.lease_until ELSE COALESCE(d.retry_at, 0) END)
	FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending';

-- name: HasStopDue :one
SELECT 1 FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= $1 AND COALESCE(d.retry_at, 0) <= $2 LIMIT 1;

-- name: ClaimDueStop :one
SELECT cs.run_id, cs.attempt_id FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= $1 AND COALESCE(d.retry_at, 0) <= $2 ORDER BY COALESCE(d.retry_at, 0), cs.run_id LIMIT 1 FOR UPDATE OF cs SKIP LOCKED;

-- name: ClaimExactStop :one
SELECT cs.run_id, cs.attempt_id FROM execution_command_stops cs
	LEFT JOIN execution_command_stop_dispatch d ON d.run_id = cs.run_id
	WHERE cs.state = 'pending' AND COALESCE(d.lease_until, 0) <= $1 AND cs.run_id = $2 AND cs.attempt_id = $3 LIMIT 1 FOR UPDATE OF cs SKIP LOCKED;

-- name: LeaseExactStop :execresult
UPDATE execution_command_stop_dispatch SET lease_id = $1, lease_until = $2 WHERE run_id = $3 AND lease_until <= $4;

-- name: LeaseDueStop :execresult
UPDATE execution_command_stop_dispatch SET lease_id = $1, lease_until = $2 WHERE run_id = $3 AND lease_until <= $4 AND retry_at <= $5;

-- name: DeleteStopLease :execresult
DELETE FROM execution_command_stop_dispatch WHERE run_id = $1 AND lease_id = $2 AND lease_until > $3;

-- name: RetryStopLease :execresult
UPDATE execution_command_stop_dispatch SET lease_id = '', lease_until = 0, retry_at = $1 WHERE run_id = $2 AND lease_id = $3 AND lease_until > $4;

-- name: EnsureAssignmentNamespace :execresult
INSERT INTO execution_workload_assignment_namespaces (namespace) VALUES ($1) ON CONFLICT DO NOTHING;

-- name: ReadAssignment :one
SELECT owner_id, workload_id, revision FROM execution_workload_assignments WHERE namespace = $1 AND owner_hash = $2;

-- name: ReplayAssignment :one
SELECT operator_id, request_id, action, owner_id, workload_id, expected_revision, committed_revision FROM execution_workload_assignment_receipts WHERE namespace = $1 AND operator_hash = $2 AND request_hash = $3;

-- name: UpdateAssignment :exec
UPDATE execution_workload_assignments SET workload_id = $1, revision = $2 WHERE namespace = $3 AND owner_hash = $4;

-- name: ReadAssignmentWorkloadOwner :one
SELECT workload_id, owner_id FROM execution_assignment_workload_owners WHERE namespace = $1 AND workload_hash = $2;

-- name: ListTasks :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = $1 AND owner = $2 AND namespace_hash = $3 AND owner_hash = $4 ORDER BY created_at DESC, id DESC LIMIT $5;

-- name: SeekTasks :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = $1 AND owner = $2 AND namespace_hash = $3 AND owner_hash = $4 AND (created_at, id) < ($5, $6) ORDER BY created_at DESC, id DESC LIMIT $7;

-- name: RunSummary :one
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= $1 THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > $2 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = $3 AND t.owner = $4 AND r.id = $5;

-- name: RunSummaryCursor :one
SELECT r.created_at FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE t.namespace = $1 AND t.owner = $2 AND r.id = $3;

-- name: TaskRunSummaryCursor :one
SELECT r.created_at FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id WHERE t.namespace = $1 AND t.owner = $2 AND r.task_id = $3 AND r.id = $4;

-- name: ListRunSummaries :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= $1 THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > $2 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = $3 AND t.owner = $4 ORDER BY r.created_at DESC, r.id DESC LIMIT $5;

-- name: ListRunSummariesForTask :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= $1 THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > $2 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = $3 AND t.owner = $4 AND r.task_id = $5 ORDER BY r.created_at DESC, r.id DESC LIMIT $6;

-- name: ListRunSummariesAfter :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= $1 THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > $2 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = $3 AND t.owner = $4 AND (r.created_at < $5 OR (r.created_at = $6 AND r.id < $7)) ORDER BY r.created_at DESC, r.id DESC LIMIT $8;

-- name: ListRunSummariesForTaskAfter :many
SELECT r.id, r.task_id, r.status, r.created_at, r.deadline, r.finished_at, r.exit_code,
	COALESCE(cs.state, ''), COALESCE(length(r.checkpoint), 0) > 0,
	CASE WHEN octet_length(r.wait_key) <= $1 THEN r.wait_key ELSE NULL END, octet_length(r.wait_key) > $2 FROM execution_runs r JOIN execution_tasks t ON t.id = r.task_id LEFT JOIN execution_command_stops cs ON cs.run_id = r.id WHERE t.namespace = $3 AND t.owner = $4 AND r.task_id = $5 AND (r.created_at < $6 OR (r.created_at = $7 AND r.id < $8)) ORDER BY r.created_at DESC, r.id DESC LIMIT $9;

-- name: TaskSummaryParents :many
SELECT id, namespace, owner, spec, created_at, initial_run_id FROM execution_tasks WHERE namespace = $1 AND owner = $2 AND id IN ($3);
