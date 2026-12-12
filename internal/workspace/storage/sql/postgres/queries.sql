-- name: FindOperation :one
SELECT id, namespace, owner_id, operation_id, requested_image, requested_ttl, image, provider_id, expires_at, deleted FROM workspaces
WHERE operation_key = sqlc.arg(operation_key) AND namespace = sqlc.arg(namespace) AND owner_id = sqlc.arg(owner_id) AND operation_id = sqlc.arg(operation_id);

-- name: FindWorkspace :one
SELECT id, namespace, owner_id, operation_id, requested_image, requested_ttl, image, provider_id, expires_at, deleted FROM workspaces WHERE id = sqlc.arg(id) AND namespace = sqlc.arg(namespace) AND owner_id = sqlc.arg(owner_id);

-- name: ListWorkspaces :many
SELECT id, image, expires_at FROM workspaces
WHERE namespace = sqlc.arg(namespace) AND owner_id = sqlc.arg(owner_id) AND id > sqlc.arg(after_id) AND NOT deleted AND provider_id <> ''
ORDER BY id LIMIT sqlc.arg(page_size);

-- name: InsertWorkspace :exec
INSERT INTO workspaces (id, operation_key, namespace, owner_id, operation_id, requested_image, requested_ttl, image, provider_id)
VALUES (sqlc.arg(id), sqlc.arg(operation_key), sqlc.arg(namespace), sqlc.arg(owner_id), sqlc.arg(operation_id), sqlc.arg(requested_image), sqlc.arg(requested_ttl), sqlc.arg(image), '');

-- name: ReserveWorkspace :execrows
INSERT INTO workspaces (id, operation_key, namespace, owner_id, operation_id, requested_image, requested_ttl, image, provider_id)
VALUES (sqlc.arg(id), sqlc.arg(operation_key), sqlc.arg(namespace), sqlc.arg(owner_id), sqlc.arg(operation_id), sqlc.arg(requested_image), sqlc.arg(requested_ttl), sqlc.arg(image), '')
ON CONFLICT (operation_key) DO NOTHING;

-- name: ReleaseReservation :execrows
DELETE FROM workspaces WHERE id = sqlc.arg(id) AND provider_id = '' AND NOT deleted;

-- name: LockWorkspaceBinding :one
SELECT provider_id, expires_at FROM workspaces WHERE id = sqlc.arg(id) AND NOT deleted FOR UPDATE;

-- name: BindWorkspace :exec
UPDATE workspaces SET provider_id = sqlc.arg(provider_id), expires_at = sqlc.arg(expires_at) WHERE id = sqlc.arg(id);

-- name: MarkDeleted :exec
UPDATE workspaces SET deleted = TRUE WHERE id = sqlc.arg(id);

-- name: SeedProvider :exec
INSERT INTO workspace_provider (slot, name) VALUES (1, '') ON CONFLICT (slot) DO NOTHING;

-- name: LockProvider :one
SELECT name FROM workspace_provider WHERE slot = 1 FOR UPDATE;

-- name: SetProvider :exec
UPDATE workspace_provider SET name = sqlc.arg(name) WHERE slot = 1;

-- name: CountFirstWorkspace :one
SELECT count(*) FROM (SELECT 1 FROM workspaces LIMIT 1) AS first_workspace;

-- name: ReserveCommand :execrows
INSERT INTO workspace_attempt_commands (workspace_id, attempt_key, handle)
VALUES (sqlc.arg(workspace_id), sqlc.arg(attempt_key), '')
ON CONFLICT (workspace_id, attempt_key) DO NOTHING;

-- name: BindCommand :execrows
UPDATE workspace_attempt_commands SET handle = sqlc.arg(handle)
WHERE workspace_id = sqlc.arg(workspace_id) AND attempt_key = sqlc.arg(attempt_key) AND handle = '' AND NOT exited;

-- name: ReadCommandStopping :one
SELECT stopping FROM workspace_attempt_commands WHERE workspace_id = sqlc.arg(workspace_id) AND attempt_key = sqlc.arg(attempt_key);

-- name: StopCommand :exec
INSERT INTO workspace_attempt_commands (workspace_id, attempt_key, handle, stopping, exited)
VALUES (sqlc.arg(workspace_id), sqlc.arg(attempt_key), '', TRUE, TRUE)
ON CONFLICT (workspace_id, attempt_key) DO UPDATE SET stopping = TRUE;

-- name: ReadCommandEvidence :one
SELECT handle, exited FROM workspace_attempt_commands WHERE workspace_id = sqlc.arg(workspace_id) AND attempt_key = sqlc.arg(attempt_key);

-- name: CommandExited :exec
UPDATE workspace_attempt_commands SET exited = TRUE WHERE workspace_id = sqlc.arg(workspace_id) AND attempt_key = sqlc.arg(attempt_key);

-- name: ReadPolicyFormat :one
SELECT version FROM workspace_create_policy_format WHERE id = 1;

-- name: SeedPolicyFormat :exec
INSERT INTO workspace_create_policy_format (id, version) VALUES (1, 1);

-- name: EnsurePolicyNamespace :exec
INSERT INTO workspace_create_policies (namespace) VALUES (sqlc.arg(namespace)) ON CONFLICT (namespace) DO NOTHING;

-- name: LockCreatePolicy :one
SELECT revision, policy FROM workspace_create_policies WHERE namespace = sqlc.arg(namespace) FOR UPDATE;

-- name: ReadCreatePolicy :one
SELECT revision, policy FROM workspace_create_policies WHERE namespace = sqlc.arg(namespace);

-- name: ReadCreateReceipt :one
SELECT expected_revision, committed_revision, policy FROM workspace_create_policy_receipts
WHERE request_key = sqlc.arg(request_key) AND namespace = sqlc.arg(namespace) AND operator_id = sqlc.arg(operator_id) AND request_id = sqlc.arg(request_id);

-- name: UpdateCreatePolicy :exec
UPDATE workspace_create_policies SET revision = sqlc.arg(revision), policy = sqlc.arg(policy) WHERE namespace = sqlc.arg(namespace);

-- name: WriteCreateReceipt :exec
INSERT INTO workspace_create_policy_receipts
(request_key, namespace, operator_id, request_id, expected_revision, committed_revision, policy)
VALUES (sqlc.arg(request_key), sqlc.arg(namespace), sqlc.arg(operator_id), sqlc.arg(request_id), sqlc.arg(expected_revision), sqlc.arg(committed_revision), sqlc.arg(policy));

-- name: PinCreateInputs :exec
INSERT INTO workspace_create_inputs (workspace_id, effective_ttl, policy_revision)
VALUES (sqlc.arg(workspace_id), sqlc.arg(effective_ttl), sqlc.arg(policy_revision));

-- name: ReadManagedAttempt :one
SELECT binding, state, admission_reason, connector_id, resource_id, handle
FROM workspace_managed_attempts_v1 WHERE attempt_key = sqlc.arg(attempt_key);

-- name: LockManagedAttempt :one
SELECT binding, state, admission_reason, connector_id, resource_id, handle
FROM workspace_managed_attempts_v1 WHERE attempt_key = sqlc.arg(attempt_key) FOR UPDATE;

-- name: ReadActiveResource :one
SELECT provider_id, expires_at FROM workspaces WHERE id = sqlc.arg(id) AND namespace = sqlc.arg(namespace) AND owner_id = sqlc.arg(owner_id) AND NOT deleted FOR UPDATE;

-- name: InsertManagedAttempt :exec
INSERT INTO workspace_managed_attempts_v1
(attempt_key, command_key, binding, connector_id, resource_id, state, admission_reason)
VALUES (sqlc.arg(attempt_key), sqlc.arg(command_key), sqlc.arg(binding), sqlc.arg(connector_id), sqlc.arg(resource_id), 'prepared', '') ON CONFLICT DO NOTHING;

-- name: UpdateManagedAttempt :exec
UPDATE workspace_managed_attempts_v1 SET state = sqlc.arg(state), admission_reason = sqlc.arg(admission_reason), handle = sqlc.arg(handle)
WHERE attempt_key = sqlc.arg(attempt_key);
