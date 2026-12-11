-- name: AuthorityID :one
SELECT id FROM access_authority WHERE singleton = 1;

-- name: CredentialCaller :one
SELECT p.kind, p.subject_id, p.access_admin, c.id, c.expires_at
FROM access_credentials c JOIN access_principals p ON p.kind = c.kind AND p.subject_id = c.subject_id
WHERE c.digest = sqlc.arg('digest') AND c.revoked_at IS NULL AND p.enabled = 1;

-- name: PushCredentialExpiry :one
SELECT c.expires_at FROM access_credentials c
JOIN access_principals p ON p.kind = c.kind AND p.subject_id = c.subject_id
JOIN access_assignments a ON a.kind = c.kind AND a.subject_id = c.subject_id
WHERE c.id = sqlc.arg('id') AND c.kind = sqlc.arg('kind') AND c.subject_id = sqlc.arg('subject_id') AND a.namespace = sqlc.arg('namespace')
  AND c.revoked_at IS NULL AND p.enabled = 1;

-- name: AssignmentsForCaller :many
SELECT * FROM access_assignments WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id') ORDER BY namespace;

-- name: AssignmentRole :one
SELECT role FROM access_assignments WHERE namespace = sqlc.arg('namespace') AND kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: EnabledAssignment :one
SELECT a.role FROM access_assignments a
JOIN access_principals p ON p.kind = a.kind AND p.subject_id = a.subject_id
WHERE a.namespace = sqlc.arg('namespace') AND a.kind = sqlc.arg('kind') AND a.subject_id = sqlc.arg('subject_id') AND p.enabled = 1;

-- name: EnabledWorkloads :many
SELECT a.subject_id FROM access_assignments a
JOIN access_principals p ON p.kind = a.kind AND p.subject_id = a.subject_id
WHERE a.namespace = sqlc.arg('namespace') AND a.kind = 'workload' AND p.enabled = 1
  AND a.subject_id > sqlc.arg('after_id') ORDER BY a.subject_id LIMIT sqlc.arg('page_limit');

-- name: Principals :many
SELECT * FROM access_principals
WHERE kind >= sqlc.arg('after_kind') AND (kind <> sqlc.arg('after_kind') OR subject_id > sqlc.arg('after_id'))
ORDER BY kind, subject_id LIMIT sqlc.arg('page_limit');

-- name: NamespacePrincipals :many
SELECT p.* FROM access_assignments a
JOIN access_principals p ON p.kind = a.kind AND p.subject_id = a.subject_id
WHERE a.namespace = sqlc.arg('namespace') AND a.kind >= sqlc.arg('after_kind') AND (a.kind <> sqlc.arg('after_kind') OR a.subject_id > sqlc.arg('after_id'))
ORDER BY a.kind, a.subject_id LIMIT sqlc.arg('page_limit');

-- name: Namespaces :many
SELECT name FROM access_namespaces WHERE name > sqlc.arg('after_name') ORDER BY name LIMIT sqlc.arg('page_limit');

-- name: Principal :one
SELECT * FROM access_principals WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: Namespace :one
SELECT name FROM access_namespaces WHERE name = sqlc.arg('name');

-- name: PrincipalAssignments :many
SELECT * FROM access_assignments
WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id') AND namespace > sqlc.arg('after_name')
ORDER BY namespace LIMIT sqlc.arg('page_limit');

-- name: PrincipalCredentials :many
SELECT id, label, issued_at, expires_at, revoked_at FROM access_credentials
WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id') AND id > sqlc.arg('after_id')
ORDER BY id LIMIT sqlc.arg('page_limit');

-- name: NamespaceAssignments :many
SELECT * FROM access_assignments
WHERE namespace = sqlc.arg('namespace') AND kind >= sqlc.arg('after_kind') AND (kind <> sqlc.arg('after_kind') OR subject_id > sqlc.arg('after_id'))
ORDER BY kind, subject_id LIMIT sqlc.arg('page_limit');

-- name: AuditEvent :one
SELECT * FROM access_audit WHERE request_id = sqlc.arg('request_id');

-- name: AuditEvents :many
SELECT * FROM access_audit WHERE sequence > sqlc.arg('after_sequence') ORDER BY sequence LIMIT sqlc.arg('page_limit');

-- name: BootstrapRequest :one
SELECT request_id FROM access_bootstrap WHERE singleton = 1;

-- name: HasAuthorityRecords :one
SELECT CASE WHEN EXISTS (SELECT 1 FROM access_principals) OR EXISTS (SELECT 1 FROM access_credentials)
 OR EXISTS (SELECT 1 FROM access_namespaces) OR EXISTS (SELECT 1 FROM access_assignments)
 OR EXISTS (SELECT 1 FROM access_audit) THEN 1 ELSE 0 END;

-- name: FirstAuditIsOnlyBootstrap :one
SELECT a.* FROM access_audit a WHERE a.request_id = sqlc.arg('winner')
AND a.sequence = (SELECT MIN(b.sequence) FROM access_audit b)
AND (SELECT COUNT(*) FROM access_audit b WHERE b.operation = 'bootstrap') = 1;

-- name: BootstrapVerifier :one
SELECT c.digest FROM access_credentials c JOIN access_principals p ON p.kind = c.kind AND p.subject_id = c.subject_id
WHERE c.id = sqlc.arg('id') AND c.kind = sqlc.arg('kind') AND c.subject_id = sqlc.arg('subject_id')
AND c.label = sqlc.arg('label') AND c.issued_at = sqlc.arg('issued_at') AND c.expires_at IS NULL;

-- name: InsertPrincipal :exec
INSERT INTO access_principals (kind, subject_id, enabled, access_admin)
VALUES (sqlc.arg('kind'), sqlc.arg('subject_id'), sqlc.arg('enabled'), sqlc.arg('access_admin'));

-- name: DisablePrincipal :exec
UPDATE access_principals SET enabled = 0 WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: InsertNamespace :exec
INSERT INTO access_namespaces (name) VALUES (sqlc.arg('name'));

-- name: InsertAssignment :exec
INSERT INTO access_assignments (namespace, kind, subject_id, role)
VALUES (sqlc.arg('namespace'), sqlc.arg('kind'), sqlc.arg('subject_id'), sqlc.arg('role'));

-- name: UpdateAssignment :exec
UPDATE access_assignments SET role = sqlc.arg('role')
WHERE namespace = sqlc.arg('namespace') AND kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: DeleteAssignment :exec
DELETE FROM access_assignments WHERE namespace = sqlc.arg('namespace') AND kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: SetAdmin :exec
UPDATE access_principals SET access_admin = sqlc.arg('access_admin') WHERE kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: InsertCredential :exec
INSERT INTO access_credentials (id, kind, subject_id, digest, label, issued_at, expires_at, revoked_at)
VALUES (sqlc.arg('id'), sqlc.arg('kind'), sqlc.arg('subject_id'), sqlc.arg('digest'), sqlc.arg('label'), sqlc.arg('issued_at'), sqlc.narg('expires_at'), sqlc.narg('revoked_at'));

-- name: RevokeCredential :exec
UPDATE access_credentials SET revoked_at = COALESCE(revoked_at, sqlc.arg('at'))
WHERE id = sqlc.arg('id') AND kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: Credential :one
SELECT id, label, issued_at, expires_at, revoked_at FROM access_credentials
WHERE id = sqlc.arg('id') AND kind = sqlc.arg('kind') AND subject_id = sqlc.arg('subject_id');

-- name: UsableAdmin :one
SELECT p.subject_id FROM access_principals p
WHERE p.kind = 'user' AND p.enabled = 1 AND p.access_admin = 1 AND EXISTS (
    SELECT 1 FROM access_credentials c WHERE c.kind = p.kind AND c.subject_id = p.subject_id
      AND c.expires_at IS NULL AND c.revoked_at IS NULL) LIMIT 1;

-- name: LastAuditSequence :one
SELECT sequence FROM access_audit ORDER BY sequence DESC LIMIT 1;

-- name: InsertAudit :exec
INSERT INTO access_audit (sequence, request_id, operation, principal_kind, principal_id, namespace, credential_id, actor_kind, actor_id, at, result)
VALUES (sqlc.arg('sequence'), sqlc.arg('request_id'), sqlc.arg('operation'), sqlc.arg('principal_kind'), sqlc.arg('principal_id'), sqlc.arg('namespace'), sqlc.arg('credential_id'), sqlc.arg('actor_kind'), sqlc.arg('actor_id'), sqlc.arg('at'), sqlc.arg('result'));

-- name: RecordBootstrap :exec
INSERT INTO access_bootstrap (singleton, request_id) VALUES (1, sqlc.arg('request_id'));

-- name: TransferPrincipals :many
SELECT * FROM access_principals;

-- name: TransferNamespaces :many
SELECT name FROM access_namespaces;

-- name: TransferAssignments :many
SELECT * FROM access_assignments;

-- name: TransferCredentials :many
SELECT * FROM access_credentials;

-- name: TransferAudit :many
SELECT * FROM access_audit;
