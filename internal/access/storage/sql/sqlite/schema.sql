CREATE TABLE access_authority (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    id TEXT NOT NULL
) STRICT;
INSERT INTO access_authority VALUES (1, lower(hex(randomblob(16))));
CREATE TABLE access_principals (
    kind TEXT NOT NULL CHECK (kind IN ('user', 'workload')),
    subject_id TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    access_admin INTEGER NOT NULL DEFAULT 0 CHECK (access_admin = 0 OR (access_admin = 1 AND kind = 'user')),
    PRIMARY KEY (kind, subject_id)
) STRICT;
CREATE INDEX access_enabled_admins ON access_principals (kind, subject_id) WHERE enabled = 1 AND access_admin = 1;
CREATE TABLE access_namespaces (
    name TEXT NOT NULL PRIMARY KEY
) STRICT;
CREATE TABLE access_assignments (
    namespace TEXT NOT NULL REFERENCES access_namespaces(name),
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('member', 'operator')),
    PRIMARY KEY (namespace, kind, subject_id),
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE INDEX access_assignments_by_principal ON access_assignments (kind, subject_id, namespace);
CREATE TABLE access_credentials (
    id TEXT NOT NULL PRIMARY KEY,
    kind TEXT NOT NULL,
    subject_id TEXT NOT NULL,
    digest BLOB NOT NULL UNIQUE CHECK (length(digest) = 32),
    label TEXT NOT NULL,
    issued_at INTEGER NOT NULL,
    expires_at INTEGER CHECK (expires_at > issued_at),
    revoked_at INTEGER,
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE INDEX access_credentials_by_principal ON access_credentials (kind, subject_id, id);
CREATE INDEX access_nonexpiring_credentials ON access_credentials (kind, subject_id) WHERE expires_at IS NULL AND revoked_at IS NULL;
CREATE TABLE access_audit (
    sequence INTEGER PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    operation TEXT NOT NULL,
    principal_kind TEXT NOT NULL,
    principal_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    credential_id TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    at INTEGER NOT NULL,
    result TEXT NOT NULL,
    FOREIGN KEY (actor_kind, actor_id) REFERENCES access_principals(kind, subject_id)
) STRICT;
CREATE TABLE access_bootstrap (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    request_id TEXT NOT NULL REFERENCES access_audit(request_id)
) STRICT;
