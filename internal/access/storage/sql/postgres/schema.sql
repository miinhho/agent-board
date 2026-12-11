CREATE TABLE access_authority (
    singleton SMALLINT PRIMARY KEY CHECK (singleton = 1),
    id VARCHAR(128) COLLATE "C" NOT NULL
);
CREATE TABLE access_principals (
    kind VARCHAR(8) COLLATE "C" NOT NULL CHECK (kind IN ('user', 'workload')),
    subject_id VARCHAR(256) COLLATE "C" NOT NULL,
    enabled SMALLINT NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    access_admin SMALLINT NOT NULL DEFAULT 0 CHECK (access_admin = 0 OR (access_admin = 1 AND kind = 'user')),
    PRIMARY KEY (kind, subject_id)
);
CREATE INDEX access_enabled_admins ON access_principals (kind, enabled, access_admin, subject_id);
CREATE TABLE access_namespaces (
    name VARCHAR(63) COLLATE "C" NOT NULL PRIMARY KEY
);
CREATE TABLE access_assignments (
    namespace VARCHAR(63) COLLATE "C" NOT NULL,
    kind VARCHAR(8) COLLATE "C" NOT NULL,
    subject_id VARCHAR(256) COLLATE "C" NOT NULL,
    role VARCHAR(8) COLLATE "C" NOT NULL CHECK (role IN ('member', 'operator')),
    PRIMARY KEY (namespace, kind, subject_id),
    FOREIGN KEY (namespace) REFERENCES access_namespaces(name),
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
);
CREATE INDEX access_assignments_by_principal ON access_assignments (kind, subject_id, namespace);
CREATE TABLE access_credentials (
    id VARCHAR(128) COLLATE "C" NOT NULL PRIMARY KEY,
    kind VARCHAR(8) COLLATE "C" NOT NULL,
    subject_id VARCHAR(256) COLLATE "C" NOT NULL,
    digest BYTEA NOT NULL UNIQUE CHECK (length(digest) = 32),
    label VARCHAR(128) COLLATE "C" NOT NULL,
    issued_at BIGINT NOT NULL,
    expires_at BIGINT CHECK (expires_at > issued_at),
    revoked_at BIGINT,
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
);
CREATE INDEX access_credentials_by_principal ON access_credentials (kind, subject_id, id);
CREATE INDEX access_nonexpiring_credentials ON access_credentials (kind, subject_id, expires_at, revoked_at);
CREATE TABLE access_audit (
    sequence BIGINT PRIMARY KEY,
    request_id VARCHAR(128) COLLATE "C" NOT NULL UNIQUE,
    operation VARCHAR(64) COLLATE "C" NOT NULL,
    principal_kind VARCHAR(8) COLLATE "C" NOT NULL,
    principal_id VARCHAR(256) COLLATE "C" NOT NULL,
    namespace VARCHAR(63) COLLATE "C" NOT NULL,
    credential_id VARCHAR(128) COLLATE "C" NOT NULL,
    actor_kind VARCHAR(8) COLLATE "C" NOT NULL,
    actor_id VARCHAR(256) COLLATE "C" NOT NULL,
    at BIGINT NOT NULL,
    result TEXT COLLATE "C" NOT NULL,
    FOREIGN KEY (actor_kind, actor_id) REFERENCES access_principals(kind, subject_id)
);
CREATE TABLE access_bootstrap (
    singleton SMALLINT PRIMARY KEY CHECK (singleton = 1),
    request_id VARCHAR(128) COLLATE "C" NOT NULL,
    FOREIGN KEY (request_id) REFERENCES access_audit(request_id)
);
