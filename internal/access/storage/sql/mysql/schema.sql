CREATE TABLE access_authority (
    singleton SMALLINT PRIMARY KEY CHECK (singleton = 1),
    id VARCHAR(128) NOT NULL
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE TABLE access_principals (
    kind VARCHAR(8) NOT NULL CHECK (kind IN ('user', 'workload')),
    subject_id VARCHAR(256) NOT NULL,
    enabled SMALLINT NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    access_admin SMALLINT NOT NULL DEFAULT 0,
    CHECK (access_admin = 0 OR (access_admin = 1 AND kind = 'user')),
    PRIMARY KEY (kind, subject_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE INDEX access_enabled_admins ON access_principals (kind, enabled, access_admin, subject_id);
CREATE TABLE access_namespaces (
    name VARCHAR(63) NOT NULL PRIMARY KEY
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE TABLE access_assignments (
    namespace VARCHAR(63) NOT NULL,
    kind VARCHAR(8) NOT NULL,
    subject_id VARCHAR(256) NOT NULL,
    role VARCHAR(8) NOT NULL CHECK (role IN ('member', 'operator')),
    PRIMARY KEY (namespace, kind, subject_id),
    FOREIGN KEY (namespace) REFERENCES access_namespaces(name),
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE INDEX access_assignments_by_principal ON access_assignments (kind, subject_id, namespace);
CREATE TABLE access_credentials (
    id VARCHAR(128) NOT NULL PRIMARY KEY,
    kind VARCHAR(8) NOT NULL,
    subject_id VARCHAR(256) NOT NULL,
    digest VARBINARY(32) NOT NULL UNIQUE CHECK (length(digest) = 32),
    label VARCHAR(128) NOT NULL,
    issued_at BIGINT NOT NULL,
    expires_at BIGINT,
    revoked_at BIGINT,
    CHECK (expires_at > issued_at),
    FOREIGN KEY (kind, subject_id) REFERENCES access_principals(kind, subject_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE INDEX access_credentials_by_principal ON access_credentials (kind, subject_id, id);
CREATE INDEX access_nonexpiring_credentials ON access_credentials (kind, subject_id, expires_at, revoked_at);
CREATE TABLE access_audit (
    sequence BIGINT PRIMARY KEY,
    request_id VARCHAR(128) NOT NULL UNIQUE,
    operation VARCHAR(64) NOT NULL,
    principal_kind VARCHAR(8) NOT NULL,
    principal_id VARCHAR(256) NOT NULL,
    namespace VARCHAR(63) NOT NULL,
    credential_id VARCHAR(128) NOT NULL,
    actor_kind VARCHAR(8) NOT NULL,
    actor_id VARCHAR(256) NOT NULL,
    at BIGINT NOT NULL,
    result LONGTEXT NOT NULL,
    FOREIGN KEY (actor_kind, actor_id) REFERENCES access_principals(kind, subject_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE TABLE access_bootstrap (
    singleton SMALLINT PRIMARY KEY CHECK (singleton = 1),
    request_id VARCHAR(128) NOT NULL,
    FOREIGN KEY (request_id) REFERENCES access_audit(request_id)
) ENGINE=InnoDB DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
