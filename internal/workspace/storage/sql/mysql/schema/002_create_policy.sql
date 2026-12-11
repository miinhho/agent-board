CREATE TABLE workspace_create_policy_format (
	id SMALLINT PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL
) ENGINE=InnoDB;
CREATE TABLE workspace_create_policies (
	namespace VARBINARY(63) PRIMARY KEY,
	revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
	policy LONGBLOB,
	CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL))
) ENGINE=InnoDB;
CREATE TABLE workspace_create_policy_receipts (
	request_key BINARY(32) PRIMARY KEY,
	namespace VARBINARY(63) NOT NULL,
	operator_id LONGBLOB NOT NULL,
	request_id LONGBLOB NOT NULL,
	expected_revision BIGINT NOT NULL,
	committed_revision BIGINT NOT NULL,
	policy LONGBLOB NOT NULL
) ENGINE=InnoDB;
CREATE TABLE workspace_create_inputs (
	workspace_id VARBINARY(255) PRIMARY KEY,
	effective_ttl BIGINT NOT NULL,
	policy_revision BIGINT NOT NULL,
	FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
) ENGINE=InnoDB;
