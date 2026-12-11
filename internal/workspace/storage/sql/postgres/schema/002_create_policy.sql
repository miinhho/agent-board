CREATE TABLE workspace_create_policy_format (
	id SMALLINT PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL
);
CREATE TABLE workspace_create_policies (
	namespace BYTEA PRIMARY KEY,
	revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
	policy BYTEA,
	CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL))
);
CREATE TABLE workspace_create_policy_receipts (
	request_key BYTEA PRIMARY KEY,
	namespace BYTEA NOT NULL,
	operator_id BYTEA NOT NULL,
	request_id BYTEA NOT NULL,
	expected_revision BIGINT NOT NULL,
	committed_revision BIGINT NOT NULL,
	policy BYTEA NOT NULL
);
CREATE TABLE workspace_create_inputs (
	workspace_id BYTEA PRIMARY KEY,
	effective_ttl BIGINT NOT NULL,
	policy_revision BIGINT NOT NULL,
	FOREIGN KEY (workspace_id) REFERENCES workspaces(id) ON DELETE CASCADE
);
