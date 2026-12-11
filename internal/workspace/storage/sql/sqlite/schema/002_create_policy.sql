CREATE TABLE workspace_create_policies (
	namespace TEXT PRIMARY KEY NOT NULL,
	revision INTEGER NOT NULL DEFAULT 0 CHECK (revision >= 0),
	policy BLOB,
	CHECK ((revision = 0 AND policy IS NULL) OR (revision > 0 AND policy IS NOT NULL))
);
CREATE TABLE workspace_create_policy_receipts (
	namespace TEXT NOT NULL,
	operator_id TEXT NOT NULL,
	request_id TEXT NOT NULL,
	expected_revision INTEGER NOT NULL,
	committed_revision INTEGER NOT NULL,
	policy BLOB NOT NULL,
	PRIMARY KEY (namespace, operator_id, request_id)
);
CREATE TABLE workspace_create_inputs (
	workspace_id TEXT PRIMARY KEY NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
	effective_ttl INTEGER NOT NULL,
	policy_revision INTEGER NOT NULL
);
CREATE TABLE workspace_create_policy_format (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	version INTEGER NOT NULL
);
INSERT INTO workspace_create_policy_format VALUES (1, 1);
