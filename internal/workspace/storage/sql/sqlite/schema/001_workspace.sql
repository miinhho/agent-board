CREATE TABLE workspaces (
	id TEXT PRIMARY KEY NOT NULL,
	namespace TEXT NOT NULL,
	owner_id TEXT NOT NULL,
	operation_id TEXT NOT NULL,
	requested_image TEXT NOT NULL,
	requested_ttl INTEGER NOT NULL,
	image TEXT NOT NULL,
	provider_id TEXT NOT NULL DEFAULT '',
	expires_at TEXT NOT NULL DEFAULT '',
	deleted INTEGER NOT NULL DEFAULT 0 CHECK (deleted IN (0, 1)),
	UNIQUE (namespace, owner_id, operation_id)
);
CREATE TABLE workspace_attempt_commands (
	workspace_id TEXT NOT NULL,
	attempt_id TEXT NOT NULL,
	handle TEXT NOT NULL DEFAULT '',
	stopping INTEGER NOT NULL DEFAULT 0,
	exited INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (workspace_id, attempt_id)
);
CREATE TABLE workspace_provider (
	id INTEGER PRIMARY KEY CHECK (id = 1),
	name TEXT NOT NULL
);
