CREATE TABLE IF NOT EXISTS workspaces (
	id BYTEA PRIMARY KEY,
	operation_key BYTEA NOT NULL UNIQUE,
	namespace BYTEA NOT NULL,
	owner_id BYTEA NOT NULL,
	operation_id TEXT COLLATE "C" NOT NULL,
	requested_image TEXT COLLATE "C" NOT NULL,
	requested_ttl BIGINT NOT NULL,
	image TEXT COLLATE "C" NOT NULL,
	provider_id BYTEA NOT NULL,
	expires_at VARCHAR(40) NOT NULL DEFAULT '',
	deleted BOOLEAN NOT NULL DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS workspace_attempt_commands (
	workspace_id BYTEA NOT NULL,
	attempt_key BYTEA NOT NULL,
	handle BYTEA NOT NULL,
	stopping BOOLEAN NOT NULL DEFAULT FALSE,
	exited BOOLEAN NOT NULL DEFAULT FALSE,
	PRIMARY KEY (workspace_id, attempt_key)
);
CREATE TABLE IF NOT EXISTS workspace_provider (
	slot SMALLINT PRIMARY KEY CHECK (slot = 1),
	name VARCHAR(64) NOT NULL
);
