CREATE TABLE IF NOT EXISTS execution_capacity (
    id INTEGER PRIMARY KEY CHECK (id = 1)
);

CREATE TABLE IF NOT EXISTS execution_tasks (
    id VARCHAR(64) COLLATE "C" PRIMARY KEY,
    tenant BYTEA NOT NULL,
    owner BYTEA NOT NULL,
    request_key BYTEA NOT NULL,
    spec BYTEA NOT NULL,
    created_at BIGINT NOT NULL,
    initial_run_id VARCHAR(64) COLLATE "C" NOT NULL DEFAULT '',
    subscription BYTEA NOT NULL,
    next_at BIGINT NOT NULL DEFAULT 0,
    tenant_hash BYTEA GENERATED ALWAYS AS (sha256(tenant)) STORED,
    owner_hash BYTEA GENERATED ALWAYS AS (sha256(owner)) STORED,
    subscription_hash BYTEA GENERATED ALWAYS AS (sha256(NULLIF(subscription, ''))) STORED,
    UNIQUE (request_key, tenant_hash, owner_hash),
    UNIQUE (subscription_hash, tenant_hash, owner_hash)
);
CREATE INDEX IF NOT EXISTS execution_tasks_due ON execution_tasks (next_at, id);

CREATE TABLE IF NOT EXISTS execution_runs (
    id VARCHAR(64) COLLATE "C" PRIMARY KEY,
    rowid BIGINT GENERATED ALWAYS AS IDENTITY,
    task_id VARCHAR(64) COLLATE "C" NOT NULL,
    "trigger" VARCHAR(32) COLLATE "C" NOT NULL,
    trigger_key BYTEA NOT NULL,
    status VARCHAR(32) COLLATE "C" NOT NULL,
    created_at BIGINT NOT NULL,
    ready_at BIGINT NOT NULL,
    deadline BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    active_attempt VARCHAR(64) COLLATE "C" NOT NULL DEFAULT '',
    attempt_ends BIGINT NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    wait_key BYTEA NOT NULL DEFAULT '',
    input BYTEA,
    checkpoint BYTEA,
    "signal" BYTEA,
    exit_code INTEGER,
    error VARCHAR(255) NOT NULL DEFAULT '',
    trace_context TEXT NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id),
    UNIQUE (task_id, "trigger", trigger_key)
);
CREATE INDEX IF NOT EXISTS execution_runs_ready ON execution_runs (status, ready_at, id);
CREATE INDEX IF NOT EXISTS execution_runs_attempt_ends ON execution_runs (status, attempt_ends);
CREATE INDEX IF NOT EXISTS execution_runs_deadline ON execution_runs (status, deadline);
CREATE INDEX IF NOT EXISTS execution_runs_history ON execution_runs (task_id, rowid);

CREATE TABLE IF NOT EXISTS execution_attempts (
    id VARCHAR(64) COLLATE "C" PRIMARY KEY,
    run_id VARCHAR(64) COLLATE "C" NOT NULL,
    number INTEGER NOT NULL,
    status VARCHAR(32) COLLATE "C" NOT NULL,
    started_at BIGINT NOT NULL,
    deadline BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    exit_code INTEGER,
    error VARCHAR(255) NOT NULL DEFAULT '',
    command_tracked BOOLEAN NOT NULL DEFAULT FALSE,
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    UNIQUE (run_id, number)
);

CREATE TABLE IF NOT EXISTS execution_waits (
    run_id VARCHAR(64) COLLATE "C" NOT NULL,
    "key" BYTEA NOT NULL,
    prepared_by VARCHAR(64) COLLATE "C" NOT NULL,
    registered_by VARCHAR(64) COLLATE "C",
    message_id BYTEA,
    payload BYTEA,
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    FOREIGN KEY (prepared_by) REFERENCES execution_attempts (id),
    FOREIGN KEY (registered_by) REFERENCES execution_attempts (id),
    PRIMARY KEY (run_id, "key")
);

CREATE TABLE IF NOT EXISTS execution_receipts (
    task_id VARCHAR(64) COLLATE "C" NOT NULL,
    message_id BYTEA NOT NULL,
    run_id VARCHAR(64) COLLATE "C" NOT NULL,
    wait_key BYTEA NOT NULL,
    payload_hash BYTEA NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    PRIMARY KEY (task_id, message_id)
);

CREATE TABLE IF NOT EXISTS execution_command_stops (
    run_id VARCHAR(64) COLLATE "C" PRIMARY KEY,
    attempt_id VARCHAR(64) COLLATE "C" NOT NULL,
    state VARCHAR(32) COLLATE "C" NOT NULL CHECK (state IN ('pending', 'confirmed', 'unconfirmed')),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    FOREIGN KEY (attempt_id) REFERENCES execution_attempts (id)
);
