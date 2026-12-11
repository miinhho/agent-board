CREATE TABLE IF NOT EXISTS execution_tasks (
    id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    owner TEXT NOT NULL,
    request_key TEXT NOT NULL,
    spec BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    initial_run_id TEXT NOT NULL DEFAULT '',
    subscription TEXT NOT NULL,
    next_at INTEGER NOT NULL DEFAULT 0,
    UNIQUE (namespace, owner, request_key)
);
CREATE UNIQUE INDEX IF NOT EXISTS execution_tasks_subscription ON execution_tasks (namespace, owner, subscription) WHERE subscription <> '';
CREATE INDEX IF NOT EXISTS execution_tasks_due ON execution_tasks (next_at) WHERE next_at <> 0;

CREATE TABLE IF NOT EXISTS execution_runs (
    -- The INTEGER PRIMARY KEY aliases SQLite's rowid, including on existing stores.
    rowid INTEGER PRIMARY KEY,
    id TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL REFERENCES execution_tasks (id),
    trigger TEXT NOT NULL,
    trigger_key TEXT NOT NULL,
    status TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    ready_at INTEGER NOT NULL,
    deadline INTEGER NOT NULL,
    finished_at INTEGER NOT NULL DEFAULT 0,
    active_attempt TEXT NOT NULL DEFAULT '',
    attempt_ends INTEGER NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    wait_key TEXT NOT NULL DEFAULT '',
    input BLOB,
    checkpoint BLOB,
    signal BLOB,
    exit_code INTEGER,
    error TEXT NOT NULL DEFAULT '',
    trace_context TEXT NOT NULL DEFAULT '',
    UNIQUE (task_id, trigger, trigger_key)
);
CREATE INDEX IF NOT EXISTS execution_runs_ready ON execution_runs (ready_at, id) WHERE status = 'queued';
CREATE INDEX IF NOT EXISTS execution_runs_attempt_ends ON execution_runs (attempt_ends) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS execution_runs_deadline ON execution_runs (deadline) WHERE status IN ('queued', 'running', 'waiting');
CREATE INDEX IF NOT EXISTS execution_runs_history ON execution_runs (task_id);

CREATE TABLE IF NOT EXISTS execution_attempts (
    id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES execution_runs (id),
    number INTEGER NOT NULL,
    status TEXT NOT NULL,
    started_at INTEGER NOT NULL,
    deadline INTEGER NOT NULL,
    finished_at INTEGER NOT NULL DEFAULT 0,
    exit_code INTEGER,
    error TEXT NOT NULL DEFAULT '',
    command_tracked INTEGER NOT NULL DEFAULT 0,
    UNIQUE (run_id, number)
);

CREATE TABLE IF NOT EXISTS execution_waits (
    run_id TEXT NOT NULL REFERENCES execution_runs (id),
    key TEXT NOT NULL,
    prepared_by TEXT NOT NULL REFERENCES execution_attempts (id),
    registered_by TEXT REFERENCES execution_attempts (id),
    message_id TEXT,
    payload BLOB,
    PRIMARY KEY (run_id, key)
);

CREATE TABLE IF NOT EXISTS execution_receipts (
    task_id TEXT NOT NULL REFERENCES execution_tasks (id),
    message_id TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES execution_runs (id),
    wait_key TEXT NOT NULL,
    payload_hash BLOB NOT NULL,
    PRIMARY KEY (task_id, message_id)
);

CREATE TABLE IF NOT EXISTS execution_command_stops (
    run_id TEXT PRIMARY KEY REFERENCES execution_runs (id),
    attempt_id TEXT NOT NULL REFERENCES execution_attempts (id),
    state TEXT NOT NULL CHECK (state IN ('pending', 'confirmed', 'unconfirmed'))
);
