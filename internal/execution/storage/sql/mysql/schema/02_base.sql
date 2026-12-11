CREATE TABLE IF NOT EXISTS execution_capacity (
    id INTEGER PRIMARY KEY CHECK (id = 1)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_tasks (
    id VARBINARY(64) PRIMARY KEY,
    namespace LONGBLOB NOT NULL,
    owner LONGBLOB NOT NULL,
    request_key BINARY(32) NOT NULL,
    spec LONGBLOB NOT NULL,
    created_at BIGINT NOT NULL,
    initial_run_id VARBINARY(64) NOT NULL DEFAULT '',
    subscription LONGBLOB NOT NULL,
    next_at BIGINT NOT NULL DEFAULT 0,
    namespace_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(namespace, 256))) STORED,
    owner_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(owner, 256))) STORED,
    subscription_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(NULLIF(subscription, ''), 256))) STORED,
    UNIQUE (request_key, namespace_hash, owner_hash),
    UNIQUE (subscription_hash, namespace_hash, owner_hash),
    INDEX execution_tasks_due (next_at, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_runs (
    id VARBINARY(64) PRIMARY KEY,
    rowid BIGINT NOT NULL AUTO_INCREMENT UNIQUE,
    task_id VARBINARY(64) NOT NULL,
    `trigger` VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    trigger_key BINARY(32) NOT NULL,
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    created_at BIGINT NOT NULL,
    ready_at BIGINT NOT NULL,
    deadline BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    active_attempt VARBINARY(64) NOT NULL DEFAULT '',
    attempt_ends BIGINT NOT NULL DEFAULT 0,
    attempt_count INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0,
    wait_key LONGBLOB NOT NULL DEFAULT (X''),
    input LONGBLOB,
    checkpoint LONGBLOB,
    `signal` LONGBLOB,
    exit_code INTEGER,
    error VARCHAR(255) NOT NULL DEFAULT '',
    trace_context TEXT NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id),
    UNIQUE (task_id, `trigger`, trigger_key),
    INDEX execution_runs_ready (status, ready_at, id),
    INDEX execution_runs_attempt_ends (status, attempt_ends),
    INDEX execution_runs_deadline (status, deadline),
    INDEX execution_runs_history (task_id, rowid)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_attempts (
    id VARBINARY(64) PRIMARY KEY,
    run_id VARBINARY(64) NOT NULL,
    number INTEGER NOT NULL,
    status VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    started_at BIGINT NOT NULL,
    deadline BIGINT NOT NULL,
    finished_at BIGINT NOT NULL DEFAULT 0,
    exit_code INTEGER,
    error VARCHAR(255) NOT NULL DEFAULT '',
    command_tracked BOOLEAN NOT NULL DEFAULT FALSE,
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    UNIQUE (run_id, number)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_waits (
    run_id VARBINARY(64) NOT NULL,
    `key` BINARY(32) NOT NULL,
    prepared_by VARBINARY(64) NOT NULL,
    registered_by VARBINARY(64),
    message_id BINARY(32),
    payload LONGBLOB,
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    FOREIGN KEY (prepared_by) REFERENCES execution_attempts (id),
    FOREIGN KEY (registered_by) REFERENCES execution_attempts (id),
    PRIMARY KEY (run_id, `key`)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_receipts (
    task_id VARBINARY(64) NOT NULL,
    message_id BINARY(32) NOT NULL,
    run_id VARBINARY(64) NOT NULL,
    wait_key LONGBLOB NOT NULL,
    payload_hash BINARY(32) NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    PRIMARY KEY (task_id, message_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_command_stops (
    run_id VARBINARY(64) PRIMARY KEY,
    attempt_id VARBINARY(64) NOT NULL,
    state VARCHAR(32) CHARACTER SET ascii COLLATE ascii_bin NOT NULL CHECK (state IN ('pending', 'confirmed', 'unconfirmed')),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id),
    FOREIGN KEY (attempt_id) REFERENCES execution_attempts (id)
) ENGINE=InnoDB;
