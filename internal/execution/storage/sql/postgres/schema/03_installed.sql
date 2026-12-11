CREATE TABLE IF NOT EXISTS execution_workload_assignment_namespaces (
    namespace BYTEA NOT NULL PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS execution_assignment_workload_owners (
    namespace BYTEA NOT NULL,
    workload_id BYTEA NOT NULL,
    owner_id BYTEA NOT NULL,
    workload_hash BYTEA GENERATED ALWAYS AS (sha256(workload_id)) STORED,
    UNIQUE (namespace, workload_hash)
);
CREATE TABLE IF NOT EXISTS execution_workload_assignments (
    namespace BYTEA NOT NULL,
    owner_id BYTEA NOT NULL,
    workload_id BYTEA NOT NULL,
    owner_hash BYTEA GENERATED ALWAYS AS (sha256(owner_id)) STORED,
    revision BIGINT NOT NULL CHECK (revision > 0),
    UNIQUE (namespace, owner_hash)
);
CREATE TABLE IF NOT EXISTS execution_workload_assignment_receipts (
    namespace BYTEA NOT NULL,
    operator_id BYTEA NOT NULL,
    request_id BYTEA NOT NULL,
    operator_hash BYTEA GENERATED ALWAYS AS (sha256(operator_id)) STORED,
    request_hash BYTEA GENERATED ALWAYS AS (sha256(request_id)) STORED,
    action VARCHAR(5) NOT NULL CHECK (action IN ('set', 'clear')),
    owner_id BYTEA NOT NULL,
    workload_id BYTEA NOT NULL,
    expected_revision BIGINT NOT NULL CHECK (expected_revision >= 0),
    committed_revision BIGINT NOT NULL,
    CHECK (committed_revision = expected_revision + 1),
    UNIQUE (namespace, operator_hash, request_hash)
);
CREATE TABLE IF NOT EXISTS execution_task_inbox_consumers (
    task_id BYTEA NOT NULL PRIMARY KEY,
    workload_id BYTEA NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id)
);
CREATE TABLE IF NOT EXISTS execution_workload_assignment_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS execution_run_workloads (
    run_id BYTEA PRIMARY KEY,
    workload_id BYTEA NOT NULL CHECK (octet_length(workload_id) > 0),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id)
);
