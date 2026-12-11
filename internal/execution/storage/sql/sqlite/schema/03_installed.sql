CREATE TABLE execution_assignment_workload_owners (
    namespace TEXT NOT NULL,
    workload_id TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    PRIMARY KEY (namespace, workload_id)
);
CREATE TABLE execution_workload_assignments (
    namespace TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    workload_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK (revision > 0),
    PRIMARY KEY (namespace, owner_id)
);
CREATE TABLE execution_workload_assignment_receipts (
    namespace TEXT NOT NULL,
    operator_id TEXT NOT NULL,
    request_id TEXT NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('set', 'clear')),
    owner_id TEXT NOT NULL,
    workload_id TEXT NOT NULL,
    expected_revision INTEGER NOT NULL CHECK (expected_revision >= 0),
    committed_revision INTEGER NOT NULL CHECK (committed_revision = expected_revision + 1),
    PRIMARY KEY (namespace, operator_id, request_id)
);
CREATE TABLE execution_task_inbox_consumers (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES execution_tasks (id),
    workload_id TEXT NOT NULL CHECK (workload_id <> '')
);
CREATE TABLE execution_workload_assignment_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
);

CREATE TABLE execution_run_workloads (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES execution_runs (id),
    workload_id TEXT NOT NULL CHECK (workload_id <> '')
);
