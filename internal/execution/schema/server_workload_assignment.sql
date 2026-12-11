CREATE TABLE IF NOT EXISTS execution_workload_assignment_namespaces (
    namespace {{scope}} NOT NULL PRIMARY KEY
){{engine}};
CREATE TABLE IF NOT EXISTS execution_assignment_workload_owners (
    namespace {{scope}} NOT NULL,
    workload_id {{identity}} NOT NULL,
    owner_id {{identity}} NOT NULL,
    workload_hash {{digest}} GENERATED ALWAYS AS ({{workload_digest}}) STORED,
    UNIQUE (namespace, workload_hash)
){{engine}};
CREATE TABLE IF NOT EXISTS execution_workload_assignments (
    namespace {{scope}} NOT NULL,
    owner_id {{identity}} NOT NULL,
    workload_id {{identity}} NOT NULL,
    owner_hash {{digest}} GENERATED ALWAYS AS ({{owner_digest}}) STORED,
    revision BIGINT NOT NULL CHECK (revision > 0),
    UNIQUE (namespace, owner_hash)
){{engine}};
CREATE TABLE IF NOT EXISTS execution_workload_assignment_receipts (
    namespace {{scope}} NOT NULL,
    operator_id {{identity}} NOT NULL,
    request_id {{identity}} NOT NULL,
    operator_hash {{digest}} GENERATED ALWAYS AS ({{operator_digest}}) STORED,
    request_hash {{digest}} GENERATED ALWAYS AS ({{request_digest}}) STORED,
    action VARCHAR(5) NOT NULL CHECK (action IN ('set', 'clear')),
    owner_id {{identity}} NOT NULL,
    workload_id {{identity}} NOT NULL,
    expected_revision BIGINT NOT NULL CHECK (expected_revision >= 0),
    committed_revision BIGINT NOT NULL,
    CHECK (committed_revision = expected_revision + 1),
    UNIQUE (namespace, operator_hash, request_hash)
){{engine}};
CREATE TABLE IF NOT EXISTS execution_task_inbox_consumers (
    task_id {{task_id}} NOT NULL PRIMARY KEY,
    workload_id {{identity}} NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id)
){{engine}};
CREATE TABLE IF NOT EXISTS execution_workload_assignment_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
){{engine}};
