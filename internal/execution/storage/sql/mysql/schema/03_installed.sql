CREATE TABLE IF NOT EXISTS execution_workload_assignment_namespaces (
    namespace VARBINARY(63) NOT NULL PRIMARY KEY
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_assignment_workload_owners (
    namespace VARBINARY(63) NOT NULL,
    workload_id LONGBLOB NOT NULL,
    owner_id LONGBLOB NOT NULL,
    workload_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(workload_id, 256))) STORED,
    UNIQUE (namespace, workload_hash)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_workload_assignments (
    namespace VARBINARY(63) NOT NULL,
    owner_id LONGBLOB NOT NULL,
    workload_id LONGBLOB NOT NULL,
    owner_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(owner_id, 256))) STORED,
    revision BIGINT NOT NULL CHECK (revision > 0),
    UNIQUE (namespace, owner_hash)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_workload_assignment_receipts (
    namespace VARBINARY(63) NOT NULL,
    operator_id LONGBLOB NOT NULL,
    request_id LONGBLOB NOT NULL,
    operator_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(operator_id, 256))) STORED,
    request_hash BINARY(32) GENERATED ALWAYS AS (UNHEX(SHA2(request_id, 256))) STORED,
    action VARCHAR(5) NOT NULL CHECK (action IN ('set', 'clear')),
    owner_id LONGBLOB NOT NULL,
    workload_id LONGBLOB NOT NULL,
    expected_revision BIGINT NOT NULL CHECK (expected_revision >= 0),
    committed_revision BIGINT NOT NULL,
    CHECK (committed_revision = expected_revision + 1),
    UNIQUE (namespace, operator_hash, request_hash)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_task_inbox_consumers (
    task_id VARBINARY(64) NOT NULL PRIMARY KEY,
    workload_id LONGBLOB NOT NULL,
    FOREIGN KEY (task_id) REFERENCES execution_tasks (id)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS execution_workload_assignment_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    version INTEGER NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS execution_run_workloads (
    run_id VARBINARY(64) PRIMARY KEY,
    workload_id LONGBLOB NOT NULL CHECK (octet_length(workload_id) > 0),
    FOREIGN KEY (run_id) REFERENCES execution_runs (id)
) ENGINE=InnoDB;
