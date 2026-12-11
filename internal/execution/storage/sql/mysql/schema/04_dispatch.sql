CREATE TABLE IF NOT EXISTS execution_command_stop_dispatch (
    run_id VARBINARY(64) PRIMARY KEY,
    lease_id VARCHAR(64) NOT NULL,
    lease_until BIGINT NOT NULL,
    retry_at BIGINT NOT NULL,
    FOREIGN KEY (run_id) REFERENCES execution_command_stops (run_id) ON DELETE CASCADE
) ENGINE=InnoDB;
