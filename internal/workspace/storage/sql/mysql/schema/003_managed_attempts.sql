CREATE TABLE IF NOT EXISTS workspace_managed_attempts_v1 (
	attempt_key BINARY(32) NOT NULL PRIMARY KEY,
	command_key BINARY(32) NOT NULL UNIQUE,
	binding LONGBLOB NOT NULL,
	connector_id LONGBLOB NOT NULL,
	resource_id LONGBLOB NOT NULL,
	handle LONGBLOB,
	state VARCHAR(32) NOT NULL CHECK (state IN ('prepared', 'submit_reserved', 'sealed_no_submit',
		'stopped_before_submit', 'stop_pending', 'exit_confirmed')),
	admission_reason VARCHAR(32) NOT NULL,
	CHECK ((state = 'sealed_no_submit' AND admission_reason IN ('admission_denied', 'admission_unavailable'))
		OR (state <> 'sealed_no_submit' AND admission_reason = '')),
	CHECK (handle IS NULL OR state IN ('submit_reserved', 'stop_pending', 'exit_confirmed')),
	CHECK (state <> 'exit_confirmed' OR handle IS NOT NULL)
) ENGINE=InnoDB;
