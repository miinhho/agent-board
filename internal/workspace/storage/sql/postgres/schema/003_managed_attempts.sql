CREATE TABLE IF NOT EXISTS workspace_managed_attempts_v1 (
	attempt_key BYTEA NOT NULL PRIMARY KEY,
	command_key BYTEA NOT NULL UNIQUE,
	binding BYTEA NOT NULL,
	connector_id BYTEA NOT NULL,
	resource_id BYTEA NOT NULL,
	handle BYTEA,
	state VARCHAR(32) NOT NULL CHECK (state IN ('prepared', 'submit_reserved', 'sealed_no_submit',
		'stopped_before_submit', 'stop_pending', 'exit_confirmed')),
	admission_reason VARCHAR(32) NOT NULL,
	CHECK ((state = 'sealed_no_submit' AND admission_reason IN ('admission_denied', 'admission_unavailable'))
		OR (state <> 'sealed_no_submit' AND admission_reason = '')),
	CHECK (handle IS NULL OR state IN ('submit_reserved', 'stop_pending', 'exit_confirmed')),
	CHECK (state <> 'exit_confirmed' OR handle IS NOT NULL)
);
