CREATE INDEX IF NOT EXISTS execution_command_stops_pending ON execution_command_stops (state, run_id);
