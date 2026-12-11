CREATE INDEX IF NOT EXISTS execution_tasks_discovery ON execution_tasks (namespace_hash, owner_hash, created_at, id);
