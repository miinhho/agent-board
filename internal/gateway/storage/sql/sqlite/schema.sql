CREATE TABLE IF NOT EXISTS gateway_upstreams (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    protocol TEXT NOT NULL CHECK (protocol IN ('mcp', 'a2a')),
    endpoint TEXT NOT NULL,
    PRIMARY KEY (namespace, id),
    UNIQUE (namespace, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_capabilities (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    protocol TEXT NOT NULL CHECK (protocol = 'a2a'),
    upstream_tool TEXT NOT NULL,
    permission TEXT NOT NULL,
    description TEXT NOT NULL,
    PRIMARY KEY (namespace, id),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol)
);
CREATE TABLE IF NOT EXISTS gateway_grants (
    namespace TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    permission TEXT NOT NULL,
    PRIMARY KEY (namespace, kind, subject, permission)
);
CREATE INDEX IF NOT EXISTS gateway_capabilities_permission ON gateway_capabilities(namespace, permission);
CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    namespace TEXT NOT NULL,
    id TEXT NOT NULL,
    PRIMARY KEY (namespace, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    kind TEXT NOT NULL,
    subject TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    endpoint_key TEXT NOT NULL,
    upstream_id TEXT NOT NULL,
    context_id TEXT NOT NULL,
    UNIQUE (endpoint_key, upstream_id),
    FOREIGN KEY (namespace, capability_id) REFERENCES gateway_capabilities(namespace, id)
);
CREATE TABLE gateway_tool_revisions (
    namespace TEXT NOT NULL, id TEXT NOT NULL, public_revision TEXT NOT NULL,
    upstream_id TEXT, protocol TEXT, upstream_tool TEXT NOT NULL,
    command_id TEXT NOT NULL, command_revision TEXT NOT NULL,
    permission TEXT NOT NULL, description TEXT NOT NULL,
    input_schema TEXT NOT NULL, output_schema TEXT NOT NULL,
    PRIMARY KEY (namespace, id, public_revision),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol IS NOT NULL AND protocol = 'mcp'))
);
CREATE INDEX gateway_tool_revision_grant ON gateway_tool_revisions(namespace, permission);
CREATE TABLE gateway_publications (
    namespace TEXT NOT NULL, server_id TEXT NOT NULL, alias TEXT NOT NULL,
    capability_id TEXT NOT NULL, public_revision TEXT NOT NULL,
    PRIMARY KEY (namespace, server_id, alias),
    FOREIGN KEY (namespace, server_id) REFERENCES gateway_virtual_servers(namespace, id),
    FOREIGN KEY (namespace, capability_id, public_revision) REFERENCES gateway_tool_revisions(namespace, id, public_revision)
);

CREATE TABLE IF NOT EXISTS gateway_a2a_cards (
    namespace TEXT NOT NULL, upstream_id TEXT NOT NULL,
    streaming INTEGER NOT NULL, push INTEGER NOT NULL,
    PRIMARY KEY (namespace,upstream_id),
    FOREIGN KEY (namespace,upstream_id) REFERENCES gateway_upstreams(namespace,id)
);
CREATE TRIGGER IF NOT EXISTS clear_a2a_card AFTER UPDATE ON gateway_upstreams
WHEN NEW.protocol = 'a2a'
BEGIN DELETE FROM gateway_a2a_cards WHERE namespace=NEW.namespace AND upstream_id=NEW.id; END;

CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id TEXT NOT NULL REFERENCES gateway_a2a_tasks(id),
    id TEXT NOT NULL,
    remote_id TEXT NOT NULL UNIQUE,
    credential_hash BLOB NOT NULL UNIQUE,
    destination TEXT NOT NULL,
    notification_token TEXT NOT NULL,
    access_authority TEXT, access_credential TEXT, relay_url TEXT,
    CHECK (
    (access_authority IS NULL AND access_credential IS NULL AND relay_url IS NULL)
    OR (COALESCE(access_authority,'') <> '' AND COALESCE(access_credential,'') <> '' AND COALESCE(relay_url,'') <> '')
),
    PRIMARY KEY (task_id, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_pending (
    task_id TEXT NOT NULL REFERENCES gateway_a2a_tasks(id),
    id TEXT NOT NULL,
    remote_id TEXT NOT NULL UNIQUE,
    credential TEXT NOT NULL,
    destination TEXT NOT NULL,
    notification_token TEXT NOT NULL,
    generated_id INTEGER NOT NULL,
    access_authority TEXT, access_credential TEXT, relay_url TEXT,
    CHECK (
    (access_authority IS NULL AND access_credential IS NULL AND relay_url IS NULL)
    OR (COALESCE(access_authority,'') <> '' AND COALESCE(access_credential,'') <> '' AND COALESCE(relay_url,'') <> '')
),
    PRIMARY KEY (task_id, id)
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_generated (
    remote_id TEXT PRIMARY KEY REFERENCES gateway_a2a_push(remote_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS gateway_a2a_push_attempts (
    remote_id TEXT PRIMARY KEY REFERENCES gateway_a2a_push_pending(remote_id) ON DELETE CASCADE,
    owner TEXT NOT NULL,
    expires INTEGER NOT NULL
);
