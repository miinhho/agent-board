CREATE TABLE IF NOT EXISTS gateway_upstreams (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, protocol VARCHAR(16) COLLATE "C" NOT NULL,
    endpoint TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, id), UNIQUE (tenant, id, protocol),
    CHECK (protocol IN ('mcp', 'a2a'))
);

CREATE TABLE IF NOT EXISTS gateway_grants (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, kind VARCHAR(16) COLLATE "C" NOT NULL,
    subject VARCHAR(256) COLLATE "C" NOT NULL, permission VARCHAR(128) COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, kind, subject, permission)
);

CREATE TABLE IF NOT EXISTS gateway_capability_names (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, family VARCHAR(16) COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, id), CHECK (family IN ('a2a', 'tool'))
);

CREATE TABLE IF NOT EXISTS gateway_capabilities (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, protocol VARCHAR(16) COLLATE "C" NOT NULL,
    upstream_id VARCHAR(128) COLLATE "C" NOT NULL, upstream_tool VARCHAR(128) COLLATE "C" NOT NULL,
    permission VARCHAR(128) COLLATE "C" NOT NULL, description BYTEA NOT NULL,
    PRIMARY KEY (tenant, id), CHECK (protocol = 'a2a'),
    FOREIGN KEY (tenant, id) REFERENCES gateway_capability_names(tenant, id),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol)
);

CREATE TABLE IF NOT EXISTS gateway_tool_revisions (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, public_revision VARCHAR(128) COLLATE "C" NOT NULL,
    upstream_id VARCHAR(128) COLLATE "C", protocol VARCHAR(16) COLLATE "C", upstream_tool VARCHAR(128) COLLATE "C" NOT NULL,
    command_id VARCHAR(128) COLLATE "C" NOT NULL, command_revision VARCHAR(128) COLLATE "C" NOT NULL,
    permission VARCHAR(128) COLLATE "C" NOT NULL, description BYTEA NOT NULL,
    input_schema TEXT COLLATE "C" NOT NULL, output_schema TEXT COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, id, public_revision),
    FOREIGN KEY (tenant, id) REFERENCES gateway_capability_names(tenant, id),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol IS NOT NULL AND protocol = 'mcp'))
);

CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, PRIMARY KEY (tenant, id)
);

CREATE TABLE IF NOT EXISTS gateway_publications (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, server_id VARCHAR(128) COLLATE "C" NOT NULL, alias VARCHAR(128) COLLATE "C" NOT NULL,
    capability_id VARCHAR(128) COLLATE "C" NOT NULL, public_revision VARCHAR(128) COLLATE "C" NOT NULL,
    PRIMARY KEY (tenant, server_id, alias),
    FOREIGN KEY (tenant, server_id) REFERENCES gateway_virtual_servers(tenant, id),
    FOREIGN KEY (tenant, capability_id, public_revision) REFERENCES gateway_tool_revisions(tenant, id, public_revision)
);

CREATE TABLE IF NOT EXISTS gateway_a2a_cards (
    tenant VARCHAR(256) COLLATE "C" NOT NULL, upstream_id VARCHAR(128) COLLATE "C" NOT NULL, streaming SMALLINT NOT NULL, push SMALLINT NOT NULL,
    PRIMARY KEY (tenant, upstream_id),
    FOREIGN KEY (tenant, upstream_id) REFERENCES gateway_upstreams(tenant, id)
);

CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id VARCHAR(128) COLLATE "C" PRIMARY KEY, namespace_hash BYTEA NOT NULL UNIQUE,
    tenant VARCHAR(256) COLLATE "C" NOT NULL, kind VARCHAR(16) COLLATE "C" NOT NULL, subject VARCHAR(256) COLLATE "C" NOT NULL,
    capability_id VARCHAR(128) COLLATE "C" NOT NULL, endpoint TEXT COLLATE "C" NOT NULL, endpoint_key TEXT COLLATE "C" NOT NULL,
    upstream_id BYTEA NOT NULL, context_id BYTEA NOT NULL,
    FOREIGN KEY (tenant, capability_id) REFERENCES gateway_capabilities(tenant, id)
);

CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id VARCHAR(128) COLLATE "C" NOT NULL, id VARCHAR(128) COLLATE "C" NOT NULL, remote_id VARCHAR(128) COLLATE "C" NOT NULL UNIQUE,
    destination TEXT COLLATE "C" NOT NULL, notification_token TEXT COLLATE "C" NOT NULL,
    generated_key BYTEA, credential VARCHAR(128) COLLATE "C" NOT NULL, credential_hash BYTEA UNIQUE,
    attempt_owner VARCHAR(128) COLLATE "C", expires BIGINT NOT NULL,
    PRIMARY KEY (task_id, id), UNIQUE (task_id, generated_key),
    FOREIGN KEY (task_id) REFERENCES gateway_a2a_tasks(id),
    CHECK ((credential <> '' AND credential_hash IS NULL)
        OR (credential = '' AND credential_hash IS NOT NULL AND attempt_owner IS NULL))
);

CREATE INDEX IF NOT EXISTS gateway_a2a_grant ON gateway_capabilities(tenant, permission);
CREATE INDEX IF NOT EXISTS gateway_tool_revision_grant ON gateway_tool_revisions(tenant, permission);
CREATE INDEX IF NOT EXISTS gateway_published_revision ON gateway_publications(tenant, capability_id, public_revision);
