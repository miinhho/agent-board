CREATE TABLE IF NOT EXISTS gateway_upstreams (
    tenant VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, protocol VARBINARY(16) NOT NULL,
    endpoint LONGBLOB NOT NULL,
    PRIMARY KEY (tenant, id), UNIQUE (tenant, id, protocol),
    CHECK (protocol IN ('mcp', 'a2a'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_grants (
    tenant VARBINARY(256) NOT NULL, kind VARBINARY(16) NOT NULL,
    subject VARBINARY(256) NOT NULL, permission VARBINARY(128) NOT NULL,
    PRIMARY KEY (tenant, kind, subject, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_capability_names (
    tenant VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, family VARBINARY(16) NOT NULL,
    PRIMARY KEY (tenant, id), CHECK (family IN ('a2a', 'tool'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_capabilities (
    tenant VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, protocol VARBINARY(16) NOT NULL,
    upstream_id VARBINARY(128) NOT NULL, upstream_tool VARBINARY(128) NOT NULL,
    permission VARBINARY(128) NOT NULL, description LONGBLOB NOT NULL,
    PRIMARY KEY (tenant, id), CHECK (protocol = 'a2a'),
    FOREIGN KEY (tenant, id) REFERENCES gateway_capability_names(tenant, id),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol),
    INDEX gateway_a2a_grant (tenant, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_tool_revisions (
    tenant VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, public_revision VARBINARY(128) NOT NULL,
    upstream_id VARBINARY(128), protocol VARBINARY(16), upstream_tool VARBINARY(128) NOT NULL,
    command_id VARBINARY(128) NOT NULL, command_revision VARBINARY(128) NOT NULL,
    permission VARBINARY(128) NOT NULL, description LONGBLOB NOT NULL,
    input_schema LONGBLOB NOT NULL, output_schema LONGBLOB NOT NULL,
    PRIMARY KEY (tenant, id, public_revision),
    FOREIGN KEY (tenant, id) REFERENCES gateway_capability_names(tenant, id),
    FOREIGN KEY (tenant, upstream_id, protocol) REFERENCES gateway_upstreams(tenant, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol IS NOT NULL AND protocol = 'mcp')),
    INDEX gateway_tool_revision_grant (tenant, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    tenant VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, PRIMARY KEY (tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_publications (
    tenant VARBINARY(256) NOT NULL, server_id VARBINARY(128) NOT NULL, alias VARBINARY(128) NOT NULL,
    capability_id VARBINARY(128) NOT NULL, public_revision VARBINARY(128) NOT NULL,
    PRIMARY KEY (tenant, server_id, alias),
    FOREIGN KEY (tenant, server_id) REFERENCES gateway_virtual_servers(tenant, id),
    FOREIGN KEY (tenant, capability_id, public_revision) REFERENCES gateway_tool_revisions(tenant, id, public_revision),
    INDEX gateway_published_revision (tenant, capability_id, public_revision)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_cards (
    tenant VARBINARY(256) NOT NULL, upstream_id VARBINARY(128) NOT NULL, streaming SMALLINT NOT NULL, push SMALLINT NOT NULL,
    PRIMARY KEY (tenant, upstream_id),
    FOREIGN KEY (tenant, upstream_id) REFERENCES gateway_upstreams(tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id VARBINARY(128) PRIMARY KEY, namespace_hash BINARY(32) NOT NULL UNIQUE,
    tenant VARBINARY(256) NOT NULL, kind VARBINARY(16) NOT NULL, subject VARBINARY(256) NOT NULL,
    capability_id VARBINARY(128) NOT NULL, endpoint LONGBLOB NOT NULL, endpoint_key LONGBLOB NOT NULL,
    upstream_id LONGBLOB NOT NULL, context_id LONGBLOB NOT NULL,
    FOREIGN KEY (tenant, capability_id) REFERENCES gateway_capabilities(tenant, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id VARBINARY(128) NOT NULL, id VARBINARY(128) NOT NULL, remote_id VARBINARY(128) NOT NULL UNIQUE,
    destination LONGBLOB NOT NULL, notification_token LONGBLOB NOT NULL,
    generated_key BINARY(32), credential VARBINARY(128) NOT NULL, credential_hash BINARY(32) UNIQUE,
    attempt_owner VARBINARY(128), expires BIGINT NOT NULL,
    PRIMARY KEY (task_id, id), UNIQUE (task_id, generated_key),
    FOREIGN KEY (task_id) REFERENCES gateway_a2a_tasks(id),
    CHECK ((credential <> '' AND credential_hash IS NULL)
        OR (credential = '' AND credential_hash IS NOT NULL AND attempt_owner IS NULL))
) ENGINE=InnoDB;
