CREATE TABLE IF NOT EXISTS gateway_upstreams (
    namespace VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, protocol VARBINARY(16) NOT NULL,
    endpoint LONGBLOB NOT NULL,
    PRIMARY KEY (namespace, id), UNIQUE (namespace, id, protocol),
    CHECK (protocol IN ('mcp', 'a2a'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_grants (
    namespace VARBINARY(256) NOT NULL, kind VARBINARY(16) NOT NULL,
    subject VARBINARY(256) NOT NULL, permission VARBINARY(128) NOT NULL,
    PRIMARY KEY (namespace, kind, subject, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_capability_names (
    namespace VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, family VARBINARY(16) NOT NULL,
    PRIMARY KEY (namespace, id), CHECK (family IN ('a2a', 'tool'))
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_capabilities (
    namespace VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, protocol VARBINARY(16) NOT NULL,
    upstream_id VARBINARY(128) NOT NULL, upstream_tool VARBINARY(128) NOT NULL,
    permission VARBINARY(128) NOT NULL, description LONGBLOB NOT NULL,
    PRIMARY KEY (namespace, id), CHECK (protocol = 'a2a'),
    FOREIGN KEY (namespace, id) REFERENCES gateway_capability_names(namespace, id),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol),
    INDEX gateway_a2a_grant (namespace, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_tool_revisions (
    namespace VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, public_revision VARBINARY(128) NOT NULL,
    upstream_id VARBINARY(128), protocol VARBINARY(16), upstream_tool VARBINARY(128) NOT NULL,
    command_id VARBINARY(128) NOT NULL, command_revision VARBINARY(128) NOT NULL,
    permission VARBINARY(128) NOT NULL, description LONGBLOB NOT NULL,
    input_schema LONGBLOB NOT NULL, output_schema LONGBLOB NOT NULL,
    PRIMARY KEY (namespace, id, public_revision),
    FOREIGN KEY (namespace, id) REFERENCES gateway_capability_names(namespace, id),
    FOREIGN KEY (namespace, upstream_id, protocol) REFERENCES gateway_upstreams(namespace, id, protocol),
    CHECK ((command_id <> '' AND upstream_id IS NULL AND protocol IS NULL)
        OR (command_id = '' AND upstream_id IS NOT NULL AND protocol IS NOT NULL AND protocol = 'mcp')),
    INDEX gateway_tool_revision_grant (namespace, permission)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_virtual_servers (
    namespace VARBINARY(256) NOT NULL, id VARBINARY(128) NOT NULL, PRIMARY KEY (namespace, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_publications (
    namespace VARBINARY(256) NOT NULL, server_id VARBINARY(128) NOT NULL, alias VARBINARY(128) NOT NULL,
    capability_id VARBINARY(128) NOT NULL, public_revision VARBINARY(128) NOT NULL,
    PRIMARY KEY (namespace, server_id, alias),
    FOREIGN KEY (namespace, server_id) REFERENCES gateway_virtual_servers(namespace, id),
    FOREIGN KEY (namespace, capability_id, public_revision) REFERENCES gateway_tool_revisions(namespace, id, public_revision),
    INDEX gateway_published_revision (namespace, capability_id, public_revision)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_cards (
    namespace VARBINARY(256) NOT NULL, upstream_id VARBINARY(128) NOT NULL, streaming SMALLINT NOT NULL, push SMALLINT NOT NULL,
    PRIMARY KEY (namespace, upstream_id),
    FOREIGN KEY (namespace, upstream_id) REFERENCES gateway_upstreams(namespace, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_tasks (
    id VARBINARY(128) PRIMARY KEY, upstream_task_hash BINARY(32) NOT NULL UNIQUE,
    namespace VARBINARY(256) NOT NULL, kind VARBINARY(16) NOT NULL, subject VARBINARY(256) NOT NULL,
    capability_id VARBINARY(128) NOT NULL, endpoint LONGBLOB NOT NULL, endpoint_key LONGBLOB NOT NULL,
    upstream_id LONGBLOB NOT NULL, context_id LONGBLOB NOT NULL,
    FOREIGN KEY (namespace, capability_id) REFERENCES gateway_capabilities(namespace, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS gateway_a2a_push (
    task_id VARBINARY(128) NOT NULL, id VARBINARY(128) NOT NULL, remote_id VARBINARY(128) NOT NULL UNIQUE,
    destination LONGBLOB NOT NULL, notification_token LONGBLOB NOT NULL,
    generated_key BINARY(32), credential VARBINARY(128) NOT NULL, credential_hash BINARY(32) UNIQUE,
    attempt_owner VARBINARY(128), expires BIGINT NOT NULL,
    access_authority VARCHAR(128), access_credential VARCHAR(128), relay_url VARCHAR(4096),
    CHECK ((access_authority IS NULL AND access_credential IS NULL AND relay_url IS NULL)
        OR (COALESCE(access_authority,'') <> '' AND COALESCE(access_credential,'') <> '' AND COALESCE(relay_url,'') <> '')),
    PRIMARY KEY (task_id, id), UNIQUE (task_id, generated_key),
    FOREIGN KEY (task_id) REFERENCES gateway_a2a_tasks(id),
    CHECK ((credential <> '' AND credential_hash IS NULL)
        OR (credential = '' AND credential_hash IS NOT NULL AND attempt_owner IS NULL))
) ENGINE=InnoDB;
