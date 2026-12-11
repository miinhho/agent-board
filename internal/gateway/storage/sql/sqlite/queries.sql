-- name: ListUpstreams :many
SELECT id,protocol,endpoint FROM gateway_upstreams WHERE namespace=sqlc.arg(namespace) ORDER BY id;

-- name: ListCapabilities :many
SELECT c.id,COALESCE(c.upstream_id,'') AS upstream_id,COALESCE(c.protocol,'') AS protocol,c.upstream_tool,c.permission,c.description,c.command_id,c.command_revision,c.public_revision,c.input_schema,c.output_schema
FROM gateway_grants g JOIN (
  SELECT namespace,id,upstream_id,protocol,upstream_tool,permission,description,command_id,command_revision,public_revision,input_schema,output_schema FROM gateway_tool_revisions
  UNION ALL SELECT namespace,id,upstream_id,protocol,upstream_tool,permission,description,'','','','','' FROM gateway_capabilities
) c ON c.namespace=g.namespace AND c.permission=g.permission
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) ORDER BY c.id,c.public_revision;

-- name: ListVirtualServers :many
SELECT DISTINCT b.server_id
FROM gateway_grants g
JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission
JOIN gateway_publications b ON b.namespace=c.namespace AND b.capability_id=c.id AND b.public_revision=c.public_revision
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) ORDER BY b.server_id;

-- name: DiscoverVirtualServers :many
SELECT DISTINCT b.server_id,c.id AS capability_id,c.public_revision,c.command_id,c.command_revision
FROM gateway_grants g
JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission
JOIN gateway_publications b ON b.namespace=c.namespace AND b.capability_id=c.id AND b.public_revision=c.public_revision
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) ORDER BY b.server_id;

-- name: CheckVirtualServer :one
SELECT 1 FROM gateway_virtual_servers WHERE namespace=sqlc.arg(namespace) AND id=sqlc.arg(id);

-- name: ListTools :many
SELECT b.alias,c.id AS capability_id,c.public_revision,c.input_schema,c.output_schema,c.description,c.upstream_tool,COALESCE(u.endpoint,'') AS endpoint,c.command_id,c.command_revision
FROM gateway_grants g
JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission
JOIN gateway_publications b ON b.namespace=c.namespace AND b.capability_id=c.id AND b.public_revision=c.public_revision
LEFT JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) AND b.server_id=sqlc.arg(server_id) ORDER BY b.alias;

-- name: ResolveTool :one
SELECT b.alias,c.id AS capability_id,c.public_revision,c.input_schema,c.output_schema,c.description,c.upstream_tool,COALESCE(u.endpoint,'') AS endpoint,c.command_id,c.command_revision
FROM gateway_grants g
JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission
JOIN gateway_publications b ON b.namespace=c.namespace AND b.capability_id=c.id AND b.public_revision=c.public_revision
LEFT JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) AND b.server_id=sqlc.arg(server_id) AND b.alias=sqlc.arg(alias);

-- name: ResolveRevision :one
SELECT c.id AS capability_id,c.public_revision,c.input_schema,c.output_schema,c.description,c.upstream_tool,COALESCE(u.endpoint,'') AS endpoint,c.command_id,c.command_revision
FROM gateway_grants g JOIN gateway_tool_revisions c ON c.namespace=g.namespace AND c.permission=g.permission
LEFT JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
WHERE g.namespace=sqlc.arg(namespace) AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) AND c.id=sqlc.arg(id) AND c.public_revision=sqlc.arg(public_revision);

-- name: GetManagedCommandTarget :one
SELECT command_id,command_revision FROM gateway_tool_revisions WHERE namespace=sqlc.arg(namespace) AND id=sqlc.arg(id) AND public_revision=sqlc.arg(public_revision) AND command_id<>'';

-- name: ResolveA2A :one
SELECT u.id AS upstream_id,u.endpoint
FROM gateway_capabilities c
JOIN gateway_grants g ON g.namespace=c.namespace AND g.permission=c.permission
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
WHERE c.namespace=sqlc.arg(namespace) AND c.id=sqlc.arg(capability_id) AND c.protocol='a2a' AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject);

-- name: InspectA2A :one
SELECT u.id AS upstream_id,u.endpoint FROM gateway_capabilities c
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.protocol='a2a'
WHERE c.namespace=sqlc.arg(namespace) AND c.id=sqlc.arg(id) AND c.protocol='a2a';

-- name: ResolveA2ATask :one
SELECT t.endpoint,t.upstream_id,t.context_id,u.id AS registry_upstream_id
FROM gateway_a2a_tasks t
JOIN gateway_capabilities c ON c.namespace=t.namespace AND c.id=t.capability_id AND c.protocol='a2a'
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.endpoint=t.endpoint
JOIN gateway_grants g ON g.namespace=t.namespace AND g.kind=t.kind AND g.subject=t.subject AND g.permission=c.permission
WHERE t.id=sqlc.arg(id) AND t.namespace=sqlc.arg(namespace) AND t.kind=sqlc.arg(kind) AND t.subject=sqlc.arg(subject) AND t.capability_id=sqlc.arg(capability_id);

-- name: A2AFeatures :one
SELECT CAST(COALESCE(card.streaming,1) AS INTEGER) AS streaming,
       CAST(COALESCE(card.push,1) AS INTEGER) AS push
FROM gateway_capabilities c
JOIN gateway_grants g ON g.namespace=c.namespace AND g.permission=c.permission
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
LEFT JOIN gateway_a2a_cards card ON card.namespace=c.namespace AND card.upstream_id=u.id
WHERE c.namespace=sqlc.arg(namespace) AND c.id=sqlc.arg(capability_id) AND c.protocol='a2a' AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) AND u.endpoint=sqlc.arg(endpoint);

-- name: ResolvePushDelivery :one
SELECT t.namespace,t.kind,t.subject,t.capability_id,t.id AS task_id,b.id,b.remote_id,b.destination,b.notification_token,t.endpoint,t.upstream_id,t.context_id,u.id AS registry_upstream_id,COALESCE(b.access_authority,'') AS access_authority,COALESCE(b.access_credential,'') AS access_credential,COALESCE(b.relay_url,'') AS relay_url
FROM gateway_a2a_push b JOIN gateway_a2a_tasks t ON t.id=b.task_id
JOIN gateway_capabilities c ON c.namespace=t.namespace AND c.id=t.capability_id AND c.protocol='a2a'
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.endpoint=t.endpoint
JOIN gateway_grants g ON g.namespace=t.namespace AND g.kind=t.kind AND g.subject=t.subject AND g.permission=c.permission
WHERE b.credential_hash=sqlc.arg(credential_hash);

-- name: ListGrants :many
SELECT kind,subject,permission FROM gateway_grants WHERE namespace=sqlc.arg(namespace) ORDER BY kind,subject,permission;

-- name: ListManagedVirtualServers :many
SELECT id FROM gateway_virtual_servers WHERE namespace=sqlc.arg(namespace) ORDER BY id;

-- name: ReadPublication :many
SELECT b.alias,b.capability_id,b.public_revision
FROM gateway_virtual_servers v LEFT JOIN gateway_publications b ON b.namespace=v.namespace AND b.server_id=v.id
WHERE v.namespace=sqlc.arg(namespace) AND v.id=sqlc.arg(id);

-- name: ListManagedMcpTargets :many
SELECT id,public_revision,COALESCE(upstream_id,'') AS upstream_id,upstream_tool,command_id,command_revision
FROM gateway_tool_revisions WHERE namespace=sqlc.arg(namespace) ORDER BY id,public_revision;

-- name: ListManagedMcpUpstreamUses :many
WITH upstream AS (
    SELECT u.namespace,u.id,u.protocol FROM gateway_upstreams u WHERE u.namespace=sqlc.arg(namespace) AND u.id=sqlc.arg(upstream_id) AND u.protocol='mcp'
), page AS (
    SELECT r.id,r.public_revision,r.upstream_tool,COALESCE(b.server_id,'') AS server_id,COALESCE(b.alias,'') AS alias
    FROM upstream u JOIN gateway_tool_revisions r ON r.namespace=u.namespace AND r.upstream_id=u.id AND r.protocol=u.protocol
    LEFT JOIN gateway_publications b ON b.namespace=r.namespace AND b.capability_id=r.id AND b.public_revision=r.public_revision
    WHERE (r.id,r.public_revision,r.upstream_tool,COALESCE(b.server_id,''),COALESCE(b.alias,'')) > (sqlc.arg(after_capability),sqlc.arg(after_revision),sqlc.arg(after_tool),sqlc.arg(after_server),sqlc.arg(after_alias))
    ORDER BY r.id,r.public_revision,r.upstream_tool,server_id,alias LIMIT sqlc.arg(page_limit)
)
SELECT COALESCE(p.id,'') AS capability_id,COALESCE(p.public_revision,'') AS public_revision,COALESCE(p.upstream_tool,'') AS upstream_tool,
       COALESCE(p.server_id,'') AS server_id,COALESCE(p.alias,'') AS alias
FROM upstream u LEFT JOIN page p ON 1=1
ORDER BY p.id,p.public_revision,p.upstream_tool,p.server_id,p.alias;

-- name: ReadBindingGrants :many
WITH source AS (
    SELECT v.namespace,r.permission FROM gateway_virtual_servers v
    LEFT JOIN gateway_publications b ON b.namespace=v.namespace AND b.server_id=v.id AND b.alias=sqlc.arg(alias)
    LEFT JOIN gateway_tool_revisions r ON r.namespace=b.namespace AND r.id=b.capability_id AND r.public_revision=b.public_revision
        AND b.capability_id=sqlc.arg(capability_id) AND b.public_revision=sqlc.arg(public_revision)
    WHERE v.namespace=sqlc.arg(namespace) AND v.id=sqlc.arg(publication_id)
), page AS (
    SELECT g.kind,g.subject FROM source s
    JOIN gateway_grants g ON g.namespace=s.namespace AND g.permission=s.permission
    WHERE g.permission=COALESCE(NULLIF(sqlc.arg(after_permission),''),g.permission)
      AND (g.kind>sqlc.arg(after_kind) OR (g.kind=sqlc.arg(after_kind) AND g.subject>sqlc.arg(after_subject)))
    ORDER BY g.kind,g.subject LIMIT sqlc.arg(page_limit)
)
SELECT s.permission,p.kind,p.subject FROM source s LEFT JOIN page p ON 1=1 ORDER BY p.kind,p.subject;

-- name: ReadCommandGrants :many
WITH source AS (
    SELECT r.namespace,r.permission FROM gateway_tool_revisions r WHERE r.namespace=sqlc.arg(namespace) AND r.id=sqlc.arg(capability_id) AND r.public_revision=sqlc.arg(public_revision) AND r.command_id<>''
), page AS (
    SELECT g.kind,g.subject FROM source s
    JOIN gateway_grants g ON g.namespace=s.namespace AND g.permission=s.permission
    WHERE g.permission=COALESCE(NULLIF(sqlc.arg(after_permission),''),g.permission)
      AND (g.kind>sqlc.arg(after_kind) OR (g.kind=sqlc.arg(after_kind) AND g.subject>sqlc.arg(after_subject)))
    ORDER BY g.kind,g.subject LIMIT sqlc.arg(page_limit)
)
SELECT s.permission,p.kind,p.subject FROM source s LEFT JOIN page p ON 1=1 ORDER BY p.kind,p.subject;

-- name: ReadA2AGrants :many
WITH source AS (
    SELECT c.namespace,c.permission FROM gateway_capabilities c
    JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id AND u.protocol='a2a'
    WHERE c.namespace=sqlc.arg(namespace) AND c.id=sqlc.arg(capability_id) AND c.protocol='a2a'
), page AS (
    SELECT g.kind,g.subject FROM source s
    JOIN gateway_grants g ON g.namespace=s.namespace AND g.permission=s.permission
    WHERE g.permission=COALESCE(NULLIF(sqlc.arg(after_permission),''),g.permission)
      AND (g.kind>sqlc.arg(after_kind) OR (g.kind=sqlc.arg(after_kind) AND g.subject>sqlc.arg(after_subject)))
    ORDER BY g.kind,g.subject LIMIT sqlc.arg(page_limit)
)
SELECT s.permission,p.kind,p.subject FROM source s LEFT JOIN page p ON 1=1 ORDER BY p.kind,p.subject;

-- name: InsertCard :exec
INSERT INTO gateway_a2a_cards(namespace,upstream_id,streaming,push) VALUES (sqlc.arg(namespace),sqlc.arg(upstream_id),sqlc.arg(streaming),sqlc.arg(push));

-- name: DeleteGrant :exec
DELETE FROM gateway_grants WHERE namespace=sqlc.arg(namespace) AND kind=sqlc.arg(kind) AND subject=sqlc.arg(subject) AND permission=sqlc.arg(permission);

-- name: DeletePublication :exec
DELETE FROM gateway_publications WHERE namespace=sqlc.arg(namespace) AND server_id=sqlc.arg(server_id);

-- name: BindVirtualTool :execresult
INSERT INTO gateway_publications(namespace,server_id,alias,capability_id,public_revision)
SELECT r.namespace,sqlc.arg(server_id),sqlc.arg(alias),r.id,r.public_revision FROM gateway_tool_revisions r WHERE r.namespace=sqlc.arg(namespace) AND r.id=sqlc.arg(capability_id) AND r.public_revision=sqlc.arg(public_revision)
  AND (sqlc.arg(allow_commands) OR command_id='');

-- name: UpsertUpstream :execresult
INSERT INTO gateway_upstreams(namespace,id,protocol,endpoint) VALUES (sqlc.arg(namespace),sqlc.arg(id),sqlc.arg(protocol),sqlc.arg(endpoint))
ON CONFLICT(namespace,id) DO UPDATE SET endpoint=excluded.endpoint WHERE protocol=excluded.protocol;

-- name: UpsertAgent :execresult
-- sqlc does not rewrite nested INSERT filters; reuse the namespace and ID bindings.
INSERT INTO gateway_capabilities(namespace,id,upstream_id,protocol,upstream_tool,permission,description)
SELECT sqlc.arg(namespace),sqlc.arg(id),sqlc.arg(upstream_id),sqlc.arg(protocol),sqlc.arg(upstream_tool),sqlc.arg(permission),sqlc.arg(description)
WHERE NOT EXISTS (SELECT 1 FROM gateway_tool_revisions WHERE namespace=?1 AND id=?2)
ON CONFLICT(namespace,id) DO UPDATE SET permission=excluded.permission,description=excluded.description
WHERE upstream_id=excluded.upstream_id AND protocol=excluded.protocol AND upstream_tool=excluded.upstream_tool;

-- name: UpsertTool :execresult
-- Reuse the namespace and ID bindings as in UpsertAgent.
INSERT INTO gateway_tool_revisions(namespace,id,public_revision,upstream_id,protocol,upstream_tool,command_id,command_revision,permission,description,input_schema,output_schema)
SELECT sqlc.arg(namespace),sqlc.arg(id),sqlc.arg(public_revision),NULLIF(sqlc.arg(upstream_id),''),NULLIF(sqlc.arg(protocol),''),sqlc.arg(upstream_tool),sqlc.arg(command_id),sqlc.arg(command_revision),sqlc.arg(permission),sqlc.arg(description),sqlc.arg(input_schema),sqlc.arg(output_schema)
WHERE NOT EXISTS (SELECT 1 FROM gateway_capabilities WHERE namespace=?1 AND id=?2)
ON CONFLICT(namespace,id,public_revision) DO UPDATE SET description=excluded.description,permission=excluded.permission
WHERE upstream_id IS excluded.upstream_id AND protocol IS excluded.protocol AND upstream_tool=excluded.upstream_tool
  AND command_id=excluded.command_id AND command_revision=excluded.command_revision
  AND input_schema=excluded.input_schema AND output_schema=excluded.output_schema
  AND (public_revision='' OR (permission=excluded.permission AND description=excluded.description));

-- name: InsertGrant :exec
INSERT INTO gateway_grants(namespace,kind,subject,permission) VALUES (sqlc.arg(namespace),sqlc.arg(kind),sqlc.arg(subject),sqlc.arg(permission)) ON CONFLICT DO NOTHING;

-- name: EnsureVirtualServer :execresult
INSERT INTO gateway_virtual_servers(namespace,id) VALUES (sqlc.arg(namespace),sqlc.arg(id)) ON CONFLICT DO NOTHING;

-- name: BindA2ATask :one
INSERT INTO gateway_a2a_tasks(id,namespace,kind,subject,capability_id,endpoint,endpoint_key,upstream_id,context_id)
SELECT sqlc.arg(id),c.namespace,g.kind,g.subject,c.id,u.endpoint,sqlc.arg(endpoint_key),sqlc.arg(upstream_id),sqlc.arg(context_id)
FROM gateway_capabilities c
JOIN gateway_grants g ON g.namespace=c.namespace AND g.permission=c.permission
JOIN gateway_upstreams u ON u.namespace=c.namespace AND u.id=c.upstream_id
WHERE c.namespace=sqlc.arg(namespace) AND c.id=sqlc.arg(capability_id) AND c.protocol='a2a' AND g.kind=sqlc.arg(kind) AND g.subject=sqlc.arg(subject) AND u.endpoint=sqlc.arg(endpoint)
ON CONFLICT(endpoint_key,upstream_id) DO UPDATE SET id=gateway_a2a_tasks.id
WHERE namespace=excluded.namespace AND kind=excluded.kind AND subject=excluded.subject
  AND capability_id=excluded.capability_id AND endpoint=excluded.endpoint AND context_id=excluded.context_id
RETURNING id;

-- name: FindGeneratedPushID :one
SELECT p.id FROM gateway_a2a_push_pending p WHERE p.task_id=sqlc.arg(task_id) AND p.generated_id=1 AND p.destination=sqlc.arg(destination) AND p.notification_token=sqlc.arg(notification_token)
UNION ALL SELECT b.id FROM gateway_a2a_push b JOIN gateway_a2a_push_generated g ON g.remote_id=b.remote_id
WHERE b.task_id=sqlc.arg(task_id) AND b.destination=sqlc.arg(destination) AND b.notification_token=sqlc.arg(notification_token);

-- name: GetPushReservation :one
SELECT b.id,b.remote_id,b.destination,b.notification_token,COALESCE(b.access_authority,'') AS access_authority,COALESCE(b.access_credential,'') AS access_credential,COALESCE(b.relay_url,'') AS relay_url,'' AS credential FROM gateway_a2a_push b WHERE b.task_id=sqlc.arg(task_id) AND b.id=sqlc.arg(id)
UNION ALL SELECT p.id,p.remote_id,p.destination,p.notification_token,COALESCE(p.access_authority,''),COALESCE(p.access_credential,''),COALESCE(p.relay_url,''),p.credential FROM gateway_a2a_push_pending p WHERE p.task_id=sqlc.arg(task_id) AND p.id=sqlc.arg(id);

-- name: InsertPushPending :exec
INSERT INTO gateway_a2a_push_pending(task_id,id,remote_id,credential,destination,notification_token,generated_id,access_authority,access_credential,relay_url)
VALUES (sqlc.arg(task_id),sqlc.arg(id),sqlc.arg(remote_id),sqlc.arg(credential),sqlc.arg(destination),sqlc.arg(notification_token),sqlc.arg(generated_id),NULLIF(sqlc.arg(access_authority),''),NULLIF(sqlc.arg(access_credential),''),NULLIF(sqlc.arg(relay_url),''));

-- name: ClaimPushAttempt :one
INSERT INTO gateway_a2a_push_attempts(remote_id,owner,expires) VALUES (sqlc.arg(remote_id),sqlc.arg(owner),sqlc.arg(expires))
ON CONFLICT(remote_id) DO UPDATE SET owner=excluded.owner,expires=excluded.expires
WHERE expires<=CAST(unixepoch('subsec')*1000 AS INTEGER) RETURNING owner;

-- name: ReleasePushAttempt :execresult
DELETE FROM gateway_a2a_push_attempts WHERE remote_id=sqlc.arg(remote_id) AND owner=sqlc.arg(owner);

-- name: ActivatePushPending :exec
INSERT INTO gateway_a2a_push(task_id,id,remote_id,credential_hash,destination,notification_token,access_authority,access_credential,relay_url)
SELECT p.task_id,p.id,p.remote_id,sqlc.arg(credential_hash),p.destination,p.notification_token,p.access_authority,p.access_credential,p.relay_url FROM gateway_a2a_push_pending p WHERE p.task_id=sqlc.arg(task_id) AND p.remote_id=sqlc.arg(remote_id);

-- name: TrackGeneratedPush :exec
INSERT INTO gateway_a2a_push_generated(remote_id) SELECT p.remote_id FROM gateway_a2a_push_pending p WHERE p.remote_id=sqlc.arg(remote_id) AND p.generated_id=1;

-- name: DeletePushPending :execresult
DELETE FROM gateway_a2a_push_pending WHERE task_id=sqlc.arg(task_id) AND remote_id=sqlc.arg(remote_id);

-- name: ListColdPush :many
SELECT t.endpoint,t.upstream_id,b.task_id,b.id,b.remote_id,b.access_authority,b.access_credential
FROM gateway_a2a_push_pending b LEFT JOIN gateway_a2a_tasks t ON t.id=b.task_id WHERE b.access_authority IS NOT NULL ORDER BY b.task_id,b.id;

-- name: GetColdPush :one
SELECT t.endpoint,t.upstream_id,b.task_id,b.id,b.remote_id,b.access_authority,b.access_credential
FROM gateway_a2a_push_pending b LEFT JOIN gateway_a2a_tasks t ON t.id=b.task_id WHERE b.access_authority IS NOT NULL AND b.task_id=sqlc.arg(task_id) AND b.id=sqlc.arg(id);

-- name: HasColdPushOrphans :one
SELECT EXISTS (SELECT 1 FROM gateway_a2a_push_pending b
WHERE b.access_authority IS NOT NULL AND NOT EXISTS (SELECT 1 FROM gateway_a2a_tasks t WHERE t.id=b.task_id)) AS orphan;

-- name: DeleteColdPush :execresult
DELETE FROM gateway_a2a_push_pending WHERE task_id=sqlc.arg(task_id) AND id=sqlc.arg(id) AND remote_id=sqlc.arg(remote_id);

-- name: GetPushBinding :one
SELECT id,remote_id,destination,notification_token,COALESCE(access_authority,'') AS access_authority,COALESCE(access_credential,'') AS access_credential,COALESCE(relay_url,'') AS relay_url FROM gateway_a2a_push WHERE task_id=sqlc.arg(task_id) AND id=sqlc.arg(id);

-- name: ListPushBindings :many
SELECT id,remote_id,destination,notification_token,COALESCE(access_authority,'') AS access_authority,COALESCE(access_credential,'') AS access_credential,COALESCE(relay_url,'') AS relay_url FROM gateway_a2a_push WHERE task_id=sqlc.arg(task_id) AND id>sqlc.arg(after_id)
AND (access_authority IS NOT NULL)=CAST(sqlc.arg(access_bound) AS INTEGER) ORDER BY id LIMIT sqlc.arg(page_limit);

-- name: RemovePushBinding :exec
DELETE FROM gateway_a2a_push WHERE task_id=sqlc.arg(task_id) AND remote_id=sqlc.arg(remote_id);
