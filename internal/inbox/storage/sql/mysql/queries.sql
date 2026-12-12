-- name: EnsureNamespace :exec
INSERT INTO inbox_namespaces (namespace_key, namespace_id) VALUES (sqlc.arg(namespace_key), sqlc.arg(namespace_id))
ON DUPLICATE KEY UPDATE id = id;

-- name: LockNamespace :one
SELECT id FROM inbox_namespaces WHERE namespace_key = sqlc.arg(namespace_key) AND namespace_id = sqlc.arg(namespace_id) FOR UPDATE;

-- name: MatchMessage :one
SELECT CASE WHEN message_id = sqlc.arg(message_id) AND topic = sqlc.arg(topic) AND publisher_id = sqlc.arg(publisher_id)
    AND publisher_kind = sqlc.arg(publisher_kind) AND payload = sqlc.arg(payload) THEN 1 ELSE 0 END AS matches
FROM inbox_messages WHERE namespace = sqlc.arg(namespace) AND message_key = sqlc.arg(message_key);

-- name: InsertMessage :execrows
INSERT INTO inbox_messages (namespace, message_key, message_id, topic, publisher_id, publisher_kind, payload, traceparent)
SELECT CAST(sqlc.arg(namespace) AS SIGNED), sqlc.arg(message_key), sqlc.arg(message_id), sqlc.arg(topic), sqlc.arg(publisher_id), sqlc.arg(publisher_kind), sqlc.arg(payload), sqlc.arg(traceparent)
WHERE NOT EXISTS (SELECT 1 FROM inbox_messages AS existing WHERE existing.namespace = sqlc.arg(namespace) AND existing.message_key = sqlc.arg(message_key));

-- name: FanOut :exec
INSERT INTO inbox_deliveries (subscription_id, message_seq)
SELECT s.id, m.seq FROM inbox_subscriptions s JOIN inbox_messages m ON m.namespace = s.namespace
WHERE m.namespace = sqlc.arg(namespace) AND m.message_key = sqlc.arg(message_key) AND s.topic_key = sqlc.arg(topic_key) AND s.topic = sqlc.arg(topic);

-- name: FindSubscription :one
SELECT name, workload_id, topic FROM inbox_subscriptions WHERE namespace = sqlc.arg(namespace) AND name_key = sqlc.arg(name_key);

-- name: InsertSubscription :exec
INSERT INTO inbox_subscriptions (namespace, name_key, name, topic_key, topic, workload_id)
VALUES (sqlc.arg(namespace), sqlc.arg(name_key), sqlc.arg(name), sqlc.arg(topic_key), sqlc.arg(topic), sqlc.arg(workload_id));

-- name: LockSubscription :one
SELECT id, workload_id FROM inbox_subscriptions
WHERE namespace = (SELECT id FROM inbox_namespaces WHERE namespace_key = sqlc.arg(namespace_key) AND namespace_id = sqlc.arg(namespace_id))
  AND name_key = sqlc.arg(name_key) AND name = sqlc.arg(name) FOR UPDATE;

-- name: Clock :one
-- Elapsed UTC seconds stay unambiguous even when session wall time repeats.
SELECT CAST(UNIX_TIMESTAMP() * 1000000 + MICROSECOND(CURRENT_TIMESTAMP(6)) AS SIGNED) AS micros;

-- name: ProbeClaim :one
SELECT s.workload_id, CAST(CASE WHEN s.workload_id = sqlc.arg(workload_id) THEN
    EXISTS (
        SELECT 1 FROM inbox_deliveries d FORCE INDEX (inbox_claim_unleased)
        WHERE d.subscription_id = s.id AND d.state = 'pending' AND d.expires_seconds IS NULL
    ) OR EXISTS (
        SELECT 1 FROM inbox_deliveries d FORCE INDEX (inbox_claim_expired)
        WHERE d.subscription_id = s.id AND d.state = 'pending'
          AND (d.expires_seconds < CAST(UNIX_TIMESTAMP() AS SIGNED)
            OR (d.expires_seconds = CAST(UNIX_TIMESTAMP() AS SIGNED) AND d.expires_nanos <= MICROSECOND(CURRENT_TIMESTAMP(6)) * 1000))
    )
ELSE 0 END AS SIGNED) AS eligible
FROM inbox_subscriptions s JOIN inbox_namespaces n ON n.id = s.namespace
WHERE n.namespace_key = sqlc.arg(namespace_key) AND n.namespace_id = sqlc.arg(namespace_id)
  AND s.name_key = sqlc.arg(name_key) AND s.name = sqlc.arg(name);

-- name: Claim :one
-- Keep expiry selection off the message-order index, which can scan a live prefix.
SELECT d.id, m.message_id, m.publisher_id, m.publisher_kind, m.payload, m.traceparent
FROM (
    SELECT candidates.message_seq FROM (
        (SELECT ready.message_seq FROM inbox_deliveries ready FORCE INDEX (inbox_claim_unleased)
         WHERE ready.subscription_id = sqlc.arg(subscription_id) AND ready.state = 'pending'
           AND ready.expires_seconds IS NULL
         ORDER BY ready.message_seq LIMIT 1)
        UNION ALL
        SELECT MIN(expired.message_seq) AS message_seq FROM inbox_deliveries expired FORCE INDEX (inbox_claim_expired)
        WHERE expired.subscription_id = sqlc.arg(subscription_id) AND expired.state = 'pending'
          AND (expired.expires_seconds < CAST(sqlc.arg(now_seconds) AS SIGNED)
            OR (expired.expires_seconds = CAST(sqlc.arg(now_seconds) AS SIGNED)
              AND expired.expires_nanos <= CAST(sqlc.arg(now_nanos) AS SIGNED)))
    ) AS candidates
    WHERE candidates.message_seq IS NOT NULL
    ORDER BY candidates.message_seq LIMIT 1
) AS chosen
JOIN inbox_deliveries d ON d.subscription_id = sqlc.arg(subscription_id) AND d.message_seq = chosen.message_seq
JOIN inbox_messages m ON m.seq = chosen.message_seq;

-- name: WriteLease :exec
UPDATE inbox_deliveries SET token = sqlc.arg(token), expires_seconds = sqlc.arg(expires_seconds), expires_nanos = sqlc.arg(expires_nanos) WHERE id = sqlc.arg(id);

-- name: CurrentLease :one
SELECT expires_seconds, expires_nanos FROM inbox_deliveries
WHERE subscription_id = sqlc.arg(subscription_id) AND id = sqlc.arg(id) AND token = sqlc.arg(token) AND state = 'pending';

-- name: Settle :exec
UPDATE inbox_deliveries SET state = sqlc.arg(state), reason = sqlc.narg(reason), token = NULL, expires_seconds = NULL, expires_nanos = NULL
WHERE id = sqlc.arg(id);

-- name: SubscriptionPosition :one
SELECT s.id FROM inbox_subscriptions s JOIN inbox_namespaces n ON n.id = s.namespace
WHERE n.namespace_key = sqlc.arg(namespace_key) AND n.namespace_id = sqlc.arg(namespace_id) AND s.name = sqlc.arg(name);

-- name: SearchSubscriptions :many
SELECT s.name,
       CAST(CASE WHEN octet_length(s.topic) <= 1024 THEN s.topic END AS CHAR CHARACTER SET binary) AS topic,
       CAST(CASE WHEN octet_length(s.workload_id) <= 1024 THEN s.workload_id END AS CHAR CHARACTER SET binary) AS workload_id
FROM inbox_subscriptions s JOIN inbox_namespaces n ON n.id = s.namespace
WHERE n.namespace_key = sqlc.arg(namespace_key) AND n.namespace_id = sqlc.arg(namespace_id) AND s.id > CAST(sqlc.arg(after_id) AS SIGNED)
  AND (CAST(sqlc.arg(match_name) AS SIGNED) = 0 OR s.name = sqlc.arg(name))
  AND (CAST(sqlc.arg(match_topic) AS SIGNED) = 0 OR s.topic = sqlc.arg(topic))
ORDER BY s.id LIMIT ?;

-- name: DeliveryPosition :one
SELECT d.message_seq FROM inbox_deliveries d WHERE d.subscription_id = sqlc.arg(subscription_id) AND d.id = sqlc.arg(id);

-- name: SearchDeliveries :many
SELECT d.id, CAST(CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END AS CHAR CHARACTER SET binary) AS message_id,
       CAST(CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END AS CHAR CHARACTER SET binary) AS publisher_id, m.publisher_kind, d.state
FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
WHERE d.subscription_id = sqlc.arg(subscription_id)
  AND (d.message_seq > sqlc.arg(after_sequence) OR (d.message_seq = sqlc.arg(after_sequence) AND d.id > sqlc.arg(after_id)))
  AND (CAST(sqlc.arg(match_message_id) AS SIGNED) = 0 OR m.message_id = sqlc.arg(message_id))
  AND (CAST(sqlc.arg(match_state) AS SIGNED) = 0 OR CAST(d.state AS BINARY) = CAST(sqlc.arg(delivery_state) AS BINARY))
ORDER BY d.message_seq, d.id LIMIT ?;

-- name: GetDelivery :one
SELECT d.id, CAST(CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END AS CHAR CHARACTER SET binary) AS message_id,
       CAST(CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END AS CHAR CHARACTER SET binary) AS publisher_id, m.publisher_kind, d.state,
       CAST(substr(m.payload, 1, 16384) AS CHAR CHARACTER SET binary) AS payload_preview,
       CASE WHEN octet_length(m.payload) > 16384 THEN 1 ELSE 0 END AS payload_truncated,
       CAST(CASE WHEN octet_length(d.reason) <= 1024 THEN d.reason END AS CHAR CHARACTER SET binary) AS rejection_reason,
       CASE WHEN octet_length(d.reason) > 1024 THEN 1 ELSE 0 END AS rejection_reason_omitted
FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
WHERE d.subscription_id = sqlc.arg(subscription_id) AND d.id = sqlc.arg(id);

-- name: Publication :one
SELECT m.seq FROM inbox_messages m JOIN inbox_namespaces n ON n.id = m.namespace
WHERE n.namespace_key = sqlc.arg(namespace_key) AND n.namespace_id = sqlc.arg(namespace_id) AND m.message_key = sqlc.arg(message_key) AND m.message_id = sqlc.arg(message_id);

-- name: PublicationAnchor :one
SELECT d.id FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
JOIN inbox_subscriptions s ON s.id = d.subscription_id AND s.namespace = m.namespace WHERE d.message_seq = sqlc.arg(message_sequence) AND d.id = sqlc.arg(id);

-- name: PublicationPage :many
SELECT d.id, CAST(CASE WHEN octet_length(s.name) <= 1024 THEN s.name END AS CHAR CHARACTER SET binary) AS subscription_name, d.state
FROM inbox_deliveries d JOIN inbox_messages m ON m.seq = d.message_seq
JOIN inbox_subscriptions s ON s.id = d.subscription_id AND s.namespace = m.namespace WHERE d.message_seq = sqlc.arg(message_sequence) AND d.id > sqlc.arg(after_id)
ORDER BY d.id LIMIT ?;
