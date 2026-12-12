-- name: InsertMessage :one
INSERT INTO inbox_messages (namespace, message_id, topic, publisher_id, publisher_kind, payload)
VALUES (sqlc.arg(namespace), sqlc.arg(message_id), sqlc.arg(topic), sqlc.arg(publisher_id), sqlc.arg(publisher_kind), sqlc.arg(payload))
ON CONFLICT (namespace, message_id) DO NOTHING RETURNING sequence;

-- name: MatchMessage :one
SELECT EXISTS(SELECT 1 FROM inbox_messages WHERE namespace = sqlc.arg(namespace) AND message_id = sqlc.arg(message_id)
    AND topic = sqlc.arg(topic) AND publisher_id = sqlc.arg(publisher_id) AND publisher_kind = sqlc.arg(publisher_kind)
    AND payload = sqlc.arg(payload)) AS matches;

-- name: InsertTrace :exec
INSERT INTO inbox_publisher_traces (message, traceparent) VALUES (?, ?);

-- name: FanOut :exec
INSERT INTO inbox_deliveries (id, subscription, message)
SELECT lower(hex(randomblob(16))), id, CAST(sqlc.arg(message) AS INTEGER)
FROM inbox_subscriptions WHERE namespace = sqlc.arg(namespace) AND topic = sqlc.arg(topic);

-- name: InsertSubscription :execrows
INSERT INTO inbox_subscriptions (namespace, name, topic, workload_id) VALUES (?, ?, ?, ?)
ON CONFLICT (namespace, name) DO NOTHING;

-- name: FindSubscription :one
SELECT id, topic, workload_id FROM inbox_subscriptions WHERE namespace = ? AND name = ?;

-- name: ProbeClaim :one
SELECT s.workload_id, CAST(CASE
    WHEN s.workload_id <> sqlc.arg(workload_id) THEN 0
    WHEN EXISTS (SELECT 1 FROM inbox_deliveries AS d INDEXED BY inbox_claim_unleased
        WHERE d.subscription = s.id AND d.state = 'pending' AND d.expires_seconds IS NULL) THEN 1
    WHEN EXISTS (SELECT 1 FROM inbox_deliveries AS d INDEXED BY inbox_claim_expired
        WHERE d.subscription = s.id AND d.state = 'pending' AND d.expires_seconds IS NOT NULL
          AND (d.expires_seconds, d.expires_nanos) <=
              (sqlc.arg(now_seconds), sqlc.arg(now_nanos))) THEN 1
    ELSE 0 END AS INTEGER) AS eligible
FROM inbox_subscriptions AS s WHERE s.namespace = sqlc.arg(namespace) AND s.name = sqlc.arg(name);

-- name: Claim :one
WITH unleased AS (
    SELECT d.id, d.message FROM inbox_deliveries AS d INDEXED BY inbox_claim_unleased
    WHERE d.subscription = sqlc.arg(subscription) AND d.state = 'pending' AND d.expires_seconds IS NULL
    ORDER BY d.message LIMIT 1
), expired AS (
    SELECT d.id, d.message FROM inbox_deliveries AS d INDEXED BY inbox_claim_expired
    WHERE d.subscription = sqlc.arg(subscription) AND d.state = 'pending' AND d.expires_seconds IS NOT NULL
      AND (d.expires_seconds, d.expires_nanos) <=
          (sqlc.arg(now_seconds), sqlc.arg(now_nanos))
    ORDER BY d.message LIMIT 1
), winner AS (
    SELECT id, message FROM unleased
    UNION ALL
    SELECT id, message FROM expired
    ORDER BY message LIMIT 1
)
SELECT w.id, m.message_id, m.publisher_id, m.publisher_kind, m.payload,
       CAST(COALESCE(p.traceparent, '') AS TEXT) AS traceparent
FROM winner AS w CROSS JOIN inbox_messages AS m ON m.sequence = w.message
LEFT JOIN inbox_publisher_traces AS p ON p.message = m.sequence;

-- name: WriteLease :exec
UPDATE inbox_deliveries SET token = ?, expires_seconds = ?, expires_nanos = ? WHERE id = ?;

-- name: Settle :one
UPDATE inbox_deliveries SET
    state = CASE WHEN (expires_seconds, expires_nanos) > (CAST(sqlc.arg(now_seconds) AS INTEGER), CAST(sqlc.arg(now_nanos) AS INTEGER))
        THEN CAST(sqlc.arg(settled_state) AS TEXT) ELSE state END,
    reason = CASE WHEN (expires_seconds, expires_nanos) > (CAST(sqlc.arg(now_seconds) AS INTEGER), CAST(sqlc.arg(now_nanos) AS INTEGER))
        THEN CAST(sqlc.arg(settled_reason) AS TEXT) ELSE reason END,
    token = NULL, expires_seconds = NULL, expires_nanos = NULL
WHERE subscription = sqlc.arg(subscription) AND id = sqlc.arg(id) AND state = 'pending' AND token = sqlc.arg(token)
RETURNING state;

-- name: SubscriptionPosition :one
SELECT s.id FROM inbox_subscriptions s WHERE s.namespace = sqlc.arg(namespace) AND s.name = sqlc.arg(name);

-- name: SearchSubscriptions :many
SELECT s.name, CAST(CASE WHEN octet_length(s.topic) <= 1024 THEN s.topic END AS BLOB) AS topic, CAST(CASE WHEN octet_length(s.workload_id) <= 1024 THEN s.workload_id END AS BLOB) AS workload_id
FROM inbox_subscriptions s WHERE s.namespace = sqlc.arg(namespace) AND s.id > CAST(sqlc.arg(after_id) AS INTEGER)
  AND (CAST(sqlc.arg(match_name) AS INTEGER) = 0 OR s.name = sqlc.arg(name))
  AND (CAST(sqlc.arg(match_topic) AS INTEGER) = 0 OR s.topic = sqlc.arg(topic))
ORDER BY s.id LIMIT CAST(sqlc.arg(page_limit) AS INTEGER);

-- name: DeliveryPosition :one
SELECT d.message FROM inbox_deliveries d WHERE d.subscription = sqlc.arg(subscription) AND d.id = sqlc.arg(id);

-- name: SearchDeliveries :many
SELECT d.id, CAST(CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END AS BLOB) AS message_id,
       CAST(CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END AS BLOB) AS publisher_id, m.publisher_kind, d.state
FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message
WHERE d.subscription = sqlc.arg(subscription) AND (d.message, d.id) > (CAST(sqlc.arg(after_sequence) AS INTEGER), CAST(sqlc.arg(after_id) AS TEXT))
  AND (CAST(sqlc.arg(match_message_id) AS INTEGER) = 0 OR m.message_id = sqlc.arg(message_id))
  AND (CAST(sqlc.arg(match_state) AS INTEGER) = 0 OR d.state = sqlc.arg(delivery_state))
ORDER BY d.message, d.id LIMIT CAST(sqlc.arg(page_limit) AS INTEGER);

-- name: GetDelivery :one
SELECT d.id, CAST(CASE WHEN octet_length(m.message_id) <= 1024 THEN m.message_id END AS BLOB) AS message_id,
       CAST(CASE WHEN octet_length(m.publisher_id) <= 1024 THEN m.publisher_id END AS BLOB) AS publisher_id, m.publisher_kind, d.state,
       CAST(substr(m.payload, 1, 16384) AS BLOB) AS payload_preview,
       CASE WHEN octet_length(m.payload) > 16384 THEN 1 ELSE 0 END AS payload_truncated,
       CAST(CASE WHEN octet_length(d.reason) <= 1024 THEN d.reason END AS BLOB) AS rejection_reason,
       CASE WHEN octet_length(d.reason) > 1024 THEN 1 ELSE 0 END AS rejection_reason_omitted
FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message
WHERE d.subscription = sqlc.arg(subscription) AND d.id = sqlc.arg(id);

-- name: Publication :one
SELECT m.sequence FROM inbox_messages m WHERE m.namespace = sqlc.arg(namespace) AND m.message_id = sqlc.arg(message_id);

-- name: PublicationAnchor :one
SELECT d.id FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message
JOIN inbox_subscriptions s ON s.id = d.subscription AND s.namespace = m.namespace WHERE d.message = sqlc.arg(message_sequence) AND d.id = sqlc.arg(id);

-- name: PublicationPage :many
SELECT d.id, CAST(CASE WHEN octet_length(s.name) <= 1024 THEN s.name END AS BLOB) AS subscription_name, d.state
FROM inbox_deliveries d JOIN inbox_messages m ON m.sequence = d.message
JOIN inbox_subscriptions s ON s.id = d.subscription AND s.namespace = m.namespace WHERE d.message = sqlc.arg(message_sequence) AND d.id > sqlc.arg(after_id)
ORDER BY d.id LIMIT CAST(sqlc.arg(page_limit) AS INTEGER);
