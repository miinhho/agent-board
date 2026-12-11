CREATE TABLE IF NOT EXISTS inbox_messages (
    sequence        INTEGER PRIMARY KEY,
    namespace       TEXT NOT NULL,
    message_id      TEXT NOT NULL,
    topic           TEXT NOT NULL,
    publisher_id    TEXT NOT NULL,
    publisher_kind  TEXT NOT NULL,
    payload         BLOB NOT NULL,
    UNIQUE (namespace, message_id)
) STRICT;
CREATE TABLE IF NOT EXISTS inbox_subscriptions (
    id              INTEGER PRIMARY KEY,
    namespace       TEXT NOT NULL,
    name            TEXT NOT NULL,
    topic           TEXT NOT NULL,
    workload_id     TEXT NOT NULL,
    UNIQUE (namespace, name)
) STRICT;
CREATE INDEX IF NOT EXISTS inbox_subscription_topic ON inbox_subscriptions (namespace, topic);
CREATE TABLE IF NOT EXISTS inbox_deliveries (
    id              TEXT PRIMARY KEY NOT NULL,
    subscription    INTEGER NOT NULL REFERENCES inbox_subscriptions(id),
    message         INTEGER NOT NULL REFERENCES inbox_messages(sequence),
    state           TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'acked', 'rejected')),
    token           TEXT,
    expires_seconds INTEGER,
    expires_nanos   INTEGER,
    reason          TEXT
) STRICT;
CREATE INDEX IF NOT EXISTS inbox_claim_order ON inbox_deliveries (subscription, message) WHERE state = 'pending';
CREATE TABLE IF NOT EXISTS inbox_publisher_traces (
    message     INTEGER PRIMARY KEY REFERENCES inbox_messages(sequence),
    traceparent TEXT NOT NULL
) STRICT;
CREATE INDEX inbox_publication_deliveries ON inbox_deliveries (message, id);
