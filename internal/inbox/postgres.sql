CREATE TABLE IF NOT EXISTS inbox_tenants (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_key BYTEA NOT NULL UNIQUE,
    tenant_id BYTEA NOT NULL
);
CREATE TABLE IF NOT EXISTS inbox_subscriptions (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant BIGINT NOT NULL REFERENCES inbox_tenants(id),
    name_key BYTEA NOT NULL,
    name BYTEA NOT NULL,
    topic_key BYTEA NOT NULL,
    topic BYTEA NOT NULL,
    workload_id BYTEA NOT NULL,
    UNIQUE (tenant, name_key)
);
CREATE INDEX IF NOT EXISTS inbox_subscription_topic ON inbox_subscriptions (tenant, topic_key);
CREATE TABLE IF NOT EXISTS inbox_messages (
    seq BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant BIGINT NOT NULL REFERENCES inbox_tenants(id),
    message_key BYTEA NOT NULL,
    message_id BYTEA NOT NULL,
    topic BYTEA NOT NULL,
    publisher_id BYTEA NOT NULL,
    publisher_kind TEXT NOT NULL,
    payload BYTEA NOT NULL,
    traceparent TEXT NOT NULL,
    UNIQUE (tenant, message_key)
);
CREATE TABLE IF NOT EXISTS inbox_deliveries (
    id BYTEA PRIMARY KEY DEFAULT convert_to(replace(gen_random_uuid()::text, '-', ''), 'UTF8'),
    subscription_id BIGINT NOT NULL REFERENCES inbox_subscriptions(id),
    message_seq BIGINT NOT NULL REFERENCES inbox_messages(seq),
    state VARCHAR(8) NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'acked', 'rejected')),
    token BYTEA,
    expires_seconds BIGINT,
    expires_nanos INTEGER,
    reason BYTEA,
    UNIQUE (subscription_id, message_seq)
);
CREATE INDEX IF NOT EXISTS inbox_claim_order ON inbox_deliveries (subscription_id, state, message_seq);
