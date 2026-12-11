CREATE TABLE IF NOT EXISTS inbox_namespaces (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace_key BINARY(32) NOT NULL UNIQUE,
    namespace_id LONGBLOB NOT NULL
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS inbox_subscriptions (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace BIGINT NOT NULL,
    name_key BINARY(32) NOT NULL,
    name LONGBLOB NOT NULL,
    topic_key BINARY(32) NOT NULL,
    topic LONGBLOB NOT NULL,
    workload_id LONGBLOB NOT NULL,
    FOREIGN KEY (namespace) REFERENCES inbox_namespaces(id),
    UNIQUE (namespace, name_key),
    INDEX inbox_subscription_topic (namespace, topic_key)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS inbox_messages (
    seq BIGINT AUTO_INCREMENT PRIMARY KEY,
    namespace BIGINT NOT NULL,
    message_key BINARY(32) NOT NULL,
    message_id LONGBLOB NOT NULL,
    topic LONGBLOB NOT NULL,
    publisher_id LONGBLOB NOT NULL,
    publisher_kind VARCHAR(16) NOT NULL,
    payload LONGBLOB NOT NULL,
    traceparent TEXT NOT NULL,
    FOREIGN KEY (namespace) REFERENCES inbox_namespaces(id),
    UNIQUE (namespace, message_key)
) ENGINE=InnoDB;
CREATE TABLE IF NOT EXISTS inbox_deliveries (
    id VARBINARY(32) PRIMARY KEY DEFAULT (LOWER(HEX(RANDOM_BYTES(16)))),
    subscription_id BIGINT NOT NULL,
    message_seq BIGINT NOT NULL,
    state VARCHAR(8) NOT NULL DEFAULT 'pending' CHECK (state IN ('pending', 'acked', 'rejected')),
    token BLOB,
    expires_seconds BIGINT,
    expires_nanos INTEGER,
    reason LONGBLOB,
    FOREIGN KEY (subscription_id) REFERENCES inbox_subscriptions(id),
    FOREIGN KEY (message_seq) REFERENCES inbox_messages(seq),
    UNIQUE (subscription_id, message_seq),
    INDEX inbox_claim_order (subscription_id, state, message_seq)
) ENGINE=InnoDB;
