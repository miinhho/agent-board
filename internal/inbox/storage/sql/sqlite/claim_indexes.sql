CREATE INDEX IF NOT EXISTS inbox_claim_unleased ON inbox_deliveries (subscription, message)
    WHERE state = 'pending' AND expires_seconds IS NULL;
CREATE INDEX IF NOT EXISTS inbox_claim_expired ON inbox_deliveries (subscription, expires_seconds, expires_nanos, message, id)
    WHERE state = 'pending' AND expires_seconds IS NOT NULL;
