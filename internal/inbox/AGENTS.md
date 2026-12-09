# Inbox

- Attest the publisher from the authenticated caller, not from message input. Topic, subscription, and delivery access must remain namespace-scoped.
- Claim assigns a lease; ACK and Reject settle that lease, not the message ID. Preserve lease ownership and expiry across redelivery and restart. Consumers decide when their own work is safe to acknowledge.
- When changing lease expiry or settlement, prove an expired token stays stale after clock rollback and cannot settle a redelivery. Start with `TestInboxExpiredTokenStaysStaleAfterClockRollback`.

## Verify changes

Run focused tests in `./internal/inbox` and affected callers. Keep an independent Rapid model for delivery and lease changes; use `TestInboxRapidOracle` and `TestInboxRapidScopedOracle` where applicable and retain minimized failures. Test persistent behavior against an actual database and a restart. See [Rapid replay and database recovery](../../docs/verification.md).
