# Execution

- Execution owns the Inbox and program-runner interfaces it consumes. Inbox attests the publisher and owns the lease; Execution authorizes the signal and commits it before ACK.
- If the ACK is lost after commit, redelivery must not create another resume Attempt. Keep the lost-ACK check in [Database recovery](../../docs/verification.md#database-recovery) when changing signal settlement.
- Keep Run state separate from Attempt and River job state. A stale Attempt must not write to the Run. Preserve the first buffered wake across a reclaim and retain the exact tracked stop target across restart.
- At the deadline, preserve the Run's deadline outcome and retry the exact pending command stop. Do not treat a canceled runner call as confirmed process exit. Read the [Workspace guide](../workspace/AGENTS.md) when changing this boundary.

## Verify changes

Run focused tests in `./internal/execution` and affected app integration tests. For state-machine changes, use an independent Rapid model and retain minimized failing histories. For wait, retry, or stop persistence, verify against an actual database and a restart. See [Rapid replay and database recovery](../../docs/verification.md).
