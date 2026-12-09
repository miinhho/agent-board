# Workspace

- Keep provider lifecycle and command execution behind the Workspace boundary. Preserve owner checks and verify delegated authority before acting for a user.
- A stop that wins before command submission must prevent submission. Once submitted, use the exact tracked provider command handle. A canceled RPC or accepted cleanup request is not evidence of process exit.
- If the provider handle is not available yet, retain the stop fence and reconcile the exact handle when it arrives; do not confirm a stop without evidence. Use `TestCommandStopBeforeHandle` for this race.
- Preserve operation identity across retries and restart. Do not issue a second provider mutation to hide an ambiguous first result.

## Verify changes

Run focused tests in `./internal/workspace` and affected app callers. For stop fencing, start with `TestStopAttemptDuringEndpointResolutionPreventsSubmission`. Use the [live OpenSandbox cancellation check](../../docs/verification.md#live-opensandbox-tests) before claiming that the target process exits and an unrelated command survives.
