# Working on Agent Board

## Ownership

- Keep one Go module. The integrator owns `internal/app`, shared contracts, tool configuration, root dependency reconciliation, and cross-component tests.
- Start Gateway, Workspace, Inbox, and Execution topic branches from the same foundation commit. Each owner changes their own package, protocol definitions, generated bindings, migrations, and tests. Coordinate shared contract changes before editing across the boundary.
- Keep Uber Fx in `internal/app`. Pass dependencies through ordinary constructors. A role must not initialize adapters owned by a disabled component.

## Shared contracts

- A transport verifies the caller before creating an identity principal. A workload credential does not imply permission to act as a user. Keep end-user delegation verifiable at the receiving service, and enforce resource access in the component in both local and remote modes.
- Return errors that callers can classify, rather than strings to parse. Add component-owned sentinel or typed errors when a caller needs to distinguish them. Map them to protocol status at the edge; do not import protocol status types into domain code.
- Execution owns the Inbox and program-runner interfaces it consumes. Inbox attests the publisher and owns the lease; Execution authorizes the signal and commits it before ACK. Cancelling a Workspace call is not proof of process termination.
- Keep DB driver, SQL transaction, and River types inside storage and queue implementations. Preserve atomic domain state plus dispatch; do not spread transactions across component boundaries. River job state is not Run state. Add a second DB implementation only when its behavior is required and verified.

## Documentation

- Keep the root README an entry point. Put detailed documentation in `docs/`, not in the README.
- Document decisions, rationale, operator procedures, and how to verify outcomes. Do not mirror implementation, control flow, or code-level reference material in prose.
- Keep one authoritative source per fact. Link to the schema, configuration, code, or tests for exact contracts instead of copying fields, defaults, validation rules, or behavior into another layer.

## Verification and review

- Put behavioral guarantees in tests. Use comments for rationale and constraints the code cannot express, not to narrate execution.
- Format with `gofmt`. Run `go mod tidy -diff`, `go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0 run`, and the tests of the changed components and their callers. Linux CI also runs with the Go race detector.
- For Inbox and Execution, use independent Rapid models and retain minimized failing histories. Verify persistence claims with an actual database and a restart; mocks do not prove recovery.
- Review Standards and Spec independently. Report the behavior proved, the commands run, and any unverified environment. Do not merge with a failing applicable check.
