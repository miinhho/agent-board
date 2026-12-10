# Working on Agent Board

## Before editing

Read the guide for every area you will change, including when you start from
the repository root. Read both guides before changing a contract across
areas. Local guides add to these repository-wide rules.

- Composition and cross-component tests: [`internal/app`](internal/app/AGENTS.md)
- Domain roles: [Execution](internal/execution/AGENTS.md),
  [Gateway](internal/gateway/AGENTS.md), [Inbox](internal/inbox/AGENTS.md),
  [Workspace](internal/workspace/AGENTS.md)
- Shared infrastructure and registered runtimes:
  [Platform](internal/platform/AGENTS.md), [Tool runtime](internal/toolruntime/AGENTS.md)
- Public client libraries: [SDKs](sdk/AGENTS.md)

## Ownership and shared contracts

- Keep one Go module. The integrator owns composition, shared contracts, tool
  configuration, root dependencies, and cross-component tests. Component
  owners own their code, schemas, generated bindings, migrations, and tests.
  Coordinate changes across affected components before editing. Base parallel
  component changes for the same integration on a common commit.
- For changes under [`api/`](api/) or [`gen/go/`](gen/go/), consult the owning
  component and every affected consumer, including the SDK guide for public
  changes. Edit the schema first; regenerate bindings with the repository
  tooling rather than patching generated files. Follow the compatibility and
  generation checks in [Core CI](.github/workflows/ci.yml). Core checks the
  Go bindings; use the [SDK guide](sdk/AGENTS.md#verify-changes) to regenerate
  affected SDK bindings and verify their installed consumers.
- Authenticate callers before creating an identity principal. Keep end-user
  delegation verifiable at the receiving service. A workload credential
  alone cannot act as a user. Enforce namespace and resource access in both
  local and remote modes.
- Return sentinel or typed errors for outcomes callers need to distinguish.
  Map those errors to protocol status at the transport edge; do not import
  protocol status types into domain code.
- Keep DB driver, SQL transaction, and River types inside storage and queue
  implementations. Preserve atomic domain state and dispatch without sharing
  transactions across components. Add a DB implementation only when its
  behavior is required and verified.

## Documentation

- Keep the root README an entry point. Reserve `docs/` for people who install, use, integrate with, or operate Agent Board. Document their tasks, relevant tradeoffs, and how to verify outcomes in their deployment.
- Keep contributor setup and test commands in the relevant component README, standing agent instructions in the applicable `AGENTS.md`, and change-specific review plans and evidence in issues and pull requests. Do not put these in `docs/` or mirror implementation and control flow in prose.
- Keep one authoritative source per fact. Link to the schema, configuration, code, or tests for exact contracts instead of copying fields, defaults, validation rules, or behavior into another layer.

## Verification and review

- Put behavioral guarantees in tests. Use comments for rationale and constraints the code cannot express, not to narrate execution.
- For Go changes, format with `gofmt`, run `make tidy-check` and `make lint`,
  and test the changed behavior in components and their callers. Linux CI runs
  Go race tests.
- Verify persistence claims with an actual database and a restart; mocks do
  not establish recovery. Use [Verification](docs/verification.md) to select
  the check that matches the claim.
- Review Standards and Spec independently. Report the behavior proved, the commands run, and any unverified environment. Do not merge with a failing applicable check.
