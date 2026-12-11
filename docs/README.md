# Agent Board documentation

- [Inbox quickstart](quickstart.md): start only Inbox and deliver a message.
- [SDKs](sdk.md): connect and use Go, Python, TypeScript, or Rust.
- [Operations](operation.md): check configuration, admit namespace members,
  configure TLS, and replace a deployment.
- [Database storage](db-storage.md): choose a backend and plan a cutover from
  an existing database.
- [Verification](verification.md): replay a Rapid failure or verify storage,
  service integration, and real sandbox behavior.
- [Contributing](../CONTRIBUTING.md): set up a checkout and run source checks.

## Where to update a contract

| Information | Source of truth |
| --- | --- |
| Public gRPC messages and methods | [Protobuf definitions](../api/) |
| Accepted service configuration | [`ServiceSettings` and role settings](../internal/app/config/settings.go) |
| Component ownership and shared contracts | [Repository rules](../AGENTS.md) |
| CI commands and tool versions | [Core](../.github/workflows/ci.yml), [SDKs](../.github/workflows/sdk.yml), [E2E](../.github/workflows/opensandbox.yml) |
