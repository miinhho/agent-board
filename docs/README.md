# Agent Board documentation

- [Inbox quickstart](quickstart.md): start only Inbox and deliver a message.
- [SDKs](sdk.md): connect and use Go, Python, TypeScript, or Rust.
- [Operations](operation.md): check configuration, admit namespace members,
  configure TLS, and replace a deployment.
- [Database storage](db-storage.md): choose a backend and plan a cutover from
  an existing database.
- [Verification](verification.md): run focused checks, isolated TLS tests, and
  live OpenSandbox scenarios.
- [Contributing](../CONTRIBUTING.md): set up a checkout and run source checks.

## Where to update a contract

| Information | Source of truth |
| --- | --- |
| Public gRPC messages and methods | [Protobuf definitions](../api/) |
| Accepted service configuration | [`serviceSettings` and role settings](../internal/app/settings.go) |
| Component ownership and shared contracts | [Repository rules](../AGENTS.md) |
| Required CI checks and tool versions | [CI workflow](../.github/workflows/ci.yml) |
