# Agent Board documentation

- [Inbox quickstart](quickstart.md): start only Inbox and deliver a message.
- [SDKs](sdk.md): connect and use Go, Python, TypeScript, or Rust.
- [Architecture](architecture.md): why execution, communication, and deployment
  have separate lifecycles.
- [Operations](operation.md): configure A2A routes, cron schedules, split-role
  TLS, and program tracing.
- [CubeSandbox](cubesandbox.md): prepare a template and run Workspace on a private Cube cluster.
- [Verification](verification.md): run focused checks, isolated TLS tests, and
  live OpenSandbox scenarios.

## Where to update a contract

| Information | Source of truth |
| --- | --- |
| Public gRPC messages and methods | [Protobuf definitions](../api/) |
| Accepted service configuration | [`serviceSettings` and role settings](../internal/app/settings.go) |
| Component ownership and shared contracts | [Repository rules](../AGENTS.md) |
| Required CI checks and tool versions | [CI workflow](../.github/workflows/ci.yml) |
