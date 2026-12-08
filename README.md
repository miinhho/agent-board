# agent-board

Headless infrastructure for user-defined programs: capability access, async
messages, isolated workspaces, and durable task execution.

Build with Go 1.26 or newer. With no configuration, Agent Board starts only
the named gRPC health service `agent-board.bootstrap`.

```sh
go run ./cmd/agent-board -listen 127.0.0.1:8080
```

Use `-config path/to/config.json` to enable domain services. Use `-role all`
for in-process calls, or select `gateway`, `workspace`, `inbox`, or `execution`.
The selected role's section is required. Only split Execution needs addresses
for the Inbox and Workspace services.

| JSON setting | Purpose |
| --- | --- |
| `data_dir` | Persistent local directory for component SQLite files. |
| `credentials` | Array of `{token, principal}` entries. A principal has `TenantID`, `SubjectID`, and `Kind` (`user` or `workload`). Generate independent high-entropy bearer tokens and restrict access to the configuration file. |
| `tls` | `cert` and `key` file paths. TLS is required for listeners that are not on a literal loopback address. |
| `gateway` | `operators` lists trusted management principals. Set `http_listen` and map exact HTTP paths to virtual server IDs in `mcp_paths` or capability IDs in `a2a_paths`. |
| `workspace` | `url`, `api_key`, `default_image`, optional `allowed_images`, `default_ttl`, and `max_ttl`. OpenSandbox's returned execution endpoints must be reachable from Agent Board. |
| `inbox` | `lease_duration`, a Go duration string, defaults to `30s`. |
| `execution` | `max_concurrent`, `control_address`, and `workloads` (tenant → user subject → `{subject_id, token}`). For split roles, also set `inbox_address` and `workspace_address` to loopback endpoints or `tls://host:port`. |
| `workspace_delegation_secret` | Shared high-entropy secret between split Execution and Workspace. Keep it separate from ingress tokens. |

Use the workload assigned to a Run owner to create that owner's Inbox
subscription before configuring a Task that consumes it. The OpenSandbox
program receives `AGENT_BOARD_RUN_ID`, `AGENT_BOARD_ATTEMPT_ID`, and
`AGENT_BOARD_EXECUTION_ADDRESS`; it does not receive the server's credentials.
An authorized client can save a checkpoint and prepare a wait key before
handing the key to the expected publisher. To wake the Run, publish a JSON
envelope with `run_id`, `wait_key`, and optional `payload` to the Task's topic.
Inbox subscription IDs can be up to 1,024 bytes. Inbox rejects publications
that would exceed gRPC's 4 MiB limit after adding the delivery metadata.

When upgrading from a River-backed Execution database, stop **all** Execution
processes that share the file and back it up before starting the new version.
The first open migrates the file in place. Queued Runs keep their ready times;
active Attempts keep their leases and checkpoints. Do not mix versions against
the same file. To roll back, restore the pre-upgrade backup.

Protobuf APIs are under `api/`; generated Go clients are under `gen/go/`.
Optional gRPC tracing and metrics use the standard `OTEL_EXPORTER_OTLP_ENDPOINT`
settings. No collector is needed to run without exports.

See [AGENTS.md](AGENTS.md) for module ownership and verification commands.