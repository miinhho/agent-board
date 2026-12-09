# Verification

Reproduce a failure using the [core](../.github/workflows/ci.yml),
[SDK](../.github/workflows/sdk.yml), or [end-to-end](../.github/workflows/opensandbox.yml)
workflow for the affected check and tool versions. For a Go regression,
select the affected packages and tests. For example:

```sh
go test -count=1 -run '^TestExecutionWaitpointAcrossBindings$' ./internal/app
```

The app workflow uses a sandbox fixture. Use the live scenarios below for
claims about a real OpenSandbox deployment.

`core` runs the Go race suite with both server databases available and checks
the JSON report for passing recovery, lease, ownership, and model cases. A
missing DSN or skipped parent test is not proof. The Go SDK race tests run in
the Go SDK job. To run the backend cases locally, see [database storage](db-storage.md).
When a Rapid model diagnoses a replay file in a failed run, download that run's
`rapid-histories` artifact. It contains only files named by those failures,
preserving their paths relative to the repository; unrelated failures do not
produce a replay artifact.

Pushes to `main` and pull requests that change more than documentation run
`core`, one packaged consumer per SDK, and `e2e`. The
[workflow path filters](../.github/workflows/ci.yml) define which
documentation-only pull requests skip these checks. Run relevant checks
manually if your documentation change needs runtime verification. The
end-to-end workflow provisions a disposable K3s cluster for real OpenSandbox
cancellation and restart.

## Replay a domain history

Use Rapid for properties that depend on the order of operations, not just the
value of one input. Inbox histories compare deliveries with a publication-log
model; Execution histories compare Run and Attempt state with an independent
model. Generate valid preconditions and deliberate rejected operations from
the model, not from the implementation's state. A fake or controlled clock
makes failures reproducible; these histories cannot prove process termination
or recovery across a real network.

Run one model at a time when investigating a failure. For example:

```sh
go test ./internal/inbox -run '^TestInboxRapidOracle$' -count=1 -rapid.seed=44
go test ./internal/inbox -run '^TestInboxRapidScopedOracle$' -count=1 -rapid.seed=44
go test ./internal/execution -run '^TestExecutionModel$' -count=1 -rapid.seed=44
go test ./internal/execution -run '^TestRecurringScheduleModel$' -count=1 -rapid.seed=44
```

Substitute the seed printed by the failing test to replay its generated
history. Rapid then shrinks the failure and prints the draws and the path
to a `.fail` file. Use the same test command with `-rapid.failfile=PATH`
instead of `-rapid.seed` to replay those minimized draws; `PATH` is relative
to the package under test. Use `-rapid.shrinktime=1m` if a long history
needs more time to shrink.

Keep the file under the package's `testdata/rapid/<TestName>/`, with a
`<TestName>-*.fail` name. Rapid replays it before generating new histories.
For example, the [late-poll history](../internal/execution/testdata/rapid/TestRecurringScheduleModel/TestRecurringScheduleModel-late-poll.fail)
catches a scheduler that gives a missed occurrence a fresh deadline at poll
time. If a generator change makes a retained file invalid, preserve its
actions and expected outcome in a named Go regression test.

## Split-role TLS

On Linux, run:

```sh
go test -count=1 -v -run '^TestSplitExecutionTLS$' ./internal/app
```

The test uses temporary process-local CA roots. No trust store changes or
live OpenSandbox provider are needed.

## Linux SQLite shard guard

From the repository root, run:

```sh
go test -count=1 -v -run '^TestSQLiteShardGuard$' ./scripts
```

The test builds `agent-board` and exercises both the wrapper and the binary.
It checks config symlink rotation, starts from different working directories,
and verifies a second writer cannot open a live shard. The config-only
checks leave records and locks alone and do not bind listeners or connect
to the configured endpoints.

## SDK consumers

Use the [SDK workflow](../.github/workflows/sdk.yml) to reproduce a packaged
consumer check for one language. The Workspace fixture observes cancellation
of the command stream; only the [live OpenSandbox tests](#live-opensandbox-tests)
check whether the process stopped.

## OTLP correlation

Run `go test -count=1 -run '^TestGatewayInboxOTLP$' ./internal/app` to verify
decoded traces, events, logs and metric exemplars. To verify a stock Collector
in the path, set `AGENT_BOARD_TEST_OTLP_SINK_LISTEN` to the test receiver address
and `AGENT_BOARD_TEST_OTLP_RELAY_ENDPOINT` to the Collector's OTLP/HTTP receiver.
Configure its traces, logs, and metrics pipelines to forward OTLP/HTTP
without compression to the test receiver. Use isolated addresses.

## Database recovery

On a Docker host with Compose, Go, Bash, Python 3, GNU `timeout`, and `jq`, run:

```sh
bash scripts/test-databases.sh
```

The runner starts disposable MySQL and PostgreSQL instances on loopback and
removes them afterward. The waitpoint check holds the receipt write to observe
that Execution cannot ACK before commit. It then drops the first ACK, reopens
the services, and checks the same delivery under a fresh lease, the original
Run, and exactly one resume Attempt. This uses a Workspace provider fixture;
it does not execute a real sandbox program.

## Live OpenSandbox tests

On a disposable Linux/amd64 host with a local rootful Docker daemon, Go, Bash,
`curl`, OpenSSL, and `jq`, use the OpenSandbox charts pinned in the
[workflow](../.github/workflows/opensandbox.yml). From the Agent Board root:

```sh
bash scripts/test-opensandbox.sh /path/to/OpenSandbox/manifests/charts
```

The runner provisions one disposable cluster and runs both scenarios:

- [Cancellation](../internal/app/opensandbox_cancel_live_test.go): observe the
  target command and its child exit while another command in the same
  Workspace remains alive.
- [Waitpoint recovery](../internal/app/opensandbox_waitpoint_live_test.go):
  a shell program saves a checkpoint, the Execution process is killed and
  restarted, and an Inbox signal resumes the same Run exactly once.

The runner builds the binary and guest image, sets up test TLS and credentials,
and removes its temporary resources. The database suite above, not the
OpenSandbox run, forces lease redelivery after a deliberately dropped ACK.
