# Verification

Choose a check based on what you need to verify:

| If you need to know… | Start here |
| --- | --- |
| Why a CI check failed | [Reproduce a CI failure](#reproduce-a-ci-failure) |
| Which sequence of operations broke a domain rule | [Replay a Rapid history](#replay-a-domain-history) |
| Whether TLS, the SQLite writer guard, an installed SDK, or telemetry works | [Verify a specific integration](#verify-a-specific-integration) |
| Whether a lost acknowledgment can cause a duplicate resume after restart | [Database recovery](#database-recovery) |
| Whether a sandbox process actually exits, or a Run resumes after a CLI restart | [Live OpenSandbox tests](#live-opensandbox-tests) |

## Reproduce a CI failure

Open the failed [Core](../.github/workflows/ci.yml),
[SDK](../.github/workflows/sdk.yml), or [E2E](../.github/workflows/opensandbox.yml)
job. Use its workflow definition for the commands and tool versions. For a Go
regression, start with the affected package and named test:

```sh
go test -count=1 -run '^TestExecutionWaitpointAcrossBindings$' ./internal/app
```

Core checks that its report contains passing results for the required database
cases and Rapid models. A passing parent test with skipped MySQL or PostgreSQL
subtests is not evidence of recovery. To run with both servers locally, use
[Database recovery](#database-recovery).

The linked workflows define which [documentation-only PRs](../.github/workflows/ci.yml)
skip CI. Run the relevant check manually when changing instructions that
depend on runtime behavior.

## Replay a domain history

Use this procedure when a Rapid test fails for a sequence of operations. Inbox
models check deliveries against a publication log; Execution models check Run
and Attempt state. These histories do not establish real process termination
or recovery over a network.

Download the failed run's `rapid-histories` artifact if it was produced.
It preserves the paths of the minimized `.fail` files relative to the
repository. Restore the file for the failing test and run that test with
`-rapid.failfile=PATH`, where `PATH` is relative to the test's package.

If you only have the seed from the log, rerun the named test with
`-rapid.seed`, substituting that value:

```sh
go test ./internal/inbox -run '^TestInboxRapidOracle$' -count=1 -rapid.seed=44
```

Rapid shrinks the failure and prints the path to the `.fail` file. Use
`-rapid.shrinktime=1m` if the default shrink budget is too short.

Keep the file under the package's `testdata/rapid/<TestName>/`, with a
`<TestName>-*.fail` name. Rapid replays it before generating new histories.
For example, the [late-poll history](../internal/execution/testdata/rapid/TestRecurringScheduleModel/TestRecurringScheduleModel-late-poll.fail)
catches a scheduler that gives a missed occurrence a fresh deadline at poll
time. If a generator change makes a retained file invalid, preserve its
actions and expected outcome in a named Go regression test.

## Verify a specific integration

### Split-role TLS

On Linux, run:

```sh
go test -count=1 -v -run '^TestSplitExecutionTLS$' ./internal/app
```

This checks Execution calls across separate services using temporary CA roots.
It does not change the system trust store or use a real OpenSandbox provider.

### Linux SQLite shard guard

From the repository root, run:

```sh
go test -count=1 -v -run '^TestSQLiteShardGuard$' ./scripts
```

The test builds `agent-board` and exercises both the wrapper and the binary.
It checks config symlink rotation, starts from different working directories,
and verifies a second writer cannot open a live shard. The config-only
checks leave records and locks alone and do not bind listeners or connect
to the configured endpoints.

### SDK consumers

Use the [SDK workflow](../.github/workflows/sdk.yml) to reproduce a packaged
consumer check for one language. The Workspace fixture observes cancellation
of the command stream; only the [live OpenSandbox tests](#live-opensandbox-tests)
check whether the process stopped.

### OTLP correlation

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
removes them afterward. In the waitpoint test, expect no ACK before the
receipt commits. After the test drops the first ACK and reopens the services,
expect the same delivery under a fresh lease and exactly one resume Attempt
for the original Run. The test uses a Workspace fixture, not a real sandbox
program.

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
and removes its temporary resources. Use [Database recovery](#database-recovery)
to verify redelivery after a deliberately dropped ACK; the live run does not
exercise that failure.
