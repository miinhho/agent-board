# Verification

Follow the [CI workflow](../.github/workflows/ci.yml) for the required checks and
tool versions. To reproduce a regression locally, select the affected packages
and tests. For example:

```sh
go test -count=1 -run '^TestExecutionWaitpointAcrossBindings$' ./internal/app
```

The app workflow uses a sandbox fixture. Use the live scenarios below for
claims about a real OpenSandbox deployment.

## Split-role TLS

On Linux, run:

```sh
go test -count=1 -v -run '^TestSplitExecutionTLS$' ./internal/app
```

The test uses temporary process-local CA roots. No trust store changes or
live OpenSandbox provider are needed.

## SDK consumers

The [bindings](../sdk/) are generated from the same schema as the
[Go client](../gen/go/). Run `python sdk/verification/run.py` for the Go
consumer, or pass a native consumer command to the launcher for another
language. The launcher starts a disposable all-role server. Its OpenSandbox
fixture lets clients exercise public Workspace cancellation without requiring
a sandbox cluster. It does not prove physical process termination.

## OTLP correlation

Run `go test -count=1 -run '^TestGatewayInboxOTLP$' ./internal/app` to verify
decoded traces, events, logs and metric exemplars. To verify a stock Collector
in the path, set `AGENT_BOARD_TEST_OTLP_SINK_LISTEN` to the test receiver address
and `AGENT_BOARD_TEST_OTLP_RELAY_ENDPOINT` to the Collector's OTLP/HTTP receiver.
Configure its traces, logs, and metrics pipelines to forward OTLP/HTTP
without compression to the test receiver. Use isolated addresses.

## Live OpenSandbox tests

Use a disposable OpenSandbox deployment and test credentials. Choose the
scenario and use its executable test as the checklist for environment variables:

- [Workspace lifecycle](../internal/app/opensandbox_live_test.go)
- [Run cancellation: target exits and unrelated command survives](../internal/app/opensandbox_cancel_live_test.go)
- [Waitpoint recovery after process restart](../internal/app/opensandbox_waitpoint_live_test.go)

Run only the scenarios whose prerequisites are set:

```sh
go test -count=1 -v -run '^TestLiveOpenSandboxCancelRunProcess$' ./internal/app
```

For a running Attempt, `CancelRun` fences its results before requesting a
command-specific stop. `canceled` alone does not mean the process exited.
Check the Run's `command_stop`: `confirmed` means the command exited or was
prevented from starting; `pending` means termination is unconfirmed. Repeating
`CancelRun` retries that same Attempt, including after service restart.
`unconfirmed` means the Attempt launched without command tracking (for
example, before an upgrade). An empty value means no active Attempt was
targeted by the stop protocol.

### Waitpoint image and TLS

Build the CLI and a disposable Linux image containing `grpcurl`. Run
`buf build --as-file-descriptor-set -o execution.binpb` for the program's RPC
descriptor. Use the [waitpoint script](../internal/app/testdata/opensandbox/waitpoint.sh)
as the image input checklist. Load the image into the test cluster; do not
publish an image containing a test token or copy the server's private key
into it.

Make the test's control listener reachable from the sandbox, and issue a test
certificate for both the sandbox-facing name and the host loopback address.
Use `TestLiveOpenSandboxWaitpointAcrossRestart` with the environment from its
test file. Remove the image, temporary credentials, and disposable cluster
after the run.

To exercise the internal links during live recovery, select the `split=true`
subtest and enable its split TLS option. Run on Linux with the test CA trusted
by the Execution process, for example via `SSL_CERT_FILE` in an isolated
container. TLS on the sandbox-to-control connection alone does not verify the
two internal links.
