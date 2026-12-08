# Run Workspace on CubeSandbox

OpenSandbox remains the default. Select `cubesandbox` to use [TencentCloud/CubeSandbox](https://github.com/TencentCloud/CubeSandbox), not the hosted E2B service. Workspace sends lifecycle requests to CubeAPI. It runs commands through CubeProxy and the template's [envd Process service](https://github.com/e2b-dev/infra/blob/2026.16/packages/envd/spec/process/process.proto).

## Prepare the host and template

Use a dedicated Linux host. The upstream [v0.8.0 deployment guide](https://github.com/TencentCloud/CubeSandbox/blob/v0.8.0/docs/guide/quickstart.md) requires KVM (or its supported PVM host kernel), root, and XFS with reflink support at `/data/cubelet`. Budget at least 4 CPUs, 8 GiB memory and 50 GB available storage. A Docker daemon or an E2B SDK by itself is not a CubeSandbox deployment. Follow upstream's [network hardening guide](https://github.com/TencentCloud/CubeSandbox/blob/v0.8.0/docs/guide/network-hardening.md): keep management ports and guest host-port mappings inaccessible to callers and guests. Configure real control-plane authentication; an API key placeholder does not secure a cluster with authentication disabled.

Build a READY template from a trusted, digest-pinned OCI image with the [upstream envd tag-selection fix](https://github.com/e2b-dev/infra/commit/67b318240f4b6acc497411aa968b817b338f62e6). **The stock Cube v0.8.0 base image contains envd 2026.16 and cannot reliably stop one of several concurrent commands.** The [compatible guest Dockerfile](../scripts/cube-template.Dockerfile) keeps the pinned Cube base, entrypoint and `user` account, replacing only envd with that fixed upstream revision. Build it on the template architecture, put it in a registry accessible to Cube, and use the pushed manifest digest, not a mutable tag:

```sh
docker build -t "$REGISTRY/agent-board-cube:verified" - < scripts/cube-template.Dockerfile
docker push "$REGISTRY/agent-board-cube:verified"
IMAGE_AT_DIGEST=$(docker image inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/agent-board-cube:verified")
```

Expose and probe port 49983. On the Cube control host:

```sh
cubemastercli tpl create-from-image --image "$IMAGE_AT_DIGEST" \
  --writable-layer-size 1G --expose-port 49983 --probe 49983 --probe-path /health
cubemastercli tpl watch --job-id "$JOB_ID"
```

Keep the resulting **template ID**, not a mutable alias. Ensure the Workspace service can reach CubeAPI and resolve `49983-<sandboxID>.<domain>` to CubeProxy. Trust the issuing CA in the service's trust store. If wildcard DNS is unavailable, `cube.proxy_url` can name a trusted proxy origin: Workspace connects to that origin (including TLS hostname verification) and sends the sandbox routing name in the HTTP `Host` header. Never route envd requests directly to a guest host-port mapping: it bypasses CubeProxy's traffic token check.

## Configure Workspace

```json
{
  "workspace": {
    "provider": "cubesandbox",
    "url": "https://cube-api.internal.example",
    "api_key": "<control-plane credential>",
    "default_image": "<ready-template-id>",
    "default_ttl": "15m",
    "max_ttl": "1h",
    "cube": { "domain": "cube.internal.example" }
  }
}
```

For approved commands, map each policy's exact `image@sha256:…` to the immutable template ID built from that digest using `workspace.cube.templates`. This mapping is a deployment attestation: verify the build inputs before registering it. CubeAPI reports the template ID at creation, not an OCI digest. Ordinary Workspace images may be explicit template IDs. Workspace disables Internet egress, requires a private per-sandbox traffic token, and starts each approved invocation in its own guest. Ordinary `RunCommand` returns an exit code; approved commands return bounded stdout only on success.

The Workspace database is bound to one provider. An existing populated database without a label belongs to OpenSandbox, including reservations for creates that never returned. To change providers or clusters, drain commands, delete old workspaces using the original cluster, stop the old service, and select a fresh Workspace store. Do not relabel a database, run an older service against a Cube store, or point a populated store at a different cluster. Protect the database and backups like credentials: CubeAPI issues the private traffic token only in its create response. Workspace retains it for restart; its public API does not return it.

## Expiry, ambiguous results and stopping

Workspace enforces its own wall-clock expiry. Cube's `timeout` is an **idle** timeout with `onTimeout: kill`, not a hard VM lifetime. Traffic can keep a guest running past Workspace expiry. Explicitly delete it; monitor and reap idle/orphaned resources on the cluster. If the whole CubeAPI create reply is lost, metadata can locate the sandbox for deletion, but [CubeAPI cannot reissue its traffic token](https://github.com/TencentCloud/CubeSandbox/blob/v0.8.0/CubeAPI/src/services/sandboxes.rs#L657-L661). Retrying the same Workspace operation will not create a duplicate or attach to an unprotected guest. Inspect CubeAPI for metadata key `agent-board-workspace` and use the original cluster's administrative cleanup procedure if necessary.

Stopping an attempt attaches to its private envd process tag, checks the originally observed PID, and signals that tag. A successful signal request, lost stream, missing process, or sandbox delete acknowledgment is not confirmation. Only a terminal event for that process, or a previously recorded process exit, confirms the stop. This is evidence about the command leader, not all processes it may have launched.

If an incompatible guest cannot resolve a process tag, Workspace leaves the stop unconfirmed. It does not retry the broken lookup, signal by PID alone, or infer an exit from the absence of a command.

## Verify a disposable deployment

Set `AGENT_BOARD_TEST_CUBESANDBOX_URL`, `AGENT_BOARD_TEST_CUBESANDBOX_KEY`, `AGENT_BOARD_TEST_CUBESANDBOX_TEMPLATE` and `AGENT_BOARD_TEST_CUBESANDBOX_IMAGE` (the pinned source image). Set `AGENT_BOARD_TEST_CUBESANDBOX_DOMAIN` if it differs from `cube.app`, and `AGENT_BOARD_TEST_CUBESANDBOX_PROXY_URL` if using an explicit proxy origin. The template needs `/bin/sh`, coreutils and Linux procfs.

```sh
go test -v -count=1 ./internal/app -run '^TestLiveCubeSandbox$'
```

All subtests must run. They check owner isolation, restart and operation replay, literal argv/environment and nonzero exit, bounded stdout in fresh guests, deletion observed via CubeAPI, and cancellation with an independent process probe while another command in the same guest survives. A skip, an HTTP fixture, or envd running outside CubeSandbox does not verify the deployment.
