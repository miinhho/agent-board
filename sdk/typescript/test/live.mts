import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { credentials, Metadata, status, type CallOptions, type ClientUnaryCall, type requestCallback } from "@grpc/grpc-js";
import { ExecutionServiceClient, ScheduleKind, type TaskSpec } from "@agent-board/sdk/execution/v1";
import { GatewayServiceClient, Protocol } from "@agent-board/sdk/gateway/v1";
import { InboxServiceClient } from "@agent-board/sdk/inbox/v1";
import { RunCommandRequest, WorkspaceServiceClient } from "@agent-board/sdk/workspace/v1";

function requiredEnv(name: string): string {
  const value = process.env[name];
  assert.ok(value, `Missing ${name}`);
  return value;
}

function bearer(token: string): Metadata {
  const headers = new Metadata();
  headers.set("authorization", `Bearer ${token}`);
  return headers;
}

const endpoint = requiredEnv("AGENT_BOARD_SDK_ENDPOINT");
const userToken = requiredEnv("AGENT_BOARD_SDK_TOKEN");
const workerToken = requiredEnv("AGENT_BOARD_SDK_WORKLOAD_TOKEN");
const commandStartedUrl = requiredEnv("AGENT_BOARD_SDK_COMMAND_STARTED_URL");
assert.notEqual(userToken, workerToken, "Expected separate user and workload credentials");
const user = bearer(userToken);
const worker = bearer(workerToken);
const channel = credentials.createInsecure();
const gateway = new GatewayServiceClient(endpoint, channel);
const inbox = new InboxServiceClient(endpoint, channel);
const workspace = new WorkspaceServiceClient(endpoint, channel);
const execution = new ExecutionServiceClient(endpoint, channel);
const id = `ts-sdk-${randomUUID()}`;

function call<Request, Response>(
  method: (request: Request, metadata: Metadata, options: CallOptions, callback: requestCallback<Response>) => unknown,
  request: Request,
  metadata: Metadata = user,
): Promise<Response> {
  return new Promise((resolve, reject) => {
    method(request, metadata, { deadline: Date.now() + 5000 }, (error, response) => {
      if (error) reject(error);
      else if (response === undefined) reject(new Error("Missing unary response"));
      else resolve(response);
    });
  });
}

try {
  const upstream = { id, endpoint: "http://127.0.0.1:1/mcp", protocol: Protocol.PROTOCOL_MCP };
  await call(gateway.putUpstream.bind(gateway), { upstream });
  const { upstreams } = await call(gateway.listUpstreams.bind(gateway), {});
  assert.deepEqual(upstreams.find((entry) => entry.id === id), upstream);

  const claim = { subscriptionId: id };
  const payload = Buffer.from([0, 255, 128, 65]);
  await call(inbox.subscribe.bind(inbox), { ...claim, topic: id }, worker);
  await call(inbox.publish.bind(inbox), { topic: id, messageId: id, payload });
  await assert.rejects(call(inbox.claim.bind(inbox), claim), { code: status.PERMISSION_DENIED });
  const { delivery } = await call(inbox.claim.bind(inbox), claim, worker);
  assert.ok(delivery?.lease);
  assert.equal(delivery.lease.subscriptionId, id);
  assert.equal(delivery.messageId, id);
  assert.equal(delivery.publisherTenantId, "sdk-smoke");
  assert.equal(delivery.publisherSubjectId, "sdk-consumer");
  assert.equal(delivery.publisherKind, "user");
  assert.deepEqual(delivery.payload, payload);
  const ack = { lease: delivery.lease };
  await call(inbox.ack.bind(inbox), ack, worker);
  await assert.rejects(call(inbox.ack.bind(inbox), ack, worker), { code: status.FAILED_PRECONDITION });

  const image = "sdk:fixture";
  const { workspace: created } = await call(workspace.createWorkspace.bind(workspace), {
    operationId: id, image, ttl: { seconds: 120n, nanos: 0 },
  });
  assert.ok(created?.id);
  const ref = { workspaceId: created.id };
  const getWorkspace = workspace.getWorkspace.bind(workspace);
  try {
    const { workspace: persisted } = await call(getWorkspace, ref);
    assert.equal(persisted?.id, ref.workspaceId);
    assert.equal(persisted.image, image);
    assert.equal(persisted.state, "Running");

    const spec: TaskSpec = {
      ...ref, argv: ["sdk-smoke-do-not-run"],
      schedule: { kind: ScheduleKind.SCHEDULE_KIND_MANUAL, at: undefined, every: undefined, cron: "" },
      signalSubscriptionId: "", signalPublisher: undefined, runTimeout: undefined,
      attemptTimeout: undefined, retryDelay: undefined, maxFailures: 1,
    };
    const { task } = await call(execution.createTask.bind(execution), { operationId: id, spec });
    assert.ok(task?.id);
    const { task: persistedTask } = await call(execution.getTask.bind(execution), { taskId: task.id });
    assert.equal(persistedTask?.id, task.id);
    assert.equal(persistedTask.spec?.workspaceId, spec.workspaceId);
    assert.deepEqual(persistedTask.spec.argv, spec.argv);
    assert.equal(persistedTask.spec.schedule?.kind, spec.schedule?.kind);
    assert.equal(persistedTask.initialRunId, "");

    let command!: ClientUnaryCall;
    const completion = new Promise<status | undefined>((resolve) => {
      command = workspace.runCommand(
        RunCommandRequest.create({ ...ref, argv: ["sdk-cancel"] }),
        user,
        { deadline: Date.now() + 10000 },
        (error) => resolve(error?.code),
      );
    });
    try {
      const started = await fetch(commandStartedUrl, { signal: AbortSignal.timeout(5000) });
      assert.equal(started.status, 204, "Expected the fixture to observe the command start");
    } finally {
      command.cancel();
    }
    assert.equal(await completion, status.CANCELLED);
  } finally {
    await call(workspace.deleteWorkspace.bind(workspace), ref);
  }
  await assert.rejects(call(getWorkspace, ref), { code: status.NOT_FOUND });
} finally {
  gateway.close();
  inbox.close();
  workspace.close();
  execution.close();
}
