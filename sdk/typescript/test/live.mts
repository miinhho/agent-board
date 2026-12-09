import assert from "node:assert/strict";
import { Client, RunPart } from "@agent-board/sdk";
import { readFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import {
	credentials,
	Metadata,
	status,
	type CallOptions,
	type ClientUnaryCall,
	type requestCallback,
} from "@grpc/grpc-js";
import {
	ExecutionServiceClient,
	ScheduleKind,
	type TaskSpec,
} from "@agent-board/sdk/execution/v1";
import { GatewayServiceClient, Protocol } from "@agent-board/sdk/gateway/v1";
import {
	RunCommandRequest,
	WorkspaceServiceClient,
} from "@agent-board/sdk/workspace/v1";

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
assert.notEqual(
	userToken,
	workerToken,
	"Expected separate user and workload credentials",
);
const user = bearer(userToken);

const channel = credentials.createSsl(
	readFileSync(requiredEnv("AGENT_BOARD_SDK_CA")),
);
const client = new Client(endpoint, userToken, channel);
const gateway = new GatewayServiceClient(endpoint, channel);
const consumer = new Client(endpoint, workerToken, channel);
const workspace = new WorkspaceServiceClient(endpoint, channel);
const execution = new ExecutionServiceClient(endpoint, channel);
const id = `ts-sdk-${randomUUID()}`;

function call<Request, Response>(
	method: (
		request: Request,
		metadata: Metadata,
		options: CallOptions,
		callback: requestCallback<Response>,
	) => unknown,
	request: Request,
	metadata: Metadata = user,
): Promise<Response> {
	return new Promise((resolve, reject) => {
		method(
			request,
			metadata,
			{ deadline: Date.now() + 5000 },
			(error, response) => {
				if (error) reject(error);
				else if (response === undefined)
					reject(new Error("Missing unary response"));
				else resolve(response);
			},
		);
	});
}

try {
	const result = await client.invokeCapability(
		"echo",
		"r1",
		Buffer.from('{"text":"ts"}'),
	);
	assert.equal(result.failed, false);
	assert.deepEqual(JSON.parse(result.outputJson.toString()), { text: "ts" });
	const taskId = requiredEnv("AGENT_BOARD_SDK_TASK"),
		first = requiredEnv("AGENT_BOARD_SDK_FIRST"),
		second = requiredEnv("AGENT_BOARD_SDK_SECOND");
	let page = await client.listRunIds(taskId, "", 1);
	assert.deepEqual(page.runIds, [first]);
	assert.ok(page.nextAfterRunId);
	page = await client.listRunIds(taskId, page.nextAfterRunId, 1);
	assert.deepEqual(page.runIds, [second]);
	assert.equal(page.nextAfterRunId, "");
	const chunks: Buffer[] = [];
	for await (const chunk of client.readRun(first, RunPart.RUN_PART_INPUT))
		chunks.push(chunk);
	assert.deepEqual(
		Buffer.concat(chunks),
		Buffer.alloc(65537 * 4, Buffer.from([0, 255, 128, 65])),
	);
	const upstream = {
		id,
		endpoint: "http://127.0.0.1:1/mcp",
		protocol: Protocol.PROTOCOL_MCP,
	};
	await call(gateway.putUpstream.bind(gateway), { upstream });
	const { upstreams } = await call(gateway.listUpstreams.bind(gateway), {});
	assert.deepEqual(
		upstreams.find((entry) => entry.id === id),
		upstream,
	);

	const payload = Buffer.from([0, 255, 128, 65]);
	await consumer.subscribe(id, id);
	await client.publish(id, id, payload);
	await assert.rejects(client.claim(id), { code: status.PERMISSION_DENIED });
	const delivery = await consumer.claim(id);
	assert.ok(delivery?.lease);
	assert.equal(delivery.lease.subscriptionId, id);
	assert.equal(delivery.messageId, id);
	assert.equal(delivery.publisherTenantId, "sdk-smoke");
	assert.equal(delivery.publisherSubjectId, "sdk-consumer");
	assert.equal(delivery.publisherKind, "user");
	assert.deepEqual(delivery.payload, payload);
	await consumer.ack(delivery.lease);
	await assert.rejects(consumer.ack(delivery.lease), {
		code: status.FAILED_PRECONDITION,
	});
	assert.equal(await consumer.claim(id), undefined);

	const image = "sdk:fixture";
	const { workspace: created } = await call(
		workspace.createWorkspace.bind(workspace),
		{
			operationId: id,
			image,
			ttl: { seconds: 120n, nanos: 0 },
		},
	);
	assert.ok(created?.id);
	const ref = { workspaceId: created.id };
	const getWorkspace = workspace.getWorkspace.bind(workspace);
	try {
		const persisted = await client.getWorkspace(ref.workspaceId);
		assert.equal(persisted?.id, ref.workspaceId);
		assert.equal(persisted.image, image);
		assert.equal(persisted.state, "Running");

		const spec: TaskSpec = {
			...ref,
			argv: ["sdk-smoke-do-not-run"],
			schedule: {
				kind: ScheduleKind.SCHEDULE_KIND_MANUAL,
				at: undefined,
				every: undefined,
				cron: "",
			},
			signalSubscriptionId: "",
			signalPublisher: undefined,
			runTimeout: undefined,
			attemptTimeout: undefined,
			retryDelay: undefined,
			maxFailures: 1,
		};
		const { task } = await call(execution.createTask.bind(execution), {
			operationId: id,
			spec,
		});
		assert.ok(task?.id);
		const { task: persistedTask } = await call(
			execution.getTask.bind(execution),
			{ taskId: task.id },
		);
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
			const started = await fetch(commandStartedUrl, {
				signal: AbortSignal.timeout(5000),
			});
			assert.equal(
				started.status,
				204,
				"Expected the fixture to observe the command start",
			);
		} finally {
			command.cancel();
		}
		assert.equal(await completion, status.CANCELLED);
	} finally {
		await call(workspace.deleteWorkspace.bind(workspace), ref);
	}
	await assert.rejects(call(getWorkspace, ref), { code: status.NOT_FOUND });
} finally {
	client.close();
	gateway.close();
	consumer.close();
	workspace.close();
	execution.close();
}
