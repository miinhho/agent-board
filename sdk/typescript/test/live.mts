import assert from "node:assert/strict";
import { randomUUID } from "node:crypto";
import { readFileSync } from "node:fs";
import { setTimeout as sleep } from "node:timers/promises";
import {
	AgentBoard,
	RpcError,
	RpcStatus,
	executionWorkloadAssignment,
	type TaskSpec,
	type WorkspaceCreatePolicySpec,
} from "@agent-board/sdk";

function requiredEnv(name: string): string {
	const value = process.env[name];
	assert.ok(value, `Missing ${name}`);
	return value;
}

async function verifyWorkloadAssignment() {
	const namespace = "sdk-assignment";
	const app = new AgentBoard({
		namespace,
		address: "127.0.0.1:1",
		token: "wrong-default",
		tls: false,
		roles: {
			execution: {
				address: requiredEnv("AGENT_BOARD_ASSIGNMENT_ENDPOINT"),
				token: requiredEnv("AGENT_BOARD_ASSIGNMENT_TOKEN"),
			},
		},
	});
	const ownerId = "owner";
	const empty = { namespace, ownerId, workloadId: "", revision: 0n };
	const { WorkloadAssignmentAction } = executionWorkloadAssignment;
	try {
		assert.deepEqual(await app.execution.getWorkloadAssignment(ownerId), empty);
		assert.deepEqual(
			await app.execution.setWorkloadAssignment(
				ownerId,
				"workload",
				"set-initial",
				0n,
			),
			{
				requestId: "set-initial",
				expectedRevision: 0n,
				action: WorkloadAssignmentAction.WORKLOAD_ASSIGNMENT_ACTION_SET,
				assignment: { ...empty, workloadId: "workload", revision: 1n },
			},
		);
		assert.deepEqual(
			await app.execution.clearWorkloadAssignment(
				ownerId,
				"clear-workload",
				1n,
			),
			{
				requestId: "clear-workload",
				expectedRevision: 1n,
				action: WorkloadAssignmentAction.WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
				assignment: { ...empty, revision: 2n },
			},
		);
		await assert.rejects(
			app.execution.clearWorkloadAssignment(ownerId, "stale-clear", 1n),
			(error) => error instanceof RpcError && error.code === RpcStatus.ABORTED,
		);
	} finally {
		app.close();
	}
}

if (process.env.AGENT_BOARD_ASSIGNMENT_VERIFY === "1") {
	await verifyWorkloadAssignment();
	process.exit(0);
}

async function verifyWorkspaceCreatePolicy() {
	const namespace = requiredEnv("AGENT_BOARD_POLICY_NAMESPACE");
	const client = (ns: string, tokenKey: string) =>
		new AgentBoard({
			address: requiredEnv("AGENT_BOARD_POLICY_ADDRESS"),
			namespace: ns,
			token: requiredEnv(tokenKey),
			tls: Buffer.from(requiredEnv("AGENT_BOARD_POLICY_CA")),
			timeoutMs: 5000,
		});
	const operator = client(namespace, "AGENT_BOARD_POLICY_OPERATOR");
	const guest = client(namespace, "AGENT_BOARD_POLICY_GUEST");
	const other = client("east", "AGENT_BOARD_POLICY_OPERATOR");
	const initial = {
		defaultImage: "policy:old",
		allowedImages: ["policy:old"],
		defaultTtl: { seconds: 60n, nanos: 0 },
		maxTtl: { seconds: 60n, nanos: 0 },
	} satisfies WorkspaceCreatePolicySpec;
	const updated = {
		defaultImage: "policy:new",
		allowedImages: ["policy:new"],
		defaultTtl: { seconds: 120n, nanos: 0 },
		maxTtl: { seconds: 120n, nanos: 0 },
	} satisfies WorkspaceCreatePolicySpec;
	try {
		const { workspaces } = operator;
		assert.equal(await workspaces.getCreatePolicy(), undefined);
		await assert.rejects(
			guest.workspaces.setCreatePolicy("denied", 0n, updated),
			{
				code: RpcStatus.PERMISSION_DENIED,
			},
		);
		await assert.rejects(
			other.workspaces.setCreatePolicy("wrong-namespace", 0n, updated),
			{
				code: RpcStatus.PERMISSION_DENIED,
			},
		);
		assert.equal(
			await workspaces.getCreatePolicy(),
			undefined,
			"denied mutation changed policy",
		);
		const first = await workspaces.setCreatePolicy("initialize", 0n, initial);
		assert.deepEqual(first, {
			namespace,
			requestId: "initialize",
			expectedRevision: 0n,
			policy: { revision: 1n, spec: initial },
		});
		const second = await workspaces.setCreatePolicy(
			"update",
			first.policy.revision,
			updated,
		);
		assert.deepEqual(second.policy, { revision: 2n, spec: updated });
		assert.deepEqual(
			await workspaces.setCreatePolicy("initialize", 0n, initial),
			first,
		);
		assert.deepEqual(await workspaces.getCreatePolicy(), second.policy);
		console.log(
			"Installed TypeScript SDK: Workspace policy authorization, no-write, and exact replay verified",
		);
	} finally {
		operator.close();
		guest.close();
		other.close();
	}
}

if (process.env.AGENT_BOARD_POLICY_VERIFY === "1") {
	await verifyWorkspaceCreatePolicy();
	process.exit(0);
}

const address = requiredEnv("AGENT_BOARD_SDK_ENDPOINT");
const executionAddress = process.env.AGENT_BOARD_SDK_EXECUTION_ENDPOINT;
const token = requiredEnv("AGENT_BOARD_SDK_TOKEN");
const workloadToken = requiredEnv("AGENT_BOARD_SDK_WORKLOAD_TOKEN");
const tls = readFileSync(requiredEnv("AGENT_BOARD_SDK_CA"));
assert.notEqual(token, workloadToken);
const options = {
	namespace: "sdk-smoke",
	address,
	token,
	tls,
	timeoutMs: 8000,
	roles: { execution: { address: executionAddress } },
};
const app = new AgentBoard(options);
const workload = new AgentBoard({ ...options, token: workloadToken });
const id = `ts-sdk-${randomUUID()}`;
const { tasks, runs, worker } = app.execution;

async function activeAttempt(runId: string) {
	const deadline = Date.now() + 5000;
	while (Date.now() < deadline) {
		const run = await runs.get(runId, { deadline });
		if (run.activeAttemptId) return { runId, attemptId: run.activeAttemptId };
		await sleep(40);
	}
	throw new Error(`Run ${runId} did not start an attempt`);
}

try {
	const { gateway } = app;
	assert.ok((await gateway.admin.virtualServers.list()).includes("sdk-tools"));
	assert.deepEqual(
		(await gateway.tools.list("sdk-tools")).map(({ alias }) => alias).sort(),
		["echo", "fail"],
	);
	const firstUse = await gateway.admin.upstreams.listUses("sdk-upstream", {
		pageSize: 1,
	});
	assert.deepEqual(firstUse.uses, [
		{
			capabilityId: "echo",
			revision: "r1",
			upstreamTool: "echo",
			publicationId: "sdk-tools",
			alias: "echo",
		},
	]);
	assert.ok(firstUse.nextPageToken && !firstUse.unused);
	assert.deepEqual(
		await gateway.admin.upstreams.listUses("sdk-upstream", {
			pageSize: 1,
			pageToken: firstUse.nextPageToken,
		}),
		{
			uses: [
				{
					capabilityId: "fail",
					revision: "r1",
					upstreamTool: "fail",
					publicationId: "sdk-tools",
					alias: "fail",
				},
			],
			nextPageToken: "",
			unused: false,
		},
	);
	const grantFixture = "ts-grant-saved";
	const saved = { alias: "saved", capabilityId: grantFixture, revision: "" };
	await gateway.admin.capabilities.put({
		id: grantFixture,
		revision: "",
		permission: grantFixture,
		protocol: "mcp",
		upstreamId: "sdk-upstream",
		upstreamTool: "echo",
	});
	await gateway.admin.virtualServers.create({
		id: grantFixture,
		tools: [saved],
	});
	await gateway.admin.grants.allow({
		principalKind: "workload",
		subjectId: "ts-grantee",
		permission: grantFixture,
	});
	assert.deepEqual(
		await gateway.admin.grants.forSavedBinding(grantFixture, saved, {
			pageSize: 1,
		}),
		{
			permission: grantFixture,
			principals: [{ principalKind: "workload", subjectId: "ts-grantee" }],
			nextPageToken: "",
		},
	);
	const echoed = await gateway.tools.call("sdk-tools", "echo", { text: "ts" });
	assert.equal(echoed.isError, false);
	assert.deepEqual(echoed.structuredContent, { text: "ts" });
	assert.deepEqual(echoed.content, [{ type: "text", text: "ts" }]);
	const failed = await gateway.tools.call("sdk-tools", "fail", { text: "ts" });
	assert.equal(failed.isError, true);
	assert.deepEqual(failed.content, [
		{ type: "text", text: "fixture tool failure" },
	]);
	await assert.rejects(
		gateway.tools.call("sdk-tools", "missing", {}),
		RpcError,
	);
	assert.deepEqual(
		await gateway.capabilities.invoke("echo", "r1", { text: "ts" }),
		{ failed: false, output: { text: "ts" } },
	);
	const directFailure = await gateway.capabilities.invoke("fail", "r1", {
		text: "ts",
	});
	assert.equal(directFailure.failed, true);
	assert.notEqual(directFailure.output, null);
	await assert.rejects(
		gateway.capabilities.invoke("missing", "r1", {}),
		RpcError,
	);
	const upstream = {
		id,
		endpoint: "http://127.0.0.1:1/mcp",
		protocol: "mcp",
	} as const;
	await gateway.admin.upstreams.put(upstream);
	assert.deepEqual(
		(await gateway.admin.upstreams.list()).find((entry) => entry.id === id),
		upstream,
	);
	const approved = {
		id: "sdk-a2a-card",
		endpoint: requiredEnv("AGENT_BOARD_VERIFY_CARD_ENDPOINT"),
		protocol: "a2a",
	} as const;
	await assert.rejects(
		workload.gateway.admin.upstreams.registerA2ACard(approved.id),
		(error: unknown) =>
			error instanceof RpcError && error.code === RpcStatus.PERMISSION_DENIED,
	);
	assert.deepEqual(await gateway.admin.upstreams.registerA2ACard(approved.id), {
		upstream: approved,
		streaming: true,
		push: false,
	});
	assert.deepEqual(
		(await gateway.admin.upstreams.list()).find(({ id }) => id === approved.id),
		approved,
	);
	const schema = { type: "object" };
	await gateway.admin.capabilities.put({
		id,
		permission: id,
		revision: "r1",
		upstreamId: "sdk-upstream",
		upstreamTool: "echo",
		protocol: "mcp",
		inputSchema: schema,
		outputSchema: schema,
	});
	const servers = gateway.admin.virtualServers;
	const created = {
		id,
		tools: [{ alias: "echo", capabilityId: id, revision: "r1" }],
	};
	const winner = {
		id,
		tools: [{ alias: "winner", capabilityId: id, revision: "r1" }],
	};
	await servers.create(created);
	assert.ok((await servers.listManaged()).includes(id));
	const before = await servers.getManaged(id);
	assert.deepEqual(before.virtualServer, created);
	assert.ok(before.contentTag);
	await assert.rejects(workload.gateway.admin.virtualServers.getManaged(id), {
		code: RpcStatus.PERMISSION_DENIED,
	});
	await assert.rejects(servers.create(winner), {
		code: RpcStatus.ALREADY_EXISTS,
	});
	await servers.replace(winner, before.contentTag);
	await assert.rejects(servers.replace(created, before.contentTag), {
		code: RpcStatus.ABORTED,
	});
	const after = await servers.getManaged(id);
	assert.deepEqual(after.virtualServer, winner);
	assert.ok(after.contentTag);
	assert.notEqual(after.contentTag, before.contentTag);
	const otherNamespace = new AgentBoard({ ...options, namespace: "sdk-other" });
	try {
		await assert.rejects(
			otherNamespace.gateway.admin.virtualServers.getManaged(id),
			{ code: RpcStatus.PERMISSION_DENIED },
		);
	} finally {
		otherNamespace.close();
	}
	assert.ok(!(await gateway.admin.virtualServers.list()).includes(id));
	const grant = {
		principalKind: "user",
		subjectId: "sdk-consumer",
		permission: id,
	};
	await gateway.admin.grants.allow(grant);
	try {
		assert.deepEqual(
			(await gateway.admin.grants.list()).find(
				(entry) => entry.permission === id,
			),
			grant,
		);
		assert.ok((await gateway.admin.virtualServers.list()).includes(id));
		const entry = (await gateway.admin.capabilities.list()).find(
			(entry) => entry.id === id,
		);
		assert.deepEqual(entry?.inputSchema, schema);
		assert.deepEqual(entry?.outputSchema, schema);
		assert.deepEqual(
			(await gateway.tools.call(id, "winner", { text: "granted" }))
				.structuredContent,
			{ text: "granted" },
		);
	} finally {
		await gateway.admin.grants.revoke(grant);
	}
	assert.ok(
		!(await gateway.admin.grants.list()).some(
			(entry) => entry.permission === id,
		),
	);
	assert.ok(!(await gateway.admin.virtualServers.list()).includes(id));
	assert.ok(
		!(await gateway.admin.capabilities.list()).some((entry) => entry.id === id),
	);

	const splitAddress = requiredEnv("AGENT_BOARD_SDK_INBOX_ENDPOINT");
	const splitOptions = {
		...options,
		roles: {
			inbox: { address: splitAddress, token: workloadToken },
		},
	};
	const split = new AgentBoard(splitOptions);
	const original = new AgentBoard({
		...options,
		roles: { inbox: { address: splitAddress } },
	});
	try {
		await assert.rejects(
			original.inbox.listSubscriptionWorkloads({ pageSize: 1 }),
			{
				code: RpcStatus.UNIMPLEMENTED,
			},
		);
		const limit = 16 * 1024;
		const payload = Buffer.alloc(limit + 4, Buffer.from([0, 255, 128, 65]));
		payload[limit] = 66;
		assert.deepEqual(
			await original.inbox.registerSubscriptionWithReceipt(
				id,
				id,
				"sdk-worker",
			),
			{ subscriptionId: id },
		);
		await split.inbox.subscribe(`${id}-legacy`, `${id}-legacy`);
		const subs = await original.inbox.listSubscriptions({ pageSize: 1 });
		assert.deepEqual(subs, {
			subscriptions: [
				{
					subscriptionId: id,
					topic: id,
					workloadId: "sdk-worker",
					topicOmitted: false,
					workloadIdOmitted: false,
				},
			],
			nextAfterSubscriptionId: id,
		});
		const tail = await original.inbox.listSubscriptions({
			afterSubscriptionId: subs.nextAfterSubscriptionId,
			pageSize: 1,
		});
		assert.deepEqual(
			tail.subscriptions.map((sub) => sub.subscriptionId),
			[`${id}-legacy`],
		);
		assert.equal(tail.nextAfterSubscriptionId, "");
		assert.deepEqual(
			await original.inbox.searchSubscriptions({
				subscriptionId: `${id}-legacy`,
				topic: `${id}-legacy`,
				pageSize: 1,
			}),
			tail,
		);
		assert.deepEqual(
			await original.inbox.searchSubscriptions({
				subscriptionId: `${id}-legacy`,
				topic: id,
			}),
			{ subscriptions: [], nextAfterSubscriptionId: "" },
		);
		await assert.rejects(
			original.inbox.searchSubscriptions({
				afterSubscriptionId: `${id}-missing`,
			}),
			{ code: RpcStatus.INVALID_ARGUMENT },
		);
		await assert.rejects(split.inbox.searchSubscriptions(), {
			code: RpcStatus.PERMISSION_DENIED,
		});
		await assert.rejects(split.inbox.listSubscriptions(), {
			code: RpcStatus.PERMISSION_DENIED,
		});
		await assert.rejects(workload.inbox.claim(id), {
			code: RpcStatus.NOT_FOUND,
		});
		assert.equal(
			await split.inbox.claim(id),
			undefined,
			"new subscription was not empty",
		);
		const receipt = await original.inbox.publishWithReceipt(id, id, payload);
		assert.deepEqual(receipt, { messageId: id });
		const page = await original.inbox.listDeliveries(id, { pageSize: 1 });
		const [pending] = page.deliveries;
		assert.equal(page.deliveries.length, 1);
		assert.equal(page.nextAfterDeliveryId, "");
		assert.ok(pending?.deliveryId);
		assert.deepEqual(pending, {
			deliveryId: pending.deliveryId,
			messageId: id,
			publisherSubjectId: "sdk-consumer",
			publisherKind: "user",
			state: "pending",
			messageIdOmitted: false,
			publisherSubjectIdOmitted: false,
		});
		assert.deepEqual(
			await original.inbox.listPublicationDeliveries(receipt.messageId, {
				pageSize: 1,
			}),
			{
				deliveries: [
					{
						deliveryId: pending.deliveryId,
						subscriptionId: id,
						state: "pending",
						subscriptionIdOmitted: false,
					},
				],
				nextAfterDeliveryId: "",
			},
		);
		assert.deepEqual(
			await original.inbox.searchDeliveries(id, {
				messageId: id,
				state: "pending",
				pageSize: 1,
			}),
			page,
		);
		assert.deepEqual(await original.inbox.getDelivery(id, pending.deliveryId), {
			delivery: pending,
			payloadPreview: payload.subarray(0, limit),
			payloadTruncated: true,
			rejectionReason: "",
			rejectionReasonOmitted: false,
		});
		await assert.rejects(original.inbox.claim(id), {
			code: RpcStatus.PERMISSION_DENIED,
		});
		const delivery = await split.inbox.claim(id);
		assert.ok(delivery);
		assert.equal(delivery.subscriptionId, id);
		assert.equal(delivery.deliveryId, pending.deliveryId);
		assert.equal(delivery.messageId, id);
		assert.equal(delivery.namespace, options.namespace);
		assert.equal(delivery.publisherSubjectId, "sdk-consumer");
		assert.equal(delivery.publisherKind, "user");
		assert.deepEqual(delivery.payload, payload);
		await delivery.ack();
		await assert.rejects(delivery.ack(), {
			code: RpcStatus.FAILED_PRECONDITION,
		});
		await original.inbox.publish(id, `${id}-reject`, payload);
		const rejected = await split.inbox.claim(id);
		assert.equal(rejected?.messageId, `${id}-reject`);
		await rejected.reject("not accepted");
		const detail = await original.inbox.getDelivery(id, rejected.deliveryId);
		assert.equal(detail.delivery.state, "rejected");
		assert.equal(detail.rejectionReason, "not accepted");
		assert.equal(detail.rejectionReasonOmitted, false);
		assert.deepEqual(
			await original.inbox.searchDeliveries(id, {
				state: "rejected",
				pageSize: 1,
			}),
			{ deliveries: [detail.delivery], nextAfterDeliveryId: "" },
		);
		assert.deepEqual(
			await original.inbox.searchDeliveries(id, {
				messageId: id,
				state: "rejected",
			}),
			{ deliveries: [], nextAfterDeliveryId: "" },
		);
		const first = await original.inbox.listDeliveries(id, { pageSize: 1 });
		assert.equal(first.deliveries.length, 1);
		assert.ok(first.nextAfterDeliveryId);
		assert.equal(first.nextAfterDeliveryId, first.deliveries[0]?.deliveryId);
		const next = await original.inbox.listDeliveries(id, {
			afterDeliveryId: first.nextAfterDeliveryId,
			pageSize: 1,
		});
		assert.equal(next.deliveries.length, 1);
		assert.equal(next.nextAfterDeliveryId, "");
		assert.deepEqual(
			new Set([...first.deliveries, ...next.deliveries].map((d) => d.state)),
			new Set(["acked", "rejected"]),
		);
		assert.equal(await split.inbox.claim(id), undefined);

		const closeMessageId = `${id}-close`;
		await original.inbox.publish(id, closeMessageId, payload);
		const leaseHolder = new AgentBoard(splitOptions);
		const held = await leaseHolder.inbox
			.claim(id)
			.finally(() => leaseHolder.close());
		assert.ok(held?.deliveryId);
		assert.equal(held.subscriptionId, id);
		assert.equal(held.messageId, closeMessageId);

		// Inspection reports active leases as pending. Claim detects release.
		assert.equal(
			await split.inbox.claim(id),
			undefined,
			"closing the workload client made its leased delivery eligible",
		);
		const { delivery: afterClose } = await original.inbox.getDelivery(
			id,
			held.deliveryId,
		);
		assert.equal(afterClose.deliveryId, held.deliveryId);
		assert.equal(afterClose.messageId, closeMessageId);
		assert.equal(afterClose.state, "pending");

		assert.deepEqual(
			await split.gateway.capabilities.invoke("echo", "r1", { text: "split" }),
			{ failed: false, output: { text: "split" } },
		);
	} finally {
		original.close();
		split.close();
	}

	const seededTask = requiredEnv("AGENT_BOARD_SDK_TASK");
	const first = requiredEnv("AGENT_BOARD_SDK_FIRST");
	const second = requiredEnv("AGENT_BOARD_SDK_SECOND");
	const page = await runs.listIds(seededTask, { pageSize: 1 });
	assert.deepEqual(page.runIds, [first]);
	assert.ok(page.nextAfterRunId);
	assert.deepEqual(
		await runs.listIds(seededTask, {
			pageSize: 1,
			afterRunId: page.nextAfterRunId,
		}),
		{ runIds: [second], nextAfterRunId: "" },
	);
	const traversed = [];
	for await (const runId of runs.ids(seededTask, { pageSize: 1 }))
		traversed.push(runId);
	assert.deepEqual(traversed, [first, second]);
	const chunks: Buffer[] = [];
	for await (const chunk of runs.read(first, "input")) chunks.push(chunk);
	assert.deepEqual(
		Buffer.concat(chunks),
		Buffer.alloc(65537 * 4, Buffer.from([0, 255, 128, 65])),
	);

	const image = "sdk:fixture";
	const space = await app.workspaces.create({
		operationId: id,
		image,
		ttl: { seconds: 120n, nanos: 0 },
	});
	const seededWorkspace = requiredEnv("AGENT_BOARD_SDK_WORKSPACE");
	try {
		const persisted = await app.workspaces.get(space.id);
		assert.equal(persisted.image, image);
		assert.equal(persisted.state, "Running");
		const first = await app.workspaces.list({ pageSize: 1 });
		assert.equal(first.workspaces.length, 1);
		assert.equal(first.nextAfterWorkspaceId, first.workspaces[0]?.id);
		const last = await app.workspaces.list({
			afterWorkspaceId: first.nextAfterWorkspaceId,
			pageSize: 1,
		});
		assert.equal(last.workspaces.length, 1);
		assert.equal(last.nextAfterWorkspaceId, "");
		const recordedExpiresAt = {
			seconds: BigInt(requiredEnv("AGENT_BOARD_SDK_EXPIRY_SECONDS")),
			nanos: Number(requiredEnv("AGENT_BOARD_SDK_EXPIRY_NANOS")),
		};
		assert.deepEqual(
			[...first.workspaces, ...last.workspaces],
			[space.id, seededWorkspace]
				.sort()
				.map((id) => ({ id, image, recordedExpiresAt })),
		);
		const inspected = await app.workspaces.inspect(space.id, {
			observeProvider: true,
		});
		assert.deepEqual(inspected.workspace, {
			id: space.id,
			image,
			recordedExpiresAt,
			deletionRecorded: false,
		});
		assert.ok(inspected.bindingReadAt);
		assert.equal(inspected.providerObservation.status, "present");
		assert.ok(inspected.providerObservation.checkedAt);
		assert.equal(inspected.providerObservation.providerState, "Running");
		assert.deepEqual(
			inspected.providerObservation.providerExpiresAt,
			recordedExpiresAt,
		);
		assert.equal(
			await app.workspaces.run(space.id, ["sdk-check-env"], {
				env: { SDK_TEST: "yes" },
			}),
			23,
		);
		const abortController = new AbortController();
		const command = app.workspaces.run(space.id, ["sdk-cancel"], {
			signal: abortController.signal,
		});
		try {
			assert.equal(
				(
					await fetch(requiredEnv("AGENT_BOARD_SDK_COMMAND_STARTED_URL"), {
						signal: AbortSignal.timeout(5000),
					})
				).status,
				204,
			);
		} finally {
			abortController.abort();
			await assert.rejects(command, { code: RpcStatus.CANCELLED });
		}

		const spec: TaskSpec = {
			workspaceId: space.id,
			argv: ["sdk-cancel"],
			schedule: { kind: "manual" },
			maxFailures: 1,
		};
		const cancelTask = await tasks.create(id, spec);
		const found = await tasks.get(cancelTask.id);
		assert.equal(found.spec.workspaceId, space.id);
		assert.deepEqual(found.spec.argv, spec.argv);
		assert.equal(found.spec.schedule?.kind, "manual");
		const taskPage = await tasks.list({ workspaceId: space.id });
		assert.deepEqual(
			taskPage.tasks.map(({ id, workspaceId, scheduleKind }) => ({
				id,
				workspaceId,
				scheduleKind,
			})),
			[{ id: cancelTask.id, workspaceId: space.id, scheduleKind: "manual" }],
		);
		assert.deepEqual(
			(await tasks.list({ workspaceId: `${space.id}-missing` })).tasks,
			[],
		);
		const search = await tasks.search({
			workspaceId: space.id,
			executableQuery: " CANCEL ",
		});
		assert.deepEqual(
			search.tasks.map(({ id }) => id),
			[cancelTask.id],
		);
		assert.equal(search.nextPageToken, "");
		const toCancel = await runs.start(cancelTask.id, id, Buffer.from("cancel"));
		await activeAttempt(toCancel.id);
		const temporaryApp = new AgentBoard(options);
		try {
			await assert.rejects(
				temporaryApp.execution.runs.wait(toCancel.id, {
					deadline: Date.now() + 100,
				}),
				{ code: RpcStatus.DEADLINE_EXCEEDED },
			);
		} finally {
			temporaryApp.close();
		}
		assert.equal((await runs.get(toCancel.id)).state, "running");
		const replay = await runs.startSummary(
			cancelTask.id,
			id,
			Buffer.from("cancel"),
		);
		assert.equal(replay.id, toCancel.id);
		const summary = await runs.summary(toCancel.id);
		assert.equal(summary.taskId, cancelTask.id);
		assert.equal(summary.state, "running");
		assert.ok(summary.createdAt);
		const runPage = await runs.listSummaries({ taskId: cancelTask.id });
		assert.deepEqual(
			runPage.runs.map(({ id }) => id),
			[toCancel.id],
		);
		assert.deepEqual(
			runPage.parents.map(({ id, executable }) => [id, executable]),
			[[cancelTask.id, "sdk-cancel"]],
		);
		const compactCancel = await runs.cancelSummary(toCancel.id);
		assert.equal(compactCancel.id, toCancel.id);
		assert.equal(compactCancel.state, "canceled");
		assert.ok(
			["pending", "confirmed", "unconfirmed"].includes(
				compactCancel.commandStop,
			),
		);
		assert.equal((await runs.cancel(toCancel.id)).state, "canceled");

		const topic = `${id}-signal`;
		await workload.inbox.subscribe(topic, topic);
		const task = await tasks.create(topic, {
			...spec,
			argv: ["sdk-wait-once"],
			signalSubscriptionId: topic,
			signalPublisher: { kind: "user", subjectId: "sdk-consumer" },
		});
		const input = Buffer.alloc(2 * 1024 * 1024 + 1, 0xa5);
		const checkpoint = Buffer.alloc(2 * 1024 * 1024, 0x9c);
		const run = await runs.start(task.id, topic, input);
		const attempt = await activeAttempt(run.id);
		const workerStarted = new URL(
			requiredEnv("AGENT_BOARD_SDK_WORKER_STARTED_URL"),
		);
		workerStarted.searchParams.set("run_id", attempt.runId);
		workerStarted.searchParams.set("attempt_id", attempt.attemptId);
		assert.equal(
			(await fetch(workerStarted, { signal: AbortSignal.timeout(5000) }))
				.status,
			204,
		);
		await assert.rejects(
			workload.execution.worker.checkpoint(
				attempt,
				Buffer.from("wrong principal"),
			),
			{ code: RpcStatus.PERMISSION_DENIED },
		);
		await worker.checkpoint(attempt, checkpoint);
		await worker.prepareWait(attempt, "sdk-wake");
		await worker.park(attempt, "sdk-wake");
		await assert.rejects(runs.get(run.id), {
			code: RpcStatus.RESOURCE_EXHAUSTED,
		});
		await assert.rejects(runs.wait(run.id, { maxSnapshotBytes: 256 * 1024 }), {
			code: RpcStatus.RESOURCE_EXHAUSTED,
			details: "Run snapshot exceeds maxSnapshotBytes",
		});
		const snapshot = runs.read(run.id, "checkpoint");
		assert.deepEqual(
			(await snapshot.next()).value,
			checkpoint.subarray(0, 256 * 1024),
		);
		await snapshot.return(undefined);
		await app.inbox.publish(
			topic,
			topic,
			Buffer.from(
				JSON.stringify({
					run_id: run.id,
					wait_key: "sdk-wake",
					payload: { ready: true },
				}),
			),
		);
		const completed = await runs.wait(run.id, { pollIntervalMs: 50 });
		assert.equal(completed.id, run.id);
		assert.equal(completed.state, "succeeded");
		assert.equal(completed.exitCode, 0);
		assert.deepEqual(completed.input, input);
		assert.deepEqual(completed.checkpoint, checkpoint);
		assert.deepEqual(JSON.parse(completed.signalPayload.toString()), {
			ready: true,
		});
		const attempts = await runs.listAttempts(run.id);
		assert.equal(attempts.length, 2);
		assert.equal(attempts[0].id, attempt.attemptId);
		assert.deepEqual(
			attempts.map(({ number }) => number),
			[1, 2],
		);
		assert.equal(attempts[0].resumedAsAttempt, 2);
		assert.equal(attempts[0].retriedAsAttempt, 0);
		await assert.rejects(worker.prepareWait(attempt, "sdk-wake"), {
			code: RpcStatus.FAILED_PRECONDITION,
		});
	} finally {
		await app.workspaces.delete(space.id);
	}
	await assert.rejects(app.workspaces.get(space.id), {
		code: RpcStatus.NOT_FOUND,
	});
	const recorded = await app.workspaces.inspect(space.id);
	assert.equal(recorded.workspace.id, space.id);
	assert.equal(recorded.workspace.deletionRecorded, true);
	assert.deepEqual(recorded.workspace.recordedExpiresAt, space.expiresAt);
	assert.equal(recorded.providerObservation.status, "not_queried");
	assert.equal(recorded.providerObservation.checkedAt, undefined);
	const observed = await app.workspaces.inspect(space.id, {
		observeProvider: true,
	});
	assert.deepEqual(observed.workspace, recorded.workspace);
	assert.equal(observed.providerObservation.status, "absent");
	assert.ok(observed.providerObservation.checkedAt);
	const ambiguous = {
		operationId: `${id}-lost-create-reply`,
		image: "sdk:lost-create-reply",
	};
	await assert.rejects(
		app.workspaces.temporary(ambiguous, async () =>
			assert.fail("temporary operation ran without a Workspace ID"),
		),
		{ code: RpcStatus.FAILED_PRECONDITION },
	);
	const reconciled = await app.workspaces.create(ambiguous);
	assert.equal(reconciled.image, ambiguous.image);
	await app.workspaces.delete(reconciled.id);

	const remaining = await app.workspaces.list();
	assert.deepEqual(
		remaining.workspaces.map(({ id }) => id),
		[seededWorkspace],
	);
	assert.equal(remaining.nextAfterWorkspaceId, "");
} finally {
	app.close();
	workload.close();
}
