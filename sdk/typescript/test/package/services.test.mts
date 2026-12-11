import { readFileSync } from "node:fs";
import {
	AgentBoard,
	type AgentBoardOptions,
	type Delivery,
	RpcError,
	RpcStatus,
	type WorkspaceCreatePolicySpec,
	executionWorkloadAssignment,
} from "@agent-board/sdk";
import { assert, expect, test } from "vitest";

function env(name: string): string {
	const value = process.env[name];
	if (!value) throw new Error(`Missing fixture input ${name}`);
	return value;
}

function requireDelivery(delivery: Delivery | undefined): Delivery {
	assert(delivery, "expected the published message to be claimable");
	return delivery;
}

test("Inbox", async () => {
	const namespace = env("SDK_E2E_NAMESPACE");
	const endpoint = {
		address: env("SDK_INBOX_ENDPOINT"),
		tls: readFileSync(env("SDK_INBOX_CA")),
		timeoutMs: 3000,
	};
	const operatorToken = env("SDK_OPERATOR_TOKEN");
	const workloadToken = env("SDK_WORKLOAD_TOKEN");
	const options = (token: string): AgentBoardOptions => ({
		namespace,
		roles: { inbox: { ...endpoint, token } },
	});
	const operator = new AgentBoard(options(operatorToken));
	const worker = new AgentBoard(options(workloadToken));
	const subscriptionId = "typescript-subscription";
	const topic = "typescript-topic";
	const messageId = "typescript-message";
	const payload = Buffer.from([0, 255, 128, 65]);
	try {
		await expect(
			operator.inbox.registerSubscriptionWithReceipt(
				topic,
				subscriptionId,
				"worker",
			),
		).resolves.toEqual({ subscriptionId });
		await expect(worker.inbox.claim(subscriptionId)).resolves.toBeUndefined();
		await expect(
			operator.inbox.publishWithReceipt(topic, messageId, payload),
		).resolves.toEqual({ messageId });
		await expect(operator.inbox.claim(subscriptionId)).rejects.toMatchObject({
			code: RpcStatus.PERMISSION_DENIED,
		});
		const delivery = requireDelivery(await worker.inbox.claim(subscriptionId));
		expect(delivery).toMatchObject({
			namespace,
			subscriptionId,
			messageId,
			publisherSubjectId: "operator",
			publisherKind: "user",
			payload,
		});
		await delivery.ack();
		await expect(
			operator.inbox.getDelivery(subscriptionId, delivery.deliveryId),
		).resolves.toMatchObject({
			delivery: { deliveryId: delivery.deliveryId, messageId, state: "acked" },
		});
		await expect(delivery.ack()).rejects.toMatchObject({
			code: RpcStatus.FAILED_PRECONDITION,
		});
		await expect(worker.inbox.claim(subscriptionId)).resolves.toBeUndefined();

		const rejectedMessageId = "typescript-rejected-message";
		await operator.inbox.publish(topic, rejectedMessageId, payload);
		const rejected = requireDelivery(await worker.inbox.claim(subscriptionId));
		expect(rejected.messageId).toBe(rejectedMessageId);
		await rejected.reject("not accepted");
		await expect(
			operator.inbox.getDelivery(subscriptionId, rejected.deliveryId),
		).resolves.toMatchObject({
			delivery: { deliveryId: rejected.deliveryId, state: "rejected" },
			rejectionReason: "not accepted",
		});
		const first = await operator.inbox.listDeliveries(subscriptionId, {
			pageSize: 1,
		});
		expect(first.deliveries).toHaveLength(1);
		expect(first.nextAfterDeliveryId).toBe(first.deliveries[0].deliveryId);
		const last = await operator.inbox.listDeliveries(subscriptionId, {
			pageSize: 1,
			afterDeliveryId: first.nextAfterDeliveryId,
		});
		expect(last.deliveries).toHaveLength(1);
		expect(last.nextAfterDeliveryId).toBe("");
		expect(
			new Map(
				[...first.deliveries, ...last.deliveries].map(
					({ deliveryId, state }) => [deliveryId, state],
				),
			),
		).toEqual(
			new Map([
				[delivery.deliveryId, "acked"],
				[rejected.deliveryId, "rejected"],
			]),
		);

		const closeMessageId = "typescript-close-message";
		await operator.inbox.publish(topic, closeMessageId, payload);
		const holder = new AgentBoard(options(workloadToken));
		const held = requireDelivery(
			await holder.inbox.claim(subscriptionId).finally(() => holder.close()),
		);
		expect(held).toMatchObject({ subscriptionId, messageId: closeMessageId });
		// Inspection classifies a live lease as pending; a second claim detects release.
		await expect(worker.inbox.claim(subscriptionId)).resolves.toBeUndefined();
		await expect(
			operator.inbox.getDelivery(subscriptionId, held.deliveryId),
		).resolves.toMatchObject({
			delivery: {
				deliveryId: held.deliveryId,
				messageId: closeMessageId,
				state: "pending",
			},
		});
	} finally {
		worker.close();
		operator.close();
	}
}, 15_000);

test("Assignment", async () => {
	const namespace = env("SDK_E2E_NAMESPACE");
	const app = new AgentBoard({
		namespace,
		address: "127.0.0.1:1",
		token: "wrong-default",
		tls: false,
		roles: {
			execution: {
				address: env("SDK_ASSIGNMENT_ENDPOINT"),
				token: env("SDK_OPERATOR_TOKEN"),
				tls: readFileSync(env("SDK_ASSIGNMENT_CA")),
				timeoutMs: 3000,
			},
		},
	});
	const ownerId = "owner";
	const empty = { namespace, ownerId, workloadId: "", revision: 0n };
	const assigned = { ...empty, workloadId: "worker", revision: 1n };
	const cleared = { ...empty, revision: 2n };
	const { WorkloadAssignmentAction } = executionWorkloadAssignment;
	const { execution } = app;
	try {
		await expect(execution.getWorkloadAssignment(ownerId)).resolves.toEqual(
			empty,
		);
		await expect(
			execution.setWorkloadAssignment(ownerId, "worker", "typescript-set", 0n),
		).resolves.toEqual({
			requestId: "typescript-set",
			expectedRevision: 0n,
			action: WorkloadAssignmentAction.WORKLOAD_ASSIGNMENT_ACTION_SET,
			assignment: assigned,
		});
		const stale = execution.clearWorkloadAssignment(
			ownerId,
			"typescript-stale",
			0n,
		);
		await expect(stale).rejects.toBeInstanceOf(RpcError);
		await expect(stale).rejects.toMatchObject({ code: RpcStatus.ABORTED });
		await expect(execution.getWorkloadAssignment(ownerId)).resolves.toEqual(
			assigned,
		);
		await expect(
			execution.clearWorkloadAssignment(ownerId, "typescript-clear", 1n),
		).resolves.toEqual({
			requestId: "typescript-clear",
			expectedRevision: 1n,
			action: WorkloadAssignmentAction.WORKLOAD_ASSIGNMENT_ACTION_CLEAR,
			assignment: cleared,
		});
		await expect(execution.getWorkloadAssignment(ownerId)).resolves.toEqual(
			cleared,
		);
	} finally {
		app.close();
	}
}, 15_000);

test("Workspace policy", async () => {
	const namespace = env("SDK_POLICY_NAMESPACE");
	const endpoint = {
		address: env("SDK_POLICY_ENDPOINT"),
		tls: readFileSync(env("SDK_POLICY_CA")),
		timeoutMs: 3000,
	};
	const operatorToken = env("SDK_POLICY_OPERATOR_TOKEN");
	const guestToken = env("SDK_POLICY_GUEST_TOKEN");
	const operator = new AgentBoard({
		...endpoint,
		token: operatorToken,
		namespace,
	});
	const guest = new AgentBoard({ ...endpoint, token: guestToken, namespace });
	const other = new AgentBoard({
		...endpoint,
		token: operatorToken,
		namespace: "east",
	});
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
		await expect(workspaces.getCreatePolicy()).resolves.toBeUndefined();
		await expect(
			guest.workspaces.setCreatePolicy("denied", 0n, updated),
		).rejects.toMatchObject({ code: RpcStatus.PERMISSION_DENIED });
		await expect(
			other.workspaces.setCreatePolicy("wrong-namespace", 0n, updated),
		).rejects.toMatchObject({ code: RpcStatus.PERMISSION_DENIED });
		await expect(workspaces.getCreatePolicy()).resolves.toBeUndefined();
		const first = await workspaces.setCreatePolicy("initialize", 0n, initial);
		expect(first).toEqual({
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
		expect(second.policy).toEqual({ revision: 2n, spec: updated });
		await expect(
			workspaces.setCreatePolicy("initialize", 0n, initial),
		).resolves.toEqual(first);
		await expect(workspaces.getCreatePolicy()).resolves.toEqual(second.policy);
	} finally {
		operator.close();
		guest.close();
		other.close();
	}
}, 15_000);
