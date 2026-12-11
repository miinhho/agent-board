import { Server, ServerCredentials, status } from "@grpc/grpc-js";
import { expect, onTestFinished, test } from "vitest";
import {
	AgentBoard,
	execution,
	gateway,
	inbox,
	workspace,
} from "../../src/index.js";

async function connectPeer(peer: Server): Promise<AgentBoard> {
	onTestFinished(() => peer.forceShutdown());
	const port = await new Promise<number>((resolve, reject) => {
		peer.bindAsync(
			"127.0.0.1:0",
			ServerCredentials.createInsecure(),
			(error, port) => {
				if (error) reject(error);
				else resolve(port);
			},
		);
	});
	const client = new AgentBoard({
		namespace: "test",
		address: `127.0.0.1:${port}`,
		tls: false,
		token: "test-token",
	});
	onTestFinished(() => client.close());
	return client;
}

test("capability failure resolves with its payload, while a gRPC failure rejects", async () => {
	const peer = new Server();
	const failure = Buffer.from('{"error":"invalid input"}');
	peer.addService(gateway.GatewayServiceService, {
		invokeCapability({ request }, reply) {
			if (request.capabilityId === "known") {
				reply(null, { failed: true, outputJson: failure });
			} else {
				reply({ code: status.NOT_FOUND, details: "unknown capability" });
			}
		},
	} satisfies Pick<gateway.GatewayServiceServer, "invokeCapability">);
	const client = await connectPeer(peer);
	const input = {};

	await expect(
		client.gateway.capabilities.invoke("known", "r1", input),
	).resolves.toEqual({
		failed: true,
		output: { error: "invalid input" },
	});
	await expect(
		client.gateway.capabilities.invoke("unknown", "r1", input),
	).rejects.toMatchObject({
		code: status.NOT_FOUND,
		details: "unknown capability",
	});
});

test("claim distinguishes an empty subscription from permission denied", async () => {
	const peer = new Server();
	peer.addService(inbox.InboxServiceService, {
		claim({ request }, reply) {
			if (request.subscriptionId === "empty")
				reply(null, { delivery: undefined });
			else
				reply({
					code: status.PERMISSION_DENIED,
					details: "not your subscription",
				});
		},
	} satisfies Pick<inbox.InboxServiceServer, "claim">);
	const client = await connectPeer(peer);

	await expect(client.inbox.claim("empty")).resolves.toBeUndefined();
	await expect(client.inbox.claim("private")).rejects.toMatchObject({
		code: status.PERMISSION_DENIED,
		details: "not your subscription",
	});
});

test("breaking from readRun cancels the still-open RPC before closing the client", async () => {
	const peer = new Server();
	const bytes = Buffer.from([0, 255, 128, 65]);
	let namespace: string | undefined;
	const cancelled = new Promise<void>((resolve) => {
		peer.addService(execution.ExecutionServiceService, {
			readRun(call) {
				namespace = call.request.namespace;
				call.once("cancelled", resolve);
				call.write({ data: bytes });
				// Keep the response open so only the consumer can release it.
			},
		} satisfies Pick<execution.ExecutionServiceServer, "readRun">);
	});
	const client = await connectPeer(peer);

	let received: Buffer | undefined;
	for await (const chunk of client.execution.runs.read("run-1", "input")) {
		received = chunk;
		break;
	}
	await cancelled;
	expect(received).toEqual(bytes);
	expect(namespace).toBe("test");
});

test("Gateway rejects unsafe JSON numbers without sending lossy arguments", async () => {
	const peer = new Server();
	peer.addService(gateway.GatewayServiceService, {
		callTool({ request }, reply) {
			const response =
				request.alias === "overflow"
					? '{"content":[],"structuredContent":{"large":9007199254740993}}'
					: '{"content":[],"structuredContent":{"tiny":1e-400}}';
			reply(null, { resultJson: Buffer.from(response) });
		},
	} satisfies Pick<gateway.GatewayServiceServer, "callTool">);
	const {
		gateway: { tools },
	} = await connectPeer(peer);
	await expect(
		tools.call("demo", "ignored", {
			overflow: Number.MAX_SAFE_INTEGER + 1,
		}),
	).rejects.toThrow(RangeError);
	await expect(tools.call("demo", "overflow", {})).rejects.toMatchObject({
		code: status.DATA_LOSS,
	});
	await expect(tools.call("demo", "underflow", {})).rejects.toMatchObject({
		code: status.DATA_LOSS,
	});
});

test("wait rejects interrupted or mismatched terminal snapshots", async () => {
	const peer = new Server();
	peer.addService(execution.ExecutionServiceService, {
		getRun(_call, reply) {
			reply({ code: status.RESOURCE_EXHAUSTED, details: "unary too large" });
		},
		readRun(call) {
			const data = Buffer.from(
				execution.Run.encode(
					execution.Run.create({ id: "oversized", state: "succeeded" }),
				).finish(),
			);
			if (call.request.runId === "mismatched") {
				call.write({ data });
				call.end();
				return;
			}
			call.write({ data }, () =>
				call.emit("error", {
					code: status.UNAVAILABLE,
					details: "stream interrupted",
				}),
			);
		},
	} satisfies Pick<execution.ExecutionServiceServer, "getRun" | "readRun">);
	const {
		execution: { runs },
	} = await connectPeer(peer);
	await expect(runs.wait("oversized")).rejects.toMatchObject({
		code: status.UNAVAILABLE,
		details: "stream interrupted",
	});
	await expect(runs.wait("mismatched")).rejects.toMatchObject({
		code: status.DATA_LOSS,
	});
});

test("temporary preserves errors and only cleans up an identified Workspace", async () => {
	const peer = new Server();
	const deletions: string[] = [];
	peer.addService(workspace.WorkspaceServiceService, {
		createWorkspace({ request }, reply) {
			if (request.operationId === "ambiguous") {
				reply({
					code: status.FAILED_PRECONDITION,
					details: "create outcome unknown",
				});
				return;
			}
			reply(null, {
				workspace: {
					id: "allocated",
					image: request.image,
					state: "Running",
					expiresAt: undefined,
				},
			});
		},
		deleteWorkspace({ request }, reply) {
			deletions.push(request.workspaceId);
			reply({
				code:
					request.workspaceId === "allocated"
						? status.PERMISSION_DENIED
						: status.NOT_FOUND,
				details: "cleanup refused",
			});
		},
	} satisfies Pick<
		workspace.WorkspaceServiceServer,
		"createWorkspace" | "deleteWorkspace"
	>);
	const { workspaces } = await connectPeer(peer);
	const controller = new AbortController();
	const primary = new Error("work failed");
	await expect(
		workspaces.temporary(
			{ operationId: "operation", image: "test" },
			async () => {
				controller.abort();
				throw primary;
			},
			{ signal: controller.signal },
		),
	).rejects.toMatchObject({
		errors: [
			primary,
			{ code: status.PERMISSION_DENIED, details: "cleanup refused" },
		],
	});
	await expect(
		workspaces.temporary(
			{ operationId: "ambiguous", image: "test" },
			async () => {
				throw new Error("operation called without a Workspace ID");
			},
		),
	).rejects.toMatchObject({
		code: status.FAILED_PRECONDITION,
		details: "create outcome unknown",
	});
	expect(deletions).toEqual(["allocated"]);
});

test("Run IDs request the next cursor only when the current page is consumed", async () => {
	const peer = new Server();
	const cursors: string[] = [];
	peer.addService(execution.ExecutionServiceService, {
		listRunIds({ request }, reply) {
			cursors.push(request.afterRunId);
			switch (request.afterRunId) {
				case "":
					reply(null, {
						runIds: ["first", "second"],
						nextAfterRunId: "second",
					});
					break;
				case "second":
					reply(null, { runIds: ["third"], nextAfterRunId: "third" });
					break;
				default:
					reply({ code: status.INTERNAL, details: "unexpected prefetch" });
			}
		},
	} satisfies Pick<execution.ExecutionServiceServer, "listRunIds">);
	const {
		execution: { runs },
	} = await connectPeer(peer);
	const ids = runs.ids("task", { pageSize: 2 });
	expect(cursors).toEqual([]);
	const received: string[] = [];
	for await (const id of ids) {
		received.push(id);
		if (id === "second") expect(cursors).toEqual([""]);
		if (id === "third") break;
	}
	expect(received).toEqual(["first", "second", "third"]);
	expect(cursors).toEqual(["", "second"]);
});
