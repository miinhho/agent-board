import { Server, ServerCredentials, status } from "@grpc/grpc-js";
import { expect, onTestFinished, test } from "vitest";
import { Client, execution, gateway, inbox, RunPart } from "../../src/index.js";

async function connectPeer(peer: Server): Promise<Client> {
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
	const client = Client.insecure(`127.0.0.1:${port}`, "test-token");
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
	const input = Buffer.from("{}");

	await expect(client.invokeCapability("known", "r1", input)).resolves.toEqual({
		failed: true,
		outputJson: failure,
	});
	await expect(
		client.invokeCapability("unknown", "r1", input),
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

	await expect(client.claim("empty")).resolves.toBeUndefined();
	await expect(client.claim("private")).rejects.toMatchObject({
		code: status.PERMISSION_DENIED,
		details: "not your subscription",
	});
});

test("breaking from readRun cancels the still-open RPC before closing the client", async () => {
	const peer = new Server();
	const bytes = Buffer.from([0, 255, 128, 65]);
	const cancelled = new Promise<void>((resolve) => {
		peer.addService(execution.ExecutionServiceService, {
			readRun(call) {
				call.once("cancelled", resolve);
				call.write({ data: bytes });
				// Keep the response open so only the consumer can release it.
			},
		} satisfies Pick<execution.ExecutionServiceServer, "readRun">);
	});
	const client = await connectPeer(peer);

	let received: Buffer | undefined;
	for await (const chunk of client.readRun("run-1", RunPart.RUN_PART_INPUT)) {
		received = chunk;
		break;
	}
	await cancelled;
	expect(received).toEqual(bytes);
});
