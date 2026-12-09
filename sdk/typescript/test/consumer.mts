import assert from "node:assert/strict";
import {
	credentials,
	Metadata,
	Server,
	ServerCredentials,
	status,
	type handleUnaryCall,
} from "@grpc/grpc-js";
import { execution, gateway, inbox, workspace } from "@agent-board/sdk";
import {
	ExecutionServiceClient,
	ListRunsResponse,
} from "@agent-board/sdk/execution/v1";
import { GatewayServiceClient } from "@agent-board/sdk/gateway/v1";
import { InboxServiceClient } from "@agent-board/sdk/inbox/v1";
import { WorkspaceServiceClient } from "@agent-board/sdk/workspace/v1";

assert.equal(execution.ExecutionServiceClient, ExecutionServiceClient);
assert.equal(gateway.GatewayServiceClient, GatewayServiceClient);
assert.equal(inbox.InboxServiceClient, InboxServiceClient);
assert.equal(workspace.WorkspaceServiceClient, WorkspaceServiceClient);

// Independent wire fixture: two runs, opaque input, a timestamp whose int64
// exceeds JS's safe integer range, and an explicitly present zero exit code.
const requestWire = Buffer.from("0a067461736b2d31", "hex"); // task-1
const missingWire = Buffer.from("0a076d697373696e67", "hex"); // missing
const responseWire = Buffer.from(
	"0a1a0a036f6e65220400ff80414a0b08818080808080801010015800" + "0a050a0374776f",
	"hex",
);
const wire = (data: Buffer) => data;
const listRuns: handleUnaryCall<Buffer, Buffer> = ({ request }, callback) => {
	if (request.equals(requestWire)) {
		callback(null, responseWire);
	} else if (request.equals(missingWire)) {
		callback({ code: status.NOT_FOUND, details: "no matching task" });
	} else {
		callback({
			code: status.INVALID_ARGUMENT,
			details: "unexpected protobuf request",
		});
	}
};

const peer = new Server();
peer.addService(
	{
		listRuns: {
			path: "/execution.v1.ExecutionService/ListRuns",
			requestStream: false,
			responseStream: false,
			requestSerialize: wire,
			requestDeserialize: wire,
			responseSerialize: wire,
			responseDeserialize: wire,
		},
	},
	{ listRuns },
);
try {
	const port = await new Promise<number>((resolve, reject) => {
		peer.bindAsync(
			"127.0.0.1:0",
			ServerCredentials.createInsecure(),
			(err, port) => {
				if (err) reject(err);
				else resolve(port);
			},
		);
	});
	const client = new ExecutionServiceClient(
		`127.0.0.1:${port}`,
		credentials.createInsecure(),
	);
	const metadata = new Metadata();
	const list = (taskId: string) =>
		new Promise<ListRunsResponse>((resolve, reject) => {
			client.listRuns(
				{ taskId },
				metadata,
				{ deadline: Date.now() + 3000 },
				(err, response) => {
					if (err) reject(err);
					else resolve(response);
				},
			);
		});
	try {
		const result = await list("task-1");
		assert.deepEqual(
			result.runs.map((run) => run.id),
			["one", "two"],
		);
		assert.deepEqual(result.runs[0].input, Buffer.from([0, 255, 128, 65]));
		assert.deepEqual(result.runs[0].deadline, {
			seconds: 9007199254740993n,
			nanos: 1,
		});
		assert.equal(result.runs[0].exitCode, 0);
		assert.equal(result.runs[1].exitCode, undefined);
		assert.deepEqual(
			Buffer.from(ListRunsResponse.encode(result).finish()),
			responseWire,
		);
		await assert.rejects(list("missing"), {
			code: status.NOT_FOUND,
			details: "no matching task",
		});
	} finally {
		client.close();
	}
} finally {
	peer.forceShutdown();
}
