import assert from "node:assert/strict";
import {
	AgentBoard,
	AttemptReason,
	Runs,
	Tasks,
	Worker,
	execution,
	gateway,
	inbox,
	workspace,
	type ManagedMcpTarget,
	type WorkspaceInspection,
} from "@agent-board/sdk";
import {
	ExecutionServiceClient,
	ListRunsResponse,
} from "@agent-board/sdk/execution/v1";
import { GatewayServiceClient } from "@agent-board/sdk/gateway/v1";
import { InboxServiceClient } from "@agent-board/sdk/inbox/v1";
import {
	ListWorkspacesResponse,
	WorkspaceServiceClient,
} from "@agent-board/sdk/workspace/v1";
import {
	type handleUnaryCall,
	Server,
	ServerCredentials,
	status,
} from "@grpc/grpc-js";

assert.equal(execution.ExecutionServiceClient, ExecutionServiceClient);
assert.equal(AttemptReason, execution.AttemptReason);
assert.equal(gateway.GatewayServiceClient, GatewayServiceClient);
assert.equal(inbox.InboxServiceClient, InboxServiceClient);
assert.equal(workspace.WorkspaceServiceClient, WorkspaceServiceClient);

// Old raw consumers can still construct and encode the original list summary.
const workspaceList: ListWorkspacesResponse = {
	workspaces: [{ id: "space", image: "fixture", recordedExpiresAt: undefined }],
	nextAfterWorkspaceId: "",
};
assert.deepEqual(
	Buffer.from(ListWorkspacesResponse.encode(workspaceList).finish()),
	Buffer.from("0a100a057370616365120766697874757265", "hex"),
);

// Independent wire fixture: two runs, opaque input, a timestamp whose int64
// exceeds JS's safe integer range, and an explicitly present zero exit code.
const requestWire = Buffer.from("0a067461736b2d31a2060474657374", "hex"); // task-1, test
const missingWire = Buffer.from("0a076d697373696e67a2060474657374", "hex"); // missing, test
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

const catalogRequest = Buffer.from("a2060474657374", "hex"); // namespace: test
// The same capability ID has an unversioned MCP target and a versioned command target.
const catalogResponse = Buffer.from(
	"0a140a04647261771a0c0a036d637012057061696e74" +
		"0a180a046472617712027632220c0a0672656e64657212027231",
	"hex",
);
const listManagedMcpTargets: handleUnaryCall<Buffer, Buffer> = (
	{ request },
	callback,
) => {
	if (!request.equals(catalogRequest)) {
		callback({
			code: status.INVALID_ARGUMENT,
			details: "unexpected catalog namespace",
		});
		return;
	}
	callback(null, catalogResponse);
};

const inspectRequest = Buffer.from("0a0573706163651001a2060474657374", "hex");
const inspectResponse = Buffer.from(
	"0a1f0a0573706163651207666978747572651a0b088180808080808010100b2001" +
		"120b088180808080808010100c1a0f084d120b088180808080808010100d",
	"hex",
);
const inspectWorkspace: handleUnaryCall<Buffer, Buffer> = (
	{ request },
	callback,
) => {
	if (!request.equals(inspectRequest)) {
		callback({
			code: status.INVALID_ARGUMENT,
			details: "unexpected Workspace inspection request",
		});
		return;
	}
	callback(null, inspectResponse);
};

const inspectionRequest = Buffer.from(
	"a20604746573740a046472617712027632",
	"hex",
);
const inspectionResponse = Buffer.from(
	"0a0c0a0672656e6465721202723110043001",
	"hex",
);
const inspectCommandRevision: handleUnaryCall<Buffer, Buffer> = (
	{ request },
	callback,
) => {
	if (!request.equals(inspectionRequest)) {
		callback({
			code: status.INVALID_ARGUMENT,
			details: "unexpected exact inspection selection",
		});
		return;
	}
	callback(null, inspectionResponse);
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
peer.addService(
	{
		listManagedMcpTargets: {
			path: "/gateway.v1.GatewayService/ListManagedMcpTargets",
			requestStream: false,
			responseStream: false,
			requestSerialize: wire,
			requestDeserialize: wire,
			responseSerialize: wire,
			responseDeserialize: wire,
		},
		inspectCommandRevision: {
			path: "/gateway.v1.GatewayService/InspectCommandRevision",
			requestStream: false,
			responseStream: false,
			requestSerialize: wire,
			requestDeserialize: wire,
			responseSerialize: wire,
			responseDeserialize: wire,
		},
	},
	{ listManagedMcpTargets, inspectCommandRevision },
);
peer.addService(
	{
		inspectWorkspace: {
			path: "/workspace.v1.WorkspaceService/InspectWorkspace",
			requestStream: false,
			responseStream: false,
			requestSerialize: wire,
			requestDeserialize: wire,
			responseSerialize: wire,
			responseDeserialize: wire,
		},
	},
	{ inspectWorkspace },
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
	const client = new AgentBoard({
		namespace: "test",
		roles: {
			execution: { address: `127.0.0.1:${port}`, tls: false, timeoutMs: 3000 },
			gateway: { address: `127.0.0.1:${port}`, tls: false, timeoutMs: 3000 },
			workspaces: { address: `127.0.0.1:${port}`, tls: false, timeoutMs: 3000 },
		},
	});
	try {
		assert.ok(client.execution.tasks instanceof Tasks);
		assert.ok(client.execution.runs instanceof Runs);
		assert.ok(client.execution.worker instanceof Worker);
		const runs = await client.execution.runs.list("task-1");
		assert.deepEqual(
			runs.map((run) => run.id),
			["one", "two"],
		);
		assert.deepEqual(runs[0].input, Buffer.from([0, 255, 128, 65]));
		assert.deepEqual(runs[0].deadline, {
			seconds: 9007199254740993n,
			nanos: 1,
		});
		assert.equal(runs[0].exitCode, 0);
		assert.equal(runs[1].exitCode, undefined);
		assert.deepEqual(
			Buffer.from(
				ListRunsResponse.encode(ListRunsResponse.decode(responseWire)).finish(),
			),
			responseWire,
		);
		await assert.rejects(client.execution.runs.list("missing"), {
			code: status.NOT_FOUND,
			details: "no matching task",
		});
		const targets: ManagedMcpTarget[] =
			await client.gateway.admin.capabilities.listManagedMcpTargets();
		assert.deepEqual(targets, [
			{
				capabilityId: "draw",
				revision: "",
				target: { kind: "mcpUpstream", upstreamId: "mcp", tool: "paint" },
			},
			{
				capabilityId: "draw",
				revision: "v2",
				target: { kind: "command", id: "render", revision: "r1" },
			},
		]);
		const inspection: WorkspaceInspection = await client.workspaces.inspect(
			"space",
			{ observeProvider: true },
		);
		const seconds = 9007199254740993n;
		assert.deepEqual(inspection, {
			workspace: {
				id: "space",
				image: "fixture",
				recordedExpiresAt: { seconds, nanos: 11 },
				deletionRecorded: true,
			},
			bindingReadAt: { seconds, nanos: 12 },
			providerObservation: {
				status: "unknown",
				checkedAt: { seconds, nanos: 13 },
				providerState: "",
				providerExpiresAt: undefined,
			},
		});
		assert.deepEqual(
			await client.gateway.admin.capabilities.inspectCommandRevision(
				"draw",
				"v2",
			),
			{
				command: { id: "render", revision: "r1" },
				deployment: { kind: "remoteWorkspaceRoute" },
				invocationAllowed: true,
			},
		);
	} finally {
		client.close();
	}
} finally {
	peer.forceShutdown();
}
