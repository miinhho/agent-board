import { createRequire } from "node:module";
import {
	AgentBoard,
	AttemptReason,
	type ManagedMcpTarget,
	RpcError,
	RpcStatus,
	type Run,
	type Timestamp,
	execution,
	gateway,
	inbox,
	workspace,
} from "@agent-board/sdk";
import { AccessManagementServiceClient } from "@agent-board/sdk/access/v1";
import {
	ExecutionServiceClient,
	ListRunsResponse,
} from "@agent-board/sdk/execution/v1";
import { GatewayServiceClient } from "@agent-board/sdk/gateway/v1";
import { InboxServiceClient } from "@agent-board/sdk/inbox/v1";
import {
	InspectWorkspaceRequest,
	InspectWorkspaceResponse,
	ListWorkspacesResponse,
	WorkspaceServiceClient,
} from "@agent-board/sdk/workspace/v1";
import {
	Server,
	ServerCredentials,
	type handleUnaryCall,
	status,
} from "@grpc/grpc-js";
import { expect, expectTypeOf, test } from "vitest";

const require = createRequire(import.meta.url);

test("installed root and v1 subpaths resolve from ESM and CommonJS", () => {
	expect(require("@agent-board/sdk").AgentBoard).toBe(AgentBoard);
	expect(
		require("@agent-board/sdk/access/v1").AccessManagementServiceClient,
	).toBe(AccessManagementServiceClient);
	expect(require("@agent-board/sdk/execution/v1").ExecutionServiceClient).toBe(
		ExecutionServiceClient,
	);
	expect(require("@agent-board/sdk/gateway/v1").GatewayServiceClient).toBe(
		GatewayServiceClient,
	);
	expect(require("@agent-board/sdk/inbox/v1").InboxServiceClient).toBe(
		InboxServiceClient,
	);
	expect(require("@agent-board/sdk/workspace/v1").WorkspaceServiceClient).toBe(
		WorkspaceServiceClient,
	);

	expect(execution.ExecutionServiceClient).toBe(ExecutionServiceClient);
	expect(execution.AttemptReason).toBe(AttemptReason);
	expect(gateway.GatewayServiceClient).toBe(GatewayServiceClient);
	expect(inbox.InboxServiceClient).toBe(InboxServiceClient);
	expect(workspace.WorkspaceServiceClient).toBe(WorkspaceServiceClient);
});

test("installed Workspace declarations still encode a legacy list summary", () => {
	const response: ListWorkspacesResponse = {
		workspaces: [
			{ id: "space", image: "fixture", recordedExpiresAt: undefined },
		],
		nextAfterWorkspaceId: "",
	};
	expect(Buffer.from(ListWorkspacesResponse.encode(response).finish())).toEqual(
		Buffer.from("0a100a057370616365120766697874757265", "hex"),
	);
});

test("installed Workspace codecs retain binding and observation wire fields", () => {
	const request: InspectWorkspaceRequest = {
		workspaceId: "space",
		observeProvider: true,
		namespace: "test",
	};
	expect(Buffer.from(InspectWorkspaceRequest.encode(request).finish())).toEqual(
		Buffer.from("0a0573706163651001a2060474657374", "hex"),
	);
	const encoded = Buffer.from(
		"0a1f0a0573706163651207666978747572651a0b088180808080808010100b2001" +
			"120b088180808080808010100c1a0f084d120b088180808080808010100d",
		"hex",
	);
	const seconds = 9007199254740993n;
	expect(InspectWorkspaceResponse.decode(encoded)).toEqual({
		workspace: {
			id: "space",
			image: "fixture",
			recordedExpiresAt: { seconds, nanos: 11 },
			deletionRecorded: true,
		},
		bindingReadAt: { seconds, nanos: 12 },
		providerObservation: {
			status: 77, // Unknown enum values stay on the wire.
			checkedAt: { seconds, nanos: 13 },
			providerState: "",
			providerExpiresAt: undefined,
		},
	});
});

test("installed Execution and Gateway clients exchange protobuf bytes and gRPC status", async () => {
	// Independent wire fixture: opaque bytes, an int64 beyond JS's safe range,
	// and a present zero exit code distinct from an omitted exit code.
	const requestWire = Buffer.from("0a067461736b2d31a2060474657374", "hex");
	const missingWire = Buffer.from("0a076d697373696e67a2060474657374", "hex");
	const responseWire = Buffer.from(
		"0a1a0a036f6e65220400ff80414a0b088180808080808010100158000a050a0374776f",
		"hex",
	);
	function fixture(
		requestHex: string,
		responseHex: string,
	): handleUnaryCall<Buffer, Buffer> {
		const expected = Buffer.from(requestHex, "hex");
		const response = Buffer.from(responseHex, "hex");
		return ({ request }, callback) => {
			if (request.equals(expected)) callback(null, response);
			else
				callback({
					code: status.INVALID_ARGUMENT,
					details: "unexpected protobuf request",
				});
		};
	}
	const listRuns: handleUnaryCall<Buffer, Buffer> = ({ request }, callback) => {
		if (request.equals(requestWire)) callback(null, responseWire);
		else if (request.equals(missingWire))
			callback({ code: status.NOT_FOUND, details: "no matching task" });
		else
			callback({
				code: status.INVALID_ARGUMENT,
				details: "unexpected protobuf request",
			});
	};
	const peer = new Server();
	const wire = (data: Buffer) => data;
	const unary = (path: string) => ({
		path,
		requestStream: false,
		responseStream: false,
		requestSerialize: wire,
		requestDeserialize: wire,
		responseSerialize: wire,
		responseDeserialize: wire,
	});
	peer.addService(
		{ listRuns: unary("/execution.v1.ExecutionService/ListRuns") },
		{ listRuns },
	);
	peer.addService(
		{
			listManagedMcpTargets: unary(
				"/gateway.v1.GatewayService/ListManagedMcpTargets",
			),
			inspectCommandRevision: unary(
				"/gateway.v1.GatewayService/InspectCommandRevision",
			),
		},
		{
			listManagedMcpTargets: fixture(
				"a2060474657374",
				"0a140a04647261771a0c0a036d637012057061696e74" +
					"0a180a046472617712027632220c0a0672656e64657212027231",
			),
			inspectCommandRevision: fixture(
				"a20604746573740a046472617712027632",
				"0a0c0a0672656e6465721202723110043001",
			),
		},
	);
	try {
		const port = await new Promise<number>((resolve, reject) => {
			peer.bindAsync(
				"127.0.0.1:0",
				ServerCredentials.createInsecure(),
				(error, port) => (error ? reject(error) : resolve(port)),
			);
		});
		const endpoint = {
			address: `127.0.0.1:${port}`,
			tls: false,
			timeoutMs: 3000,
		};
		const client = new AgentBoard({
			namespace: "test",
			roles: { execution: endpoint, gateway: endpoint },
		});
		try {
			const runs = await client.execution.runs.list("task-1");
			expectTypeOf(runs).toEqualTypeOf<Run[]>();
			expectTypeOf<Run["deadline"]>().toEqualTypeOf<Timestamp | undefined>();
			expectTypeOf<Timestamp["seconds"]>().toEqualTypeOf<bigint>();
			expectTypeOf<Run["exitCode"]>().toEqualTypeOf<number | undefined>();
			expect(runs.map((run) => run.id)).toEqual(["one", "two"]);
			expect(runs[0]).toMatchObject({
				input: Buffer.from([0, 255, 128, 65]),
				deadline: { seconds: 9007199254740993n, nanos: 1 },
				exitCode: 0,
			});
			expect(runs[1].exitCode).toBeUndefined();
			expect(
				Buffer.from(
					ListRunsResponse.encode(
						ListRunsResponse.decode(responseWire),
					).finish(),
				),
			).toEqual(responseWire);
			const missing = client.execution.runs.list("missing");
			await expect(missing).rejects.toBeInstanceOf(RpcError);
			await expect(missing).rejects.toMatchObject({
				code: RpcStatus.NOT_FOUND,
				details: "no matching task",
			});
			const capabilities = client.gateway.admin.capabilities;
			const targets = await capabilities.listManagedMcpTargets();
			expectTypeOf(targets).toEqualTypeOf<ManagedMcpTarget[]>();
			expect(targets).toEqual([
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
			await expect(
				capabilities.inspectCommandRevision("draw", "v2"),
			).resolves.toEqual({
				command: { id: "render", revision: "r1" },
				deployment: { kind: "remoteWorkspaceRoute" },
				invocationAllowed: true,
			});
		} finally {
			client.close();
		}
	} finally {
		peer.forceShutdown();
	}
});
