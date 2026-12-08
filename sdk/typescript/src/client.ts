import {
	credentials,
	Metadata,
	type ChannelCredentials,
	type ServiceError,
	type CallOptions,
} from "@grpc/grpc-js";
import {
	GatewayServiceClient,
	type InvokeCapabilityResponse,
} from "./gen/gateway/v1/gateway";
import {
	InboxServiceClient,
	type ClaimResponse,
	type Delivery,
	type Lease,
} from "./gen/inbox/v1/inbox";
import {
	ExecutionServiceClient,
	RunPart,
	type ListRunIdsResponse,
	type ReadRunResponse,
} from "./gen/execution/v1/execution";
import {
	WorkspaceServiceClient,
	type Workspace,
	type GetWorkspaceResponse,
} from "./gen/workspace/v1/workspace";

export { RunPart };

type Callback<T> = (error: ServiceError | null, response: T) => void;
function unary<T>(issue: (done: Callback<T>) => void): Promise<T> {
	return new Promise((resolve, reject) =>
		issue((error, response) => (error ? reject(error) : resolve(response))),
	);
}

/** Authenticated Node client. TLS with default roots is the default. */
export class Client {
	private readonly gateway: GatewayServiceClient;
	private readonly inbox: InboxServiceClient;
	private readonly execution: ExecutionServiceClient;
	private readonly workspace: WorkspaceServiceClient;
	private readonly headers = new Metadata();
	constructor(
		target: string,
		token: string,
		transport: ChannelCredentials = credentials.createSsl(),
	) {
		if (!token) throw new Error("empty Agent Board token");
		this.headers.set("authorization", `Bearer ${token}`);
		this.gateway = new GatewayServiceClient(target, transport);
		const shared = { channelOverride: this.gateway.getChannel() };
		this.inbox = new InboxServiceClient(target, transport, shared);
		this.execution = new ExecutionServiceClient(target, transport, shared);
		this.workspace = new WorkspaceServiceClient(target, transport, shared);
	}
	static insecure(target: string, token: string): Client {
		return new Client(target, token, credentials.createInsecure());
	}
	close(): void {
		this.gateway.close();
	}
	invokeCapability(
		capabilityId: string,
		revision: string,
		inputJson: Buffer,
		options: Partial<CallOptions> = {},
	): Promise<InvokeCapabilityResponse> {
		return unary((done) =>
			this.gateway.invokeCapability(
				{ capabilityId, revision, inputJson },
				this.headers,
				options,
				done,
			),
		);
	}
	async publish(
		topic: string,
		messageId: string,
		payload: Buffer,
		options: Partial<CallOptions> = {},
	): Promise<void> {
		await unary((done) =>
			this.inbox.publish(
				{ topic, messageId, payload },
				this.headers,
				options,
				done,
			),
		);
	}
	async subscribe(
		topic: string,
		subscriptionId: string,
		options: Partial<CallOptions> = {},
	): Promise<void> {
		await unary((done) =>
			this.inbox.subscribe(
				{ topic, subscriptionId },
				this.headers,
				options,
				done,
			),
		);
	}
	async claim(
		subscriptionId: string,
		options: Partial<CallOptions> = {},
	): Promise<Delivery | undefined> {
		const reply = await unary<ClaimResponse>((done) =>
			this.inbox.claim({ subscriptionId }, this.headers, options, done),
		);
		return reply.delivery;
	}
	async ack(lease: Lease, options: Partial<CallOptions> = {}): Promise<void> {
		await unary((done) =>
			this.inbox.ack({ lease }, this.headers, options, done),
		);
	}
	async getWorkspace(
		workspaceId: string,
		options: Partial<CallOptions> = {},
	): Promise<Workspace> {
		const response = await unary<GetWorkspaceResponse>((done) =>
			this.workspace.getWorkspace({ workspaceId }, this.headers, options, done),
		);
		if (!response.workspace)
			throw new Error("GetWorkspace returned no workspace");
		return response.workspace;
	}
	listRunIds(
		taskId: string,
		afterRunId = "",
		pageSize = 0,
		options: Partial<CallOptions> = {},
	): Promise<ListRunIdsResponse> {
		return unary((done) =>
			this.execution.listRunIds(
				{ taskId, afterRunId, pageSize },
				this.headers,
				options,
				done,
			),
		);
	}
	async *readRun(
		runId: string,
		part: RunPart,
		options: Partial<CallOptions> = {},
	): AsyncGenerator<Buffer> {
		const stream = this.execution.readRun(
			{ runId, part },
			this.headers,
			options,
		);
		try {
			for await (const reply of stream as AsyncIterable<ReadRunResponse>)
				yield reply.data;
		} finally {
			stream.cancel();
		}
	}
}
