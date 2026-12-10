import type {
	CreateWorkspaceResponse,
	GetWorkspaceResponse,
	ListWorkspacesResponse,
	RunCommandResponse,
	WorkspaceServiceClient,
} from "./gen/workspace/v1/workspace";
import type { Duration, Timestamp } from "./time";
import { type CallOptions, positive, type Rpc, required } from "./transport";

export interface Workspace {
	id: string;
	image: string;
	state: string;
	expiresAt?: Timestamp;
}

export interface WorkspaceSummary {
	id: string;
	image: string;
	recordedExpiresAt?: Timestamp;
}
export interface WorkspaceListOptions extends CallOptions {
	afterWorkspaceId?: string;
	pageSize?: number;
}
export interface WorkspacePage {
	workspaces: WorkspaceSummary[];
	nextAfterWorkspaceId: string;
}
export interface WorkspaceSpec {
	operationId: string;
	image: string;
	ttl?: Duration;
}
export interface CommandOptions extends CallOptions {
	env?: Record<string, string>;
}
export interface TemporaryOptions extends CallOptions {
	cleanupTimeoutMs?: number;
}

export class Workspaces {
	readonly #rpc: Rpc<WorkspaceServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<WorkspaceServiceClient>) {
		this.#rpc = rpc;
	}

	async create(
		{ operationId, image, ttl }: WorkspaceSpec,
		options?: CallOptions,
	): Promise<Workspace> {
		const { workspace } = await this.#rpc.unary<CreateWorkspaceResponse>(
			(c, m, o, cb) =>
				c.createWorkspace(
					{ namespace: this.#rpc.namespace, operationId, image, ttl },
					m,
					o,
					cb,
				),
			options,
		);
		return required(workspace, "workspace");
	}

	async get(workspaceId: string, options?: CallOptions): Promise<Workspace> {
		const { workspace } = await this.#rpc.unary<GetWorkspaceResponse>(
			(c, m, o, cb) =>
				c.getWorkspace(
					{ namespace: this.#rpc.namespace, workspaceId },
					m,
					o,
					cb,
				),
			options,
		);
		return required(workspace, "workspace");
	}

	/** Lists recorded Workspace bindings, not live provider state. */
	async list(options?: WorkspaceListOptions): Promise<WorkspacePage> {
		return this.#rpc.unary<ListWorkspacesResponse>(
			(c, m, o, cb) =>
				c.listWorkspaces(
					{
						namespace: this.#rpc.namespace,
						afterWorkspaceId: options?.afterWorkspaceId ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	async run(
		workspaceId: string,
		argv: string[],
		options?: CommandOptions,
	): Promise<number> {
		const { exitCode } = await this.#rpc.unary<RunCommandResponse>(
			(c, m, o, cb) =>
				c.runCommand(
					{
						namespace: this.#rpc.namespace,
						workspaceId,
						argv,
						env: options?.env ?? {},
						attemptId: "",
					},
					m,
					o,
					cb,
				),
			options,
		);
		return exitCode;
	}

	/** Deletes the Workspace; the receipt does not prove physical process exit. */
	async delete(workspaceId: string, options?: CallOptions): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.deleteWorkspace(
					{ namespace: this.#rpc.namespace, workspaceId },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Create errors leave the supplied operation ID available for reconciliation. */
	async temporary<T>(
		spec: WorkspaceSpec,
		use: (workspace: Workspace) => Promise<T>,
		options?: TemporaryOptions,
	): Promise<T> {
		const cleanupTimeoutMs = positive(
			options?.cleanupTimeoutMs ?? 10_000,
			"cleanupTimeoutMs",
		);
		const workspace = await this.create(spec, options);
		const { id } = workspace;
		const cleanup = () =>
			this.delete(id, { deadline: Date.now() + cleanupTimeoutMs });
		let result: T;
		try {
			result = await use(workspace);
		} catch (primary) {
			try {
				await cleanup();
			} catch (secondary) {
				throw new AggregateError(
					[primary, secondary],
					"Workspace operation and cleanup both failed",
				);
			}
			throw primary;
		}
		await cleanup();
		return result;
	}
}
