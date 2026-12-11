import type {
	GetCreatePolicyResponse,
	SetCreatePolicyResponse,
	CreatePolicy as WireCreatePolicy,
	WorkspaceCreatePolicyServiceClient,
} from "./gen/workspace/v1/create_policy";
import {
	type CreateWorkspaceResponse,
	type GetWorkspaceResponse,
	type InspectWorkspaceResponse,
	type ListWorkspacesResponse,
	type RunCommandResponse,
	WorkspaceProviderObservationStatus as WireObservationStatus,
	type WorkspaceSummary as WireWorkspaceSummary,
	type WorkspaceServiceClient,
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

export interface WorkspaceBinding extends WorkspaceSummary {
	/** A recorded deletion does not establish provider absence or process exit. */
	deletionRecorded: boolean;
}

export interface WorkspaceInspectOptions extends CallOptions {
	observeProvider?: boolean;
}

export interface WorkspaceInspection {
	workspace: WorkspaceBinding;
	/** The time of the binding read, independent of the later provider observation. */
	bindingReadAt?: Timestamp;
	providerObservation: WorkspaceProviderObservation;
}

export type WorkspaceProviderObservationStatus =
	| "not_queried"
	| "present"
	| "absent"
	| "unavailable"
	| "unknown";

export interface WorkspaceProviderObservation {
	status: WorkspaceProviderObservationStatus;
	checkedAt?: Timestamp;
	providerState: string;
	providerExpiresAt?: Timestamp;
}

function observationStatus(
	value: WireObservationStatus | undefined,
): WorkspaceProviderObservationStatus {
	switch (value) {
		case WireObservationStatus.WORKSPACE_PROVIDER_OBSERVATION_STATUS_NOT_QUERIED:
			return "not_queried";
		case WireObservationStatus.WORKSPACE_PROVIDER_OBSERVATION_STATUS_PRESENT:
			return "present";
		case WireObservationStatus.WORKSPACE_PROVIDER_OBSERVATION_STATUS_ABSENT:
			return "absent";
		case WireObservationStatus.WORKSPACE_PROVIDER_OBSERVATION_STATUS_UNAVAILABLE:
			return "unavailable";
		default:
			return "unknown";
	}
}

function workspaceSummary({
	id,
	image,
	recordedExpiresAt,
}: WireWorkspaceSummary): WorkspaceSummary {
	return { id, image, recordedExpiresAt };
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

export interface WorkspaceCreatePolicySpec {
	defaultImage: string;
	allowedImages: string[];
	defaultTtl: Duration;
	maxTtl: Duration;
}

export interface WorkspaceCreatePolicy {
	revision: bigint;
	spec: WorkspaceCreatePolicySpec;
}

export interface WorkspaceCreatePolicyReceipt {
	namespace: string;
	requestId: string;
	expectedRevision: bigint;
	policy: WorkspaceCreatePolicy;
}

function createPolicy(value: WireCreatePolicy): WorkspaceCreatePolicy {
	const spec = required(value.spec, "Workspace creation policy spec");
	return {
		revision: required(
			value.revision > 0n ? value.revision : undefined,
			"Workspace creation policy revision",
		),
		spec: {
			defaultImage: spec.defaultImage,
			allowedImages: spec.allowedImages,
			defaultTtl: required(spec.defaultTtl, "default Workspace TTL"),
			maxTtl: required(spec.maxTtl, "maximum Workspace TTL"),
		},
	};
}

export class Workspaces {
	readonly #rpc: Rpc<WorkspaceServiceClient>;
	readonly #policyRpc: Rpc<WorkspaceCreatePolicyServiceClient>;
	/** @internal */
	constructor(
		rpc: Rpc<WorkspaceServiceClient>,
		policyRpc: Rpc<WorkspaceCreatePolicyServiceClient>,
	) {
		this.#rpc = rpc;
		this.#policyRpc = policyRpc;
	}

	/** Returns undefined when the configured namespace has not set a policy. */
	async getCreatePolicy(
		options?: CallOptions,
	): Promise<WorkspaceCreatePolicy | undefined> {
		const { policy } = await this.#policyRpc.unary<GetCreatePolicyResponse>(
			(c, m, o, cb) =>
				c.getCreatePolicy({ namespace: this.#policyRpc.namespace }, m, o, cb),
			options,
		);
		return policy === undefined ? undefined : createPolicy(policy);
	}

	/** Use revision 0n for initial setup. Retry an uncertain edit with the same arguments. */
	async setCreatePolicy(
		requestId: string,
		expectedRevision: bigint,
		spec: WorkspaceCreatePolicySpec,
		options?: CallOptions,
	): Promise<WorkspaceCreatePolicyReceipt> {
		const reply = await this.#policyRpc.unary<SetCreatePolicyResponse>(
			(c, m, o, cb) =>
				c.setCreatePolicy(
					{
						namespace: this.#policyRpc.namespace,
						requestId,
						expectedRevision,
						spec,
					},
					m,
					o,
					cb,
				),
			options,
		);
		return {
			namespace: reply.namespace,
			requestId: reply.requestId,
			expectedRevision: reply.expectedRevision,
			policy: createPolicy(
				required(reply.policy, "Workspace creation policy receipt"),
			),
		};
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

	/** Reads an exact binding, including expired and deleted bindings. Defaults to a DB-only read. */
	async inspect(
		workspaceId: string,
		options?: WorkspaceInspectOptions,
	): Promise<WorkspaceInspection> {
		const reply = await this.#rpc.unary<InspectWorkspaceResponse>(
			(c, m, o, cb) =>
				c.inspectWorkspace(
					{
						namespace: this.#rpc.namespace,
						workspaceId,
						observeProvider: options?.observeProvider ?? false,
					},
					m,
					o,
					cb,
				),
			options,
		);
		const { id, image, recordedExpiresAt, deletionRecorded } = required(
			reply.workspace,
			"workspace",
		);
		const observation = reply.providerObservation;
		return {
			workspace: { id, image, recordedExpiresAt, deletionRecorded },
			bindingReadAt: reply.bindingReadAt,
			providerObservation: {
				status: observationStatus(observation?.status),
				checkedAt: observation?.checkedAt,
				providerState: observation?.providerState ?? "",
				providerExpiresAt: observation?.providerExpiresAt,
			},
		};
	}

	/** Lists recorded Workspace bindings, not live provider state. */
	async list(options?: WorkspaceListOptions): Promise<WorkspacePage> {
		const { workspaces, nextAfterWorkspaceId } =
			await this.#rpc.unary<ListWorkspacesResponse>(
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
		return {
			workspaces: workspaces.map(workspaceSummary),
			nextAfterWorkspaceId,
		};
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
