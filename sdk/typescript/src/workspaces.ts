import type { WorkspaceCreatePolicyServiceClient } from "./gen/workspace/v1/create_policy";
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
import { type CallOptions, type Rpc, required } from "./transport";
import {
	type WorkspaceCreatePolicy,
	type WorkspaceCreatePolicyReceipt,
	type WorkspaceCreatePolicySpec,
	getCreatePolicy,
	setCreatePolicy,
} from "./workspaces/create-policy";
import { type TemporaryOptions, temporary } from "./workspaces/temporary";

export type {
	WorkspaceCreatePolicy,
	WorkspaceCreatePolicyReceipt,
	WorkspaceCreatePolicySpec,
} from "./workspaces/create-policy";
export type { TemporaryOptions } from "./workspaces/temporary";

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
		return getCreatePolicy(this.#policyRpc, options);
	}

	/** Use revision 0n for initial setup. Retry an uncertain edit with the same arguments. */
	async setCreatePolicy(
		requestId: string,
		expectedRevision: bigint,
		spec: WorkspaceCreatePolicySpec,
		options?: CallOptions,
	): Promise<WorkspaceCreatePolicyReceipt> {
		return setCreatePolicy(
			this.#policyRpc,
			requestId,
			expectedRevision,
			spec,
			options,
		);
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
		return temporary(this, spec, use, options);
	}
}
