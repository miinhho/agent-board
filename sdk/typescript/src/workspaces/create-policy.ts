import type {
	GetCreatePolicyResponse,
	SetCreatePolicyResponse,
	CreatePolicy as WireCreatePolicy,
	WorkspaceCreatePolicyServiceClient,
} from "../gen/workspace/v1/create_policy";
import type { Duration } from "../time";
import { type CallOptions, type Rpc, required } from "../transport";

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

/** Returns undefined when the configured namespace has not set a policy. */
export async function getCreatePolicy(
	rpc: Rpc<WorkspaceCreatePolicyServiceClient>,
	options?: CallOptions,
): Promise<WorkspaceCreatePolicy | undefined> {
	const { policy } = await rpc.unary<GetCreatePolicyResponse>(
		(c, m, o, cb) => c.getCreatePolicy({ namespace: rpc.namespace }, m, o, cb),
		options,
	);
	return policy === undefined ? undefined : createPolicy(policy);
}

/** Use revision 0n for initial setup. Retry an uncertain edit with the same arguments. */
export async function setCreatePolicy(
	rpc: Rpc<WorkspaceCreatePolicyServiceClient>,
	requestId: string,
	expectedRevision: bigint,
	spec: WorkspaceCreatePolicySpec,
	options?: CallOptions,
): Promise<WorkspaceCreatePolicyReceipt> {
	const reply = await rpc.unary<SetCreatePolicyResponse>(
		(c, m, o, cb) =>
			c.setCreatePolicy(
				{
					namespace: rpc.namespace,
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
