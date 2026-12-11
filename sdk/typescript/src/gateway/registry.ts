import * as wire from "../gen/gateway/v1/gateway";
import { encodeObject } from "../json";
import { type CallOptions, type Rpc, RpcError, RpcStatus } from "../transport";
import {
	type Capability,
	type CommandTarget,
	listVisibleCapabilities,
} from "./caller";
import { protocolToWire } from "./protocol";

export interface ManagedMcpTarget {
	capabilityId: string;
	/** Empty for the exact unversioned capability. */
	revision: string;
	target:
		| { kind: "mcpUpstream"; upstreamId: string; tool: string }
		| ({ kind: "command" } & CommandTarget);
}

export type CommandDeployment =
	| { kind: "none" }
	| { kind: "wasm"; runtime: string; artifactSha256: string }
	| { kind: "localWorkspace"; imageDigest: string }
	| { kind: "remoteWorkspaceRoute" };

export interface CommandInspection {
	command: CommandTarget;
	deployment: CommandDeployment;
	invocationAllowed: boolean;
}

function commandDeployment(
	value: wire.InspectCommandRevisionResponse,
): CommandDeployment {
	switch (value.deploymentMatch) {
		case wire.CommandDeploymentMatch.COMMAND_DEPLOYMENT_MATCH_NONE:
			return { kind: "none" };
		case wire.CommandDeploymentMatch.COMMAND_DEPLOYMENT_MATCH_WASM:
			return {
				kind: "wasm",
				runtime: value.wasmRuntime,
				artifactSha256: value.wasmArtifactSha256,
			};
		case wire.CommandDeploymentMatch.COMMAND_DEPLOYMENT_MATCH_LOCAL_WORKSPACE:
			return {
				kind: "localWorkspace",
				imageDigest: value.workspaceImageDigest,
			};
		case wire.CommandDeploymentMatch
			.COMMAND_DEPLOYMENT_MATCH_REMOTE_WORKSPACE_ROUTE:
			return { kind: "remoteWorkspaceRoute" };
		default:
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"Unknown command deployment match",
			);
	}
}

export class GatewayCapabilityRegistry {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	async put(capability: Capability, options?: CallOptions): Promise<void> {
		const { inputSchema, outputSchema, ...spec } = capability;
		const entry: wire.Capability = {
			...spec,
			protocol: protocolToWire[spec.protocol ?? "unspecified"],
			upstreamId: spec.upstreamId ?? "",
			upstreamTool: spec.upstreamTool ?? "",
			description: spec.description ?? "",
			command: spec.command,
			inputSchemaJson: inputSchema
				? encodeObject(inputSchema)
				: Buffer.alloc(0),
			outputSchemaJson: outputSchema
				? encodeObject(outputSchema)
				: Buffer.alloc(0),
		};
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.putCapability(
					{ namespace: this.#rpc.namespace, capability: entry },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Capabilities visible to the caller, not an operator inventory. */
	async list(options?: CallOptions): Promise<Capability[]> {
		return listVisibleCapabilities(this.#rpc, options);
	}

	/** Inspect an exact configured command revision as a namespace operator. */
	async inspectCommandRevision(
		capabilityId: string,
		revision: string,
		options?: CallOptions,
	): Promise<CommandInspection> {
		const value = await this.#rpc.unary<wire.InspectCommandRevisionResponse>(
			(c, m, o, cb) =>
				c.inspectCommandRevision(
					{ namespace: this.#rpc.namespace, capabilityId, revision },
					m,
					o,
					cb,
				),
			options,
		);
		if (!value.command) {
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"Missing configured command target",
			);
		}
		return {
			command: value.command,
			deployment: commandDeployment(value),
			invocationAllowed: value.invocationAllowed,
		};
	}

	/** Configured targets for namespace operators, without checking live eligibility. */
	async listManagedMcpTargets(
		options?: CallOptions,
	): Promise<ManagedMcpTarget[]> {
		const { targets } =
			await this.#rpc.unary<wire.ListManagedMcpTargetsResponse>(
				(c, m, o, cb) =>
					c.listManagedMcpTargets({ namespace: this.#rpc.namespace }, m, o, cb),
				options,
			);
		return targets.map(({ capabilityId, revision, target }) => {
			if (target?.$case === "mcpUpstream") {
				return {
					capabilityId,
					revision,
					target: {
						kind: "mcpUpstream",
						upstreamId: target.value.upstreamId,
						tool: target.value.tool,
					},
				};
			}
			if (target?.$case === "command") {
				return {
					capabilityId,
					revision,
					target: {
						kind: "command",
						id: target.value.id,
						revision: target.value.revision,
					},
				};
			}
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"Managed MCP target is missing its target",
			);
		});
	}
}
