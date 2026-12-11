import * as wire from "./gen/gateway/v1/gateway";
import {
	decodeJson,
	decodeObject,
	encodeObject,
	type JsonObject,
	type JsonValue,
} from "./json";
import { type CallOptions, type Rpc, RpcError, RpcStatus } from "./transport";

export type Protocol = "mcp" | "a2a" | "unspecified" | "unknown";
const protocolToWire: Record<Protocol, wire.Protocol> = {
	mcp: wire.Protocol.PROTOCOL_MCP,
	a2a: wire.Protocol.PROTOCOL_A2A,
	unspecified: wire.Protocol.PROTOCOL_UNSPECIFIED,
	unknown: wire.Protocol.UNRECOGNIZED,
};

function protocolFromWire(value: wire.Protocol): Protocol {
	switch (value) {
		case wire.Protocol.PROTOCOL_MCP:
			return "mcp";
		case wire.Protocol.PROTOCOL_A2A:
			return "a2a";
		case wire.Protocol.PROTOCOL_UNSPECIFIED:
			return "unspecified";
		default:
			return "unknown";
	}
}

export interface Upstream {
	id: string;
	endpoint: string;
	protocol: Protocol;
}

export interface A2ACardReceipt {
	upstream: Upstream;
	streaming: boolean;
	push: boolean;
}
export interface CommandTarget {
	id: string;
	revision: string;
}
export interface ManagedMcpTarget {
	capabilityId: string;
	/** Empty for the exact unversioned capability. */
	revision: string;
	target:
		| { kind: "mcpUpstream"; upstreamId: string; tool: string }
		| ({ kind: "command" } & CommandTarget);
}

export interface ManagedMcpUpstreamUse {
	capabilityId: string;
	/** Empty identifies the exact unversioned capability. */
	revision: string;
	upstreamTool: string;
	publicationId: string;
	alias: string;
}

export interface ManagedMcpUpstreamUsesPage {
	uses: ManagedMcpUpstreamUse[];
	nextPageToken: string;
	unused: boolean;
}

export interface UpstreamUsesOptions extends CallOptions {
	pageToken?: string;
	pageSize?: number;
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

export interface Capability {
	id: string;
	revision: string;
	permission: string;
	description?: string;
	upstreamId?: string;
	upstreamTool?: string;
	protocol?: Protocol;
	command?: CommandTarget;
	inputSchema?: JsonObject;
	outputSchema?: JsonObject;
}
export interface ToolBinding {
	alias: string;
	capabilityId: string;
	revision: string;
}
export interface VirtualServer {
	id: string;
	tools: ToolBinding[];
}

export interface ManagedVirtualServer {
	virtualServer: VirtualServer;
	contentTag: string;
}

export interface Grant {
	principalKind: string;
	subjectId: string;
	permission: string;
}
export interface ConfiguredGrantPrincipal {
	principalKind: string;
	subjectId: string;
}
export interface ConfiguredGrantPage {
	permission: string;
	principals: ConfiguredGrantPrincipal[];
	nextPageToken: string;
}
export interface ConfiguredGrantOptions extends CallOptions {
	pageToken?: string;
	pageSize?: number;
}
export interface ToolResult {
	content: readonly JsonValue[];
	structuredContent?: JsonValue;
	isError: boolean;
}
export interface InvocationResult {
	output: JsonValue;
	failed: boolean;
}

export class Gateway {
	readonly tools: GatewayTools;
	readonly capabilities: GatewayCapabilities;
	readonly admin: GatewayAdmin;

	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.tools = new GatewayTools(rpc);
		this.capabilities = new GatewayCapabilities(rpc);
		this.admin = new GatewayAdmin(rpc);
	}
}

export class GatewayTools {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	async list(
		virtualServerId: string,
		options?: CallOptions,
	): Promise<ToolBinding[]> {
		const response = await this.#rpc.unary<wire.ListToolsResponse>(
			(c, m, o, cb) =>
				c.listTools(
					{ namespace: this.#rpc.namespace, virtualServerId },
					m,
					o,
					cb,
				),
			options,
		);
		return response.tools;
	}

	async call(
		virtualServerId: string,
		alias: string,
		args: JsonObject,
		options?: CallOptions,
	): Promise<ToolResult> {
		const argumentsJson = encodeObject(args);
		const response = await this.#rpc.unary<wire.CallToolResponse>(
			(c, m, o, cb) =>
				c.callTool(
					{
						namespace: this.#rpc.namespace,
						virtualServerId,
						alias,
						argumentsJson,
					},
					m,
					o,
					cb,
				),
			options,
		);
		const { content, structuredContent, isError } = decodeObject(
			response.resultJson,
		);
		// MCP may omit nil content and the default false error flag.
		if (
			(content !== undefined && content !== null && !Array.isArray(content)) ||
			(isError !== undefined && typeof isError !== "boolean")
		) {
			throw new RpcError(RpcStatus.DATA_LOSS, "Invalid MCP tool result");
		}
		return {
			content: content ?? [],
			...(structuredContent === undefined ? {} : { structuredContent }),
			isError: isError ?? false,
		};
	}
}

export class GatewayCapabilities {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	async invoke(
		capabilityId: string,
		revision: string,
		input: JsonObject,
		options?: CallOptions,
	): Promise<InvocationResult> {
		const inputJson = encodeObject(input);
		const response = await this.#rpc.unary<wire.InvokeCapabilityResponse>(
			(c, m, o, cb) =>
				c.invokeCapability(
					{ namespace: this.#rpc.namespace, capabilityId, revision, inputJson },
					m,
					o,
					cb,
				),
			options,
		);
		return { output: decodeJson(response.outputJson), failed: response.failed };
	}
}

export class GatewayAdmin {
	readonly upstreams: GatewayUpstreams;
	readonly capabilities: GatewayCapabilityRegistry;
	readonly virtualServers: GatewayVirtualServers;
	readonly grants: GatewayGrants;

	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.upstreams = new GatewayUpstreams(rpc);
		this.capabilities = new GatewayCapabilityRegistry(rpc);
		this.virtualServers = new GatewayVirtualServers(rpc);
		this.grants = new GatewayGrants(rpc);
	}
}

export class GatewayUpstreams {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	async put(upstream: Upstream, options?: CallOptions): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.putUpstream(
					{
						namespace: this.#rpc.namespace,
						upstream: {
							...upstream,
							protocol: protocolToWire[upstream.protocol],
						},
					},
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Registers the selected interface from a deployment-approved Agent Card. */
	async registerA2ACard(
		upstreamId: string,
		options?: CallOptions,
	): Promise<A2ACardReceipt> {
		const { upstream, streaming, push } =
			await this.#rpc.unary<wire.RegisterA2ACardResponse>(
				(c, m, o, cb) =>
					c.registerA2ACard(
						{ namespace: this.#rpc.namespace, upstreamId },
						m,
						o,
						cb,
					),
				options,
			);
		if (!upstream) {
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"A2A card receipt is missing its upstream",
			);
		}
		return {
			upstream: { ...upstream, protocol: protocolFromWire(upstream.protocol) },
			streaming,
			push,
		};
	}

	/** Lists upstreams in the bound namespace. Requires operator access. */
	async list(options?: CallOptions): Promise<Upstream[]> {
		const { upstreams } = await this.#rpc.unary<wire.ListUpstreamsResponse>(
			(c, m, o, cb) =>
				c.listUpstreams({ namespace: this.#rpc.namespace }, m, o, cb),
			options,
		);
		return upstreams.map((upstream) => ({
			...upstream,
			protocol: protocolFromWire(upstream.protocol),
		}));
	}

	/** Reads saved MCP relationships, not live exposure. Requires operator access. */
	async listUses(
		upstreamId: string,
		options?: UpstreamUsesOptions,
	): Promise<ManagedMcpUpstreamUsesPage> {
		return this.#rpc.unary<wire.ListManagedMcpUpstreamUsesResponse>(
			(c, m, o, cb) =>
				c.listManagedMcpUpstreamUses(
					{
						namespace: this.#rpc.namespace,
						upstreamId,
						pageToken: options?.pageToken ?? "",
						pageSize: options?.pageSize ?? 0,
					},
					m,
					o,
					cb,
				),
			options,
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
		const { capabilities } =
			await this.#rpc.unary<wire.ListCapabilitiesResponse>(
				(c, m, o, cb) =>
					c.listCapabilities({ namespace: this.#rpc.namespace }, m, o, cb),
				options,
			);
		return capabilities.map(
			({ inputSchemaJson, outputSchemaJson, ...entry }) => ({
				...entry,
				protocol: protocolFromWire(entry.protocol),
				inputSchema: inputSchemaJson.length
					? decodeObject(inputSchemaJson)
					: undefined,
				outputSchema: outputSchemaJson.length
					? decodeObject(outputSchemaJson)
					: undefined,
			}),
		);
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

export class GatewayVirtualServers {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	async put(
		virtualServer: VirtualServer,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.putVirtualServer(
					{ namespace: this.#rpc.namespace, virtualServer },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** IDs discoverable by the caller, not an operator inventory. */
	async list(options?: CallOptions): Promise<string[]> {
		const { ids } = await this.#rpc.unary<wire.ListVirtualServersResponse>(
			(c, m, o, cb) =>
				c.listVirtualServers({ namespace: this.#rpc.namespace }, m, o, cb),
			options,
		);
		return ids;
	}

	/** IDs in the bound namespace's operator inventory. */
	async listManaged(options?: CallOptions): Promise<string[]> {
		const { ids } =
			await this.#rpc.unary<wire.ListManagedVirtualServersResponse>(
				(c, m, o, cb) =>
					c.listManagedVirtualServers(
						{ namespace: this.#rpc.namespace },
						m,
						o,
						cb,
					),
				options,
			);
		return ids;
	}

	/** Complete publication, including bindings hidden from discovery. */
	async getManaged(
		id: string,
		options?: CallOptions,
	): Promise<ManagedVirtualServer> {
		const { virtualServer, contentTag } =
			await this.#rpc.unary<wire.GetManagedVirtualServerResponse>(
				(c, m, o, cb) =>
					c.getManagedVirtualServer(
						{ namespace: this.#rpc.namespace, virtualServerId: id },
						m,
						o,
						cb,
					),
				options,
			);
		if (!virtualServer || !contentTag) {
			throw new RpcError(
				RpcStatus.DATA_LOSS,
				"Incomplete managed virtual server",
			);
		}
		return { virtualServer, contentTag };
	}

	/** Creates a publication without overwriting an existing ID. */
	async create(
		virtualServer: VirtualServer,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.createVirtualServer(
					{ namespace: this.#rpc.namespace, virtualServer },
					m,
					o,
					cb,
				),
			options,
		);
	}

	/** Replaces the complete publication only if its content tag still matches. */
	async replace(
		virtualServer: VirtualServer,
		expectedContentTag: string,
		options?: CallOptions,
	): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.replaceVirtualServer(
					{ namespace: this.#rpc.namespace, virtualServer, expectedContentTag },
					m,
					o,
					cb,
				),
			options,
		);
	}
}

export class GatewayGrants {
	readonly #rpc: Rpc<wire.GatewayServiceClient>;
	/** @internal */
	constructor(rpc: Rpc<wire.GatewayServiceClient>) {
		this.#rpc = rpc;
	}

	/** Grants in the bound namespace (requires operator authorization). */
	async list(options?: CallOptions): Promise<Grant[]> {
		const { grants } = await this.#rpc.unary<wire.ListGrantsResponse>(
			(c, m, o, cb) =>
				c.listGrants({ namespace: this.#rpc.namespace }, m, o, cb),
			options,
		);
		return grants;
	}

	/** Inspect an exact saved alias; an empty binding revision is unversioned. */
	forSavedBinding(
		publicationId: string,
		binding: ToolBinding,
		options?: ConfiguredGrantOptions,
	): Promise<ConfiguredGrantPage> {
		return this.#readConfigured(
			{
				selector: {
					$case: "binding",
					value: {
						publicationId,
						alias: binding.alias,
						capabilityId: binding.capabilityId,
						publicRevision: binding.revision,
					},
				},
			},
			options,
		);
	}

	/** Inspect the public capability revision, not the provider revision. */
	forCommandRevision(
		capabilityId: string,
		revision: string,
		options?: ConfiguredGrantOptions,
	): Promise<ConfiguredGrantPage> {
		return this.#readConfigured(
			{
				selector: {
					$case: "command",
					value: {
						capabilityId,
						publicRevision: revision,
					},
				},
			},
			options,
		);
	}

	async #readConfigured(
		source: wire.ConfiguredGrantSource,
		options?: ConfiguredGrantOptions,
	): Promise<ConfiguredGrantPage> {
		const { permission, principals, nextPageToken } =
			await this.#rpc.unary<wire.ReadConfiguredGrantContextResponse>(
				(c, m, o, cb) =>
					c.readConfiguredGrantContext(
						{
							namespace: this.#rpc.namespace,
							source,
							pageSize: options?.pageSize ?? 0,
							pageToken: options?.pageToken ?? "",
						},
						m,
						o,
						cb,
					),
				options,
			);
		return { permission, principals, nextPageToken };
	}

	async allow(grant: Grant, options?: CallOptions): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.setGrant(
					{ namespace: this.#rpc.namespace, grant, allowed: true },
					m,
					o,
					cb,
				),
			options,
		);
	}

	async revoke(grant: Grant, options?: CallOptions): Promise<void> {
		await this.#rpc.unary(
			(c, m, o, cb) =>
				c.setGrant(
					{ namespace: this.#rpc.namespace, grant, allowed: false },
					m,
					o,
					cb,
				),
			options,
		);
	}
}
