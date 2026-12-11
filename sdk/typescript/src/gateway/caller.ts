import type * as wire from "../gen/gateway/v1/gateway";
import {
	decodeJson,
	decodeObject,
	encodeObject,
	type JsonObject,
	type JsonValue,
} from "../json";
import { type CallOptions, type Rpc, RpcError, RpcStatus } from "../transport";
import { type Protocol, protocolFromWire } from "./protocol";

export interface CommandTarget {
	id: string;
	revision: string;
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

export interface ToolResult {
	content: readonly JsonValue[];
	structuredContent?: JsonValue;
	isError: boolean;
}
export interface InvocationResult {
	output: JsonValue;
	failed: boolean;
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

/** Capabilities visible to the caller, not an operator inventory. */
export async function listVisibleCapabilities(
	rpc: Rpc<wire.GatewayServiceClient>,
	options?: CallOptions,
): Promise<Capability[]> {
	const { capabilities } = await rpc.unary<wire.ListCapabilitiesResponse>(
		(c, m, o, cb) => c.listCapabilities({ namespace: rpc.namespace }, m, o, cb),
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

/** IDs discoverable by the caller, not an operator inventory. */
export async function listVisibleVirtualServers(
	rpc: Rpc<wire.GatewayServiceClient>,
	options?: CallOptions,
): Promise<string[]> {
	const { ids } = await rpc.unary<wire.ListVirtualServersResponse>(
		(c, m, o, cb) =>
			c.listVirtualServers({ namespace: rpc.namespace }, m, o, cb),
		options,
	);
	return ids;
}
