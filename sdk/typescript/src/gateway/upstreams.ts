import type * as wire from "../gen/gateway/v1/gateway";
import { type CallOptions, type Rpc, RpcError, RpcStatus } from "../transport";
import { type Protocol, protocolFromWire, protocolToWire } from "./protocol";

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
