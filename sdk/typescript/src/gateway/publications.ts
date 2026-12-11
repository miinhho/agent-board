import type * as wire from "../gen/gateway/v1/gateway";
import { type CallOptions, type Rpc, RpcError, RpcStatus } from "../transport";
import { type ToolBinding, listVisibleVirtualServers } from "./caller";

export interface VirtualServer {
	id: string;
	tools: ToolBinding[];
}

export interface ManagedVirtualServer {
	virtualServer: VirtualServer;
	contentTag: string;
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
		return listVisibleVirtualServers(this.#rpc, options);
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
