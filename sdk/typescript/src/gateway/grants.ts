import type * as wire from "../gen/gateway/v1/gateway";
import type { CallOptions, Rpc } from "../transport";
import type { ToolBinding } from "./caller";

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
