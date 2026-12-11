import { GatewayCapabilities, GatewayTools } from "./gateway/caller";
import { GatewayGrants } from "./gateway/grants";
import { GatewayVirtualServers } from "./gateway/publications";
import { GatewayCapabilityRegistry } from "./gateway/registry";
import { GatewayUpstreams } from "./gateway/upstreams";
import type { GatewayServiceClient } from "./gen/gateway/v1/gateway";
import type { Rpc } from "./transport";

export {
	type Capability,
	type CommandTarget,
	GatewayCapabilities,
	GatewayTools,
	type InvocationResult,
	type ToolBinding,
	type ToolResult,
} from "./gateway/caller";
export {
	type ConfiguredGrantOptions,
	type ConfiguredGrantPage,
	type ConfiguredGrantPrincipal,
	GatewayGrants,
	type Grant,
} from "./gateway/grants";
export type { Protocol } from "./gateway/protocol";
export {
	GatewayVirtualServers,
	type ManagedVirtualServer,
	type VirtualServer,
} from "./gateway/publications";
export {
	type CommandDeployment,
	type CommandInspection,
	GatewayCapabilityRegistry,
	type ManagedMcpTarget,
} from "./gateway/registry";
export {
	type A2ACardReceipt,
	GatewayUpstreams,
	type ManagedMcpUpstreamUse,
	type ManagedMcpUpstreamUsesPage,
	type Upstream,
	type UpstreamUsesOptions,
} from "./gateway/upstreams";

export class Gateway {
	readonly tools: GatewayTools;
	readonly capabilities: GatewayCapabilities;
	readonly admin: GatewayAdmin;

	/** @internal */
	constructor(rpc: Rpc<GatewayServiceClient>) {
		this.tools = new GatewayTools(rpc);
		this.capabilities = new GatewayCapabilities(rpc);
		this.admin = new GatewayAdmin(rpc);
	}
}

export class GatewayAdmin {
	readonly upstreams: GatewayUpstreams;
	readonly capabilities: GatewayCapabilityRegistry;
	readonly virtualServers: GatewayVirtualServers;
	readonly grants: GatewayGrants;

	/** @internal */
	constructor(rpc: Rpc<GatewayServiceClient>) {
		this.upstreams = new GatewayUpstreams(rpc);
		this.capabilities = new GatewayCapabilityRegistry(rpc);
		this.virtualServers = new GatewayVirtualServers(rpc);
		this.grants = new GatewayGrants(rpc);
	}
}
