import type { GatewaySearch } from "./gateway-input";

export type GatewayWorkspace = NonNullable<GatewaySearch["area"]>;

export const gatewayWorkspaces = {
  tools: { label: "Tool catalog", operator: false },
  mcp: { label: "Live MCP", operator: false },
  a2a: { label: "A2A routes", operator: false },
  upstreams: { label: "Upstreams", operator: true },
  revisions: { label: "Register capability", operator: true },
  commands: { label: "Registered commands", operator: true },
  grants: { label: "Grants", operator: true },
  publications: { label: "Managed MCP publications", operator: true },
} satisfies Record<GatewayWorkspace, { label: string; operator: boolean }>;
