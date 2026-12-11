import type { AgentBoard } from "@agent-board/sdk";
import { fixtureValue } from "./console";

export const grantTrace = {
  alias: "z-customer-account-history-including-archived-payments-and-adjustments",
  publication: "grant-trace-z-saved-customer-account-operations",
  upstream: "grant-trace-upstream",
  permission: "grant-trace-published-permission",
};

export const tracePrincipal = (index: number) =>
  `grant-trace-user-${String(index).padStart(2, "0")}`;

export async function seedGrantTrace(operator: AgentBoard) {
  const { alias, publication, upstream, permission } = grantTrace;
  const capability = "grant-trace-customer-account-history-with-itemized-payment-adjustments";
  const unrelatedPermission = "grant-trace-unrelated-permission";
  const admin = operator.gateway.admin;
  await admin.upstreams.put({
    id: upstream,
    endpoint: fixtureValue("AGENT_BOARD_VERIFY_MCP_ORIGIN"),
    protocol: "mcp",
  });
  const schemas = { inputSchema: { type: "object" }, outputSchema: { type: "object" } };
  for (const [revision, configuredPermission] of [
    ["r1", permission],
    ["r2", unrelatedPermission],
  ]) {
    await admin.capabilities.put({
      id: capability,
      revision,
      permission: configuredPermission,
      upstreamId: upstream,
      upstreamTool: "echo",
      protocol: "mcp",
      ...schemas,
    });
  }
  const target = { capabilityId: capability, revision: "r1" };
  await admin.virtualServers.create({
    id: "grant-trace-a-first-page",
    tools: Array.from({ length: 50 }, (_, index) => ({
      alias: `alias-${String(index).padStart(2, "0")}`,
      ...target,
    })),
  });
  await admin.virtualServers.create({ id: publication, tools: [{ alias, ...target }] });
  for (let index = 0; index < 51; index++) {
    await admin.grants.allow({
      principalKind: "user",
      subjectId: tracePrincipal(index),
      permission,
    });
  }
  await admin.grants.allow({
    principalKind: "workload",
    subjectId: "grant-trace-tail-workload",
    permission,
  });
  await admin.grants.allow({
    principalKind: "user",
    subjectId: "grant-trace-unrelated",
    permission: unrelatedPermission,
  });
  return target;
}
