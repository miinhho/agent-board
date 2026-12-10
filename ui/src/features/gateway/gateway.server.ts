import type { AgentBoard, JsonObject } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { rpcResult, withScopedApi } from "../../server/session.server";
import type { GatewaySearch, ValidatedChange } from "./gateway-input";
import type { GatewayResult, GatewayView, Invocation, LiveTool } from "./gateway-types";
import { callMcpTool, listMcpTools } from "./mcp.server";
import { payloadPreview } from "./payload-preview";

type GatewaySelection = Pick<GatewaySearch, "namespace" | "area" | "publication" | "create">;

const operatorAccess = { ok: true, value: null } as const;

function scoped<T>(
  namespace: string | undefined,
  action: (gateway: AgentBoard["gateway"], signal: AbortSignal) => Promise<T>,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "gateway", address: process.env.AGENT_BOARD_GATEWAY_ADDRESS || undefined },
    (api) => action(api.gateway, signal),
  );
}

export const loadGateway = createServerOnlyFn(async (selection: GatewaySelection) => {
  const { namespace, area = "tools", publication, create } = selection;
  return scoped(namespace, async (gateway, signal): Promise<GatewayView> => {
    const { admin } = gateway;
    const options = { signal };
    const upstreams = rpcResult(() => admin.upstreams.list(options));
    if (area === "tools") {
      const [access, tools] = await Promise.all([
        upstreams,
        rpcResult(async () =>
          (await admin.capabilities.list(options)).flatMap((entry) =>
            entry.revision
              ? [
                  {
                    id: entry.id,
                    revision: entry.revision,
                    description: entry.description,
                    command: entry.command,
                    upstreamId: entry.upstreamId,
                    upstreamTool: entry.upstreamTool,
                    inputSchema: entry.inputSchema && payloadPreview(entry.inputSchema),
                    outputSchema: entry.outputSchema && payloadPreview(entry.outputSchema),
                  },
                ]
              : [],
          ),
        ),
      ]);
      return { area, access: access.ok ? operatorAccess : access, tools };
    }
    if (area === "mcp") {
      const [access, ids] = await Promise.all([
        upstreams,
        rpcResult(() => admin.virtualServers.list(options)),
      ]);
      let tools: GatewayResult<LiveTool[]> | undefined;
      if (namespace && publication && ids.ok && ids.value.includes(publication)) {
        const listed = await listMcpTools(namespace, publication);
        tools = listed.ok
          ? {
              ok: true,
              value: listed.value.map(({ name, description, inputSchema }) => ({
                name,
                description,
                inputSchema: payloadPreview(inputSchema),
              })),
            }
          : listed;
      }
      return { area, access: access.ok ? operatorAccess : access, ids, tools };
    }
    const access = await upstreams;
    if (!access.ok) return { area: "blocked", access };
    switch (area) {
      case "upstreams":
      case "revisions":
        return { area, access: operatorAccess, upstreams: access.value };
      case "grants":
        return {
          area,
          access: operatorAccess,
          grants: await rpcResult(() => admin.grants.list(options)),
        };
      case "publications":
        if (publication && !create) {
          const snapshot = await rpcResult(() =>
            admin.virtualServers.getManaged(publication, options),
          );
          return { area: "publication", access: operatorAccess, snapshot };
        }
        return {
          area,
          access: operatorAccess,
          ids: await rpcResult(() => admin.virtualServers.listManaged(options)),
        };
    }
  });
});

export const readPublication = createServerOnlyFn(async (namespace: string, id: string) => {
  const { result } = await scoped(namespace, ({ admin }, signal) =>
    admin.virtualServers.getManaged(id, { signal }),
  );
  return result;
});

export const invokeCapability = createServerOnlyFn(
  async (namespace: string, id: string, revision: string, args: JsonObject) => {
    const { result } = await scoped(namespace, async ({ capabilities }, signal) => {
      const { failed, output } = await capabilities.invoke(id, revision, args, { signal });
      return { failed, output: payloadPreview(output) };
    });
    return result;
  },
);

export const invokeLiveTool = createServerOnlyFn(
  async (
    namespace: string,
    id: string,
    tool: string,
    args: JsonObject,
  ): Promise<GatewayResult<Invocation>> => {
    const result = await callMcpTool(namespace, id, tool, args);
    if (!result.ok) return result;
    return {
      ok: true,
      value: { failed: result.value.isError === true, output: payloadPreview(result.value) },
    } as const;
  },
);

export const applyConfiguration = createServerOnlyFn(async (change: ValidatedChange) => {
  const { result } = await scoped(change.namespace, async ({ admin }, signal) => {
    const options = { signal };
    switch (change.operation) {
      case "upstream":
        await admin.upstreams.put(change.upstream, options);
        break;
      case "capability": {
        const capability = change.capability;
        if (capability.target === "a2a") {
          const { target, ...fields } = capability;
          await admin.capabilities.put({ ...fields, protocol: target, revision: "" }, options);
        } else if (capability.target === "mcp") {
          const { target, ...fields } = capability;
          await admin.capabilities.put({ ...fields, protocol: target }, options);
        } else {
          const { id, revision, permission, description, inputSchema, outputSchema, command } =
            capability;
          await admin.capabilities.put(
            { id, revision, permission, description, inputSchema, outputSchema, command },
            options,
          );
        }
        break;
      }
      case "grant":
        if (change.allowed) await admin.grants.allow(change.grant, options);
        else await admin.grants.revoke(change.grant, options);
        break;
      case "create-publication":
        await admin.virtualServers.create(change.publication, options);
        break;
      case "replace-publication":
        await admin.virtualServers.replace(change.publication, change.contentTag, options);
        break;
    }
    return null;
  });
  return result;
});
