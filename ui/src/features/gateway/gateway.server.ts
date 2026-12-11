import { RpcError, RpcStatus, type AgentBoard, type JsonObject } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import {
  rpcResult,
  withScopedApi,
  withScopedSession,
  type ApiResult,
  type SubjectGuard,
} from "../../server/session.server";
import { loadA2AConfiguredGrants, loadA2ARoutes } from "./a2a.server";
import type { ConfiguredGrantSource, GatewaySearch, ValidatedChange } from "./gateway-input";
import type {
  ConfiguredGrantResult,
  GatewayResult,
  GatewayView,
  Invocation,
  LiveTool,
  ManagedPublication,
} from "./gateway-types";
import { callMcpTool, listMcpTools } from "./mcp.server";
import { payloadPreview } from "./payload-preview";

type GatewaySelection = Pick<
  GatewaySearch,
  | "namespace"
  | "area"
  | "publication"
  | "create"
  | "capability"
  | "revision"
  | "upstream"
  | "usesPageToken"
  | "grantSource"
  | "grantPageToken"
>;

const operatorAccess = { ok: true, value: null } as const;

function scoped<T, Mismatch extends string = never>(
  namespace: string | undefined,
  action: (gateway: AgentBoard["gateway"], signal: AbortSignal) => Promise<T>,
  subjectGuard?: SubjectGuard<Mismatch>,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "gateway", address: process.env.AGENT_BOARD_GATEWAY_ADDRESS || undefined },
    (gateway) => action(gateway, signal),
    subjectGuard,
  );
}

async function loadPublication(
  gateway: AgentBoard["gateway"],
  publication: string,
  signal: AbortSignal,
): Promise<ApiResult<ManagedPublication>> {
  const { admin } = gateway;
  const [snapshot, targets] = await Promise.all([
    rpcResult(() => admin.virtualServers.getManaged(publication, { signal })),
    rpcResult(() => admin.capabilities.listManagedMcpTargets({ signal })),
  ]);
  return snapshot.ok ? { ok: true, value: { ...snapshot.value, targets } } : snapshot;
}

function configuredGrantsView(
  source: ConfiguredGrantSource | "invalid",
  page: ConfiguredGrantResult,
): GatewayView {
  const access: ApiResult<null> =
    source === "invalid"
      ? { ok: false, reason: "invalid" }
      : page.ok
        ? operatorAccess
        : page.reason === "denied" ||
            page.reason === "signed-out" ||
            page.reason === "unavailable" ||
            page.reason === "namespace-required"
          ? { ok: false, reason: page.reason }
          : operatorAccess;
  return { area: "configured-grants", source, page, access };
}

async function configuredGrantPage(
  grants: AgentBoard["gateway"]["admin"]["grants"],
  source: Exclude<ConfiguredGrantSource, { kind: "a2a" }>,
  options: { signal: AbortSignal; pageToken?: string },
): Promise<ConfiguredGrantResult> {
  try {
    const value =
      source.kind === "binding"
        ? await grants.forSavedBinding(
            source.publication,
            {
              alias: source.alias,
              capabilityId: source.capability,
              revision: source.revision,
            },
            options,
          )
        : await grants.forCommandRevision(source.capability, source.revision, options);
    return { ok: true, value };
  } catch (error) {
    if (error instanceof RpcError) {
      if (error.code === RpcStatus.FAILED_PRECONDITION)
        return { ok: false, reason: "source-changed" };
      if (error.code === RpcStatus.ABORTED) return { ok: false, reason: "page-changed" };
    }
    return rpcResult(() => {
      throw error;
    });
  }
}

export const loadGateway = createServerOnlyFn(async (selection: GatewaySelection) => {
  const {
    namespace,
    area = "tools",
    publication,
    create,
    capability,
    revision,
    upstream,
    usesPageToken,
    grantSource,
    grantPageToken,
  } = selection;
  if (area === "grants" && (grantSource !== undefined || grantPageToken !== undefined)) {
    if (!grantSource || grantSource === "invalid") {
      return withScopedSession<GatewayView, never>(namespace, async () => ({
        ok: true,
        value: configuredGrantsView("invalid", { ok: false, reason: "invalid" }),
      }));
    }
    if (grantSource.kind === "a2a") {
      const { session, result: page } = await loadA2AConfiguredGrants(
        namespace,
        grantSource,
        grantPageToken,
      );
      if (session.state !== "signed-in") {
        return { session, result: { ok: false, reason: session.state } as const };
      }
      if (!namespace || !session.user.namespaces.includes(namespace)) {
        return {
          session,
          result: { ok: false, reason: namespace ? "denied" : "namespace-required" } as const,
        };
      }
      return {
        session,
        result: { ok: true, value: configuredGrantsView(grantSource, page) } as const,
      };
    }
    return scoped(namespace, async ({ admin }, signal) =>
      configuredGrantsView(
        grantSource,
        await configuredGrantPage(admin.grants, grantSource, {
          signal,
          pageToken: grantPageToken,
        }),
      ),
    );
  }
  if (area === "a2a") {
    const [{ session, result: routes }, admission] = await Promise.all([
      loadA2ARoutes(namespace),
      scoped(namespace, async ({ admin }, signal) => {
        await admin.upstreams.list({ signal });
        return null;
      }),
    ]);
    if (
      session.state !== "signed-in" ||
      !namespace ||
      !session.user.namespaces.includes(namespace)
    ) {
      return {
        session,
        result: { ok: false, reason: routes.ok ? "denied" : routes.reason } as const,
      };
    }
    const access =
      admission.session.state === "signed-in" && admission.session.generation === session.generation
        ? admission.result
        : ({ ok: false, reason: "unavailable" } as const);
    const view: GatewayView = { area, routes, access };
    return { session, result: { ok: true, value: view } as const };
  }
  return scoped(namespace, async (gateway, signal): Promise<GatewayView> => {
    const { admin } = gateway;
    const options = { signal };
    if (area === "upstreams" && upstream !== undefined) {
      const page = await rpcResult(() =>
        admin.upstreams.listUses(upstream, { signal, pageToken: usesPageToken }),
      );
      return { area: "upstream-uses", access: page.ok ? operatorAccess : page, upstream, page };
    }
    if (area === "commands") {
      if (capability && revision) {
        const detail = await rpcResult(() =>
          admin.capabilities.inspectCommandRevision(capability, revision, options),
        );
        const access =
          detail.ok || detail.reason === "not-found" || detail.reason === "invalid"
            ? operatorAccess
            : detail;
        return { area: "command", access, capability, revision, detail };
      }
      const targets = await rpcResult(() => admin.capabilities.listManagedMcpTargets(options));
      return { area, access: targets.ok ? operatorAccess : targets, targets };
    }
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
      if (namespace && publication) {
        // A mapped endpoint can exist and return an empty list after the last visible alias is removed.
        const [access, listed] = await Promise.all([
          upstreams,
          listMcpTools(namespace, publication),
        ]);
        const tools: GatewayResult<LiveTool[]> = listed.ok
          ? {
              ok: true,
              value: listed.value.map(({ name, description, inputSchema }) => ({
                name,
                description,
                inputSchema: payloadPreview(inputSchema),
              })),
            }
          : listed;
        return { area, access: access.ok ? operatorAccess : access, publication, tools };
      }
      const [access, ids] = await Promise.all([
        upstreams,
        rpcResult(() => admin.virtualServers.list(options)),
      ]);
      return { area, access: access.ok ? operatorAccess : access, ids };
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
        if (create) {
          return {
            area: "create-publication",
            access: operatorAccess,
            targets: await rpcResult(() => admin.capabilities.listManagedMcpTargets(options)),
          };
        }
        if (publication) {
          const snapshot = await loadPublication(gateway, publication, signal);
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

export const readPublication = createServerOnlyFn(
  async (namespace: string, id: string, subject: string) => {
    const { result } = await scoped(
      namespace,
      (gateway, signal) => loadPublication(gateway, id, signal),
      subject,
    );
    return result.ok ? result.value : result;
  },
);

export const invokeCapability = createServerOnlyFn(
  async (
    namespace: string,
    id: string,
    revision: string,
    args: JsonObject,
    expectedSubject?: string,
  ) => {
    const { result } = await scoped(
      namespace,
      async ({ capabilities }, signal) => {
        const { failed, output } = await capabilities.invoke(id, revision, args, { signal });
        return { failed, output: payloadPreview(output) };
      },
      expectedSubject === undefined
        ? undefined
        : { subject: expectedSubject, mismatch: "stale-session" },
    );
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

export const registerA2ACard = createServerOnlyFn(async (namespace: string, upstreamId: string) => {
  const { result } = await scoped(namespace, ({ admin }, signal) =>
    admin.upstreams.registerA2ACard(upstreamId, { signal }),
  );
  return result;
});

export const applyConfiguration = createServerOnlyFn(async (change: ValidatedChange) => {
  const expectedSubject = "subject" in change ? change.subject : undefined;
  const { result } = await scoped(change.namespace, apply, expectedSubject);
  return result;

  async function apply({ admin }: AgentBoard["gateway"], signal: AbortSignal) {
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
  }
});
