import { randomUUID } from "node:crypto";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { z } from "zod";
import { withLegacyGatewayUser, type ApiResult } from "../../server/session.server";
import type { A2ARejected, A2ARoute, A2AVerification } from "./a2a-types";
import type { ConfiguredGrantSource } from "./gateway-input";
import type { ConfiguredGrantResult, ConfiguredGrantFailure } from "./gateway-types";

const contentType = "application/vnd.agent-board.a2a-verification+json";
const indexLimit = 1024 * 1024;
const replyLimit = 4 * 1024 * 1024;
const id = z.string().min(1);
const route = z.object({
  path: z.string().startsWith("/"),
  capabilityId: id,
  upstreamId: id.optional(),
  version: z.literal("1.0"),
  eligible: z.boolean(),
  tag: z
    .string()
    .length(64)
    .regex(/^[a-f0-9]+$/),
});
const index = z.object({ routes: z.array(route) });
const envelope = z.object({
  jsonrpc: z.literal("2.0"),
  id,
  result: z.unknown().optional(),
  error: z
    .object({ code: z.number().int(), message: z.string(), data: z.unknown().optional() })
    .optional(),
});
const staleDetail = z.array(
  z.object({
    metadata: z
      .object({
        agentBoardVerification: z.literal("stale"),
      })
      .optional(),
  }),
);
const task = z.object({
  id,
  contextId: z.string(),
  status: z.object({
    state: z.enum([
      "TASK_STATE_UNSPECIFIED",
      "TASK_STATE_SUBMITTED",
      "TASK_STATE_WORKING",
      "TASK_STATE_COMPLETED",
      "TASK_STATE_FAILED",
      "TASK_STATE_CANCELED",
      "TASK_STATE_INPUT_REQUIRED",
      "TASK_STATE_REJECTED",
      "TASK_STATE_AUTH_REQUIRED",
    ]),
  }),
});
const terminal: Record<string, true> = {
  TASK_STATE_COMPLETED: true,
  TASK_STATE_FAILED: true,
  TASK_STATE_CANCELED: true,
  TASK_STATE_REJECTED: true,
};
const part = z
  .object({
    text: z.string().optional(),
    data: z.unknown().optional(),
    raw: z.string().optional(),
    url: z.string().optional(),
  })
  .refine(
    ({ text, data, raw, url }) =>
      [text, data, raw, url].filter((content) => content !== undefined).length === 1,
  );
const message = z.object({
  messageId: id,
  contextId: id,
  role: z.literal("ROLE_AGENT"),
  parts: z.array(part).min(1),
});
const sendResult = z.union([z.object({ message }).strict(), z.object({ task }).strict()]);

type Scope = { namespace: string; token: string };
type Config = { origin: string; indexPath: string };

function exactPath(path: string) {
  return (
    path.startsWith("/") &&
    path
      .slice(1)
      .split("/")
      .every(
        (segment) =>
          segment.length > 0 &&
          segment !== "." &&
          segment !== ".." &&
          !/[^A-Za-z0-9._~-]/.test(segment),
      )
  );
}

function config(): Config | undefined {
  const host = process.env.AGENT_BOARD_A2A_ORIGIN;
  const indexPath = process.env.AGENT_BOARD_A2A_INDEX_PATH;
  if (!host || !indexPath || !exactPath(indexPath)) return;
  const url = URL.parse(host);
  if (!url || url.protocol !== "https:" || (host !== url.origin && host !== `${url.origin}/`))
    return;
  return { origin: url.origin, indexPath };
}

function gatewayFetch(url: URL, token: string, init?: RequestInit) {
  const headers = new Headers(init?.headers);
  headers.set("authorization", `Bearer ${token}`);
  return fetch(url, {
    ...init,
    headers,
    redirect: "manual",
    credentials: "omit",
    cache: "no-store",
    signal: AbortSignal.any([AbortSignal.timeout(6000), getRequest().signal]),
  });
}

async function readJSON(response: Response, limit: number): Promise<unknown> {
  if (
    !response.body ||
    response.headers.get("content-type")?.split(";", 1)[0] !== "application/json"
  ) {
    await response.body?.cancel();
    throw new Error("A2A response was not JSON");
  }
  const bounded = response.body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        limit -= chunk.byteLength;
        if (limit < 0) throw new Error("A2A response too large");
        controller.enqueue(chunk);
      },
    }),
  );
  return new Response(bounded).json();
}

async function inspect(cfg: Config | undefined, scope: Scope): Promise<ApiResult<A2ARoute[]>> {
  if (!cfg) return { ok: false, reason: "unavailable" };
  try {
    const url = new URL(cfg.indexPath, cfg.origin);
    url.searchParams.set("namespace", scope.namespace);
    const res = await gatewayFetch(url, scope.token);
    if (res.status !== 200) {
      await res.body?.cancel();
      return {
        ok: false,
        reason: res.status === 401 || res.status === 403 ? "denied" : "unavailable",
      };
    }
    const { routes } = index.parse(await readJSON(res, indexLimit));
    if (
      new Set(routes.map((entry) => entry.path)).size !== routes.length ||
      routes.some(
        (entry) =>
          entry.eligible &&
          (!entry.upstreamId || !exactPath(entry.path) || entry.path === cfg.indexPath),
      )
    ) {
      return { ok: false, reason: "unavailable" };
    }
    return { ok: true, value: routes };
  } catch {
    return { ok: false, reason: "unavailable" };
  }
}

export const loadA2ARoutes = createServerOnlyFn((namespace: string | undefined) =>
  withLegacyGatewayUser(namespace, (scope) => inspect(config(), scope)),
);

const grantPage = z.object({
  path: z.string(),
  capabilityId: z.string(),
  permission: z.string().min(1),
  principals: z
    .array(
      z.object({
        principalKind: z.enum(["user", "workload"]),
        subjectId: z.string().min(1).max(256),
      }),
    )
    .max(50),
  nextPageToken: z.string().max(640),
});
const grantError = z.object({
  reason: z.enum(["sourceChanged", "pageChanged", "unmapped", "unresolved"]),
});

export const loadA2AConfiguredGrants = createServerOnlyFn(
  (
    namespace: string | undefined,
    source: Extract<ConfiguredGrantSource, { kind: "a2a" }>,
    pageToken?: string,
  ) =>
    withLegacyGatewayUser(namespace, async (scope): Promise<ConfiguredGrantResult> => {
      const cfg = config();
      if (!cfg) return { ok: false, reason: "unavailable" };
      const url = new URL(cfg.indexPath, cfg.origin);
      url.searchParams.set("namespace", scope.namespace);
      url.searchParams.set("mode", "configured-grants");
      url.searchParams.set("path", source.path);
      url.searchParams.set("capability", source.capability);
      if (pageToken) url.searchParams.set("pageToken", pageToken);
      try {
        const response = await gatewayFetch(url, scope.token);
        switch (response.status) {
          case 200: {
            const { path, capabilityId, ...page } = grantPage.parse(
              await readJSON(response, indexLimit),
            );
            return path === source.path && capabilityId === source.capability
              ? { ok: true, value: page }
              : { ok: false, reason: "unavailable" };
          }
          case 404:
          case 409: {
            const parsed = grantError.parse(await readJSON(response, indexLimit));
            const reasons = {
              sourceChanged: "source-changed",
              pageChanged: "page-changed",
              unmapped: "unmapped",
              unresolved: "unresolved",
            } satisfies Record<typeof parsed.reason, ConfiguredGrantFailure>;
            return { ok: false, reason: reasons[parsed.reason] };
          }
          default:
            await response.body?.cancel();
            return {
              ok: false,
              reason:
                response.status === 401 || response.status === 403
                  ? "denied"
                  : response.status === 400
                    ? "invalid"
                    : "unavailable",
            };
        }
      } catch {
        return { ok: false, reason: "unavailable" };
      }
    }),
);

async function probe<T>(
  url: URL,
  token: string,
  selection: A2ARoute,
  request: { id: string; method: "SendMessage" | "GetTask"; params: object },
  result: z.ZodType<T>,
): Promise<{ kind: "reply"; value: T } | A2ARejected> {
  try {
    const response = await gatewayFetch(url, token, {
      method: "POST",
      headers: { "Content-Type": contentType, "A2A-Version": selection.version },
      body: JSON.stringify({
        verification: 1,
        tag: selection.tag,
        request: { jsonrpc: "2.0", ...request },
      }),
    });
    if (response.status !== 200) {
      await response.body?.cancel();
      return response.ok ? { kind: "indeterminate" } : { kind: "http", status: response.status };
    }
    const reply = envelope.parse(await readJSON(response, replyLimit));
    if (reply.id !== request.id || (reply.error !== undefined) === (reply.result !== undefined)) {
      return { kind: "indeterminate" };
    }
    if (reply.error) {
      // Gateway can report an internal error after the fixture receives the request.
      if (reply.error.code === -32603) return { kind: "indeterminate" };
      const detail = staleDetail.safeParse(reply.error.data);
      if (
        detail.success &&
        detail.data.some((entry) => entry.metadata?.agentBoardVerification === "stale")
      ) {
        return { kind: "stale" };
      }
      return { kind: "rpc", code: reply.error.code };
    }
    return { kind: "reply", value: result.parse(reply.result) };
  } catch {
    return { kind: "indeterminate" };
  }
}

async function verify(scope: Scope, path: string, originalTag: string): Promise<A2AVerification> {
  const cfg = config();
  if (!cfg) return { kind: "inspection-unavailable" };
  const current = await inspect(cfg, scope);
  if (!current.ok)
    return { kind: current.reason === "denied" ? "inspection-denied" : "inspection-unavailable" };
  const selected = current.value.find((entry) => entry.path === path);
  if (!selected) return { kind: "unmapped" };
  if (originalTag !== selected.tag) return { kind: "stale" };
  if (!selected.eligible) return { kind: "ineligible" };

  const url = new URL(path, cfg.origin);
  const selection = { ...selected, tag: originalTag };
  const correlationId = randomUUID();
  const sent = await probe(
    url,
    scope.token,
    selection,
    {
      id: correlationId,
      method: "SendMessage",
      params: {
        message: {
          messageId: correlationId,
          role: "ROLE_USER",
          parts: [{ text: "Agent Board route verification" }],
        },
        configuration: { returnImmediately: true },
      },
    },
    sendResult,
  );
  if (sent.kind !== "reply") return sent;
  if ("message" in sent.value) {
    const { messageId, parts } = sent.value.message;
    const firstText = parts.find((entry) => entry.text !== undefined)?.text;
    return { kind: "message", correlationId, messageId, text: firstText?.slice(0, 512) };
  }
  const receipt = sent.value.task;
  let observed: Extract<A2AVerification, { kind: "task" }>["observed"];
  if (!Object.hasOwn(terminal, receipt.status.state)) {
    const read = await probe(
      url,
      scope.token,
      selection,
      {
        id: randomUUID(),
        method: "GetTask",
        params: { id: receipt.id },
      },
      task,
    );
    observed =
      read.kind !== "reply"
        ? read
        : read.value.id === receipt.id && read.value.contextId === receipt.contextId
          ? { kind: "state", state: read.value.status.state }
          : { kind: "indeterminate" };
  }
  return {
    kind: "task",
    correlationId,
    taskId: receipt.id,
    sendState: receipt.status.state,
    observed,
  };
}

export const verifyA2ARoute = createServerOnlyFn(
  async (namespace: string, path: string, tag: string) => {
    const { result } = await withLegacyGatewayUser<A2AVerification, never>(
      namespace,
      async (scope) => ({
        ok: true as const,
        value: await verify(scope, path, tag),
      }),
    );
    return result;
  },
);
