import { Buffer } from "node:buffer";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import {
  StreamableHTTPClientTransport,
  StreamableHTTPError,
} from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { ErrorCode, ListToolsResultSchema, McpError } from "@modelcontextprotocol/sdk/types.js";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { z } from "zod";
import { withLegacyGatewayUser, type ApiFailure } from "../../server/session.server";

const timeoutMs = 6000;
const byteLimit = 4 * 1024 * 1024;
const maxToolPages = 32;
const pathMap = z.record(z.string(), z.record(z.string(), z.string()));
const callEnvelope = z.object({
  content: z.array(z.unknown()).default([]),
  structuredContent: z.unknown().optional(),
  isError: z.boolean().optional(),
});

type McpResult<T> =
  | { ok: true; value: T }
  | { ok: false; reason: ApiFailure | "route-unconfigured" };
type McpTool = { name: string; description?: string; inputSchema: Record<string, unknown> };

function configuredEndpoint(namespace: string, publicationId: string): URL | undefined {
  const host = process.env.AGENT_BOARD_MCP_ORIGIN;
  const paths = process.env.AGENT_BOARD_MCP_PATHS;
  if (!host || !paths || !/^https?:\/\/[^/?#\\\s]+\/?$/.test(host)) return;
  const origin = URL.parse(host);
  if (!origin || origin.username || origin.password) return;
  if (
    origin.protocol !== "https:" &&
    !(
      process.env.AGENT_BOARD_LOCAL_HTTP === "1" &&
      /^http:\/\/(?:127\.0\.0\.1|\[::1\])(?::[0-9]+)?\/?$/.test(host)
    )
  )
    return;

  const map = pathMap.parse(JSON.parse(paths));
  if (!Object.hasOwn(map, namespace) || !Object.hasOwn(map[namespace], publicationId)) return;
  const path = map[namespace][publicationId];
  if (
    !path.startsWith("/") ||
    path.startsWith("//") ||
    // Reject controls before URL parsing can strip or escape them.
    // oxlint-disable-next-line eslint/no-control-regex
    /[?#%\\\s\u0000-\u001f\u007f]/u.test(path) ||
    /(?:^|\/)\.{1,2}(?:\/|$)/.test(path)
  )
    return;
  return new URL(path, origin);
}

function pinnedFetch(endpoint: URL, token: string, deadline: AbortSignal) {
  let remaining = byteLimit;
  return async (url: string | URL, init?: RequestInit): Promise<Response> => {
    if (new URL(url).href !== endpoint.href) throw new Error("Unexpected MCP destination");
    const body = init?.body;
    if (body != null && (typeof body !== "string" || Buffer.byteLength(body) > byteLimit)) {
      throw new StreamableHTTPError(413, "MCP request too large");
    }
    const headers = new Headers(init?.headers);
    headers.set("authorization", `Bearer ${token}`);
    const response = await fetch(endpoint, {
      method: init?.method,
      headers,
      body,
      redirect: "error",
      credentials: "omit",
      cache: "no-store",
      signal: init?.signal ? AbortSignal.any([deadline, init.signal]) : deadline,
    });
    if (!response.ok) {
      await response.body?.cancel();
      if (response.status === 405 && (init?.method === "GET" || init?.method === "DELETE")) {
        return new Response(null, { status: 405 });
      }
      throw new StreamableHTTPError(response.status, "Gateway rejected MCP request");
    }
    if (!response.body) return response;
    const bounded = response.body.pipeThrough(
      new TransformStream<Uint8Array, Uint8Array>({
        transform(chunk, controller) {
          remaining -= chunk.byteLength;
          if (remaining < 0) throw new Error("MCP response too large");
          controller.enqueue(chunk);
        },
      }),
    );
    return new Response(bounded, { status: response.status, headers: response.headers });
  };
}

function failureReason(error: unknown): ApiFailure {
  if (error instanceof StreamableHTTPError) {
    switch (error.code) {
      case 401:
        return "signed-out";
      case 403:
        return "denied";
      case 404:
        return "not-found";
      case 400:
      case 413:
      case 422:
        return "invalid";
      case 409:
        return "conflict";
    }
  }
  if (error instanceof McpError) {
    if (error.code === ErrorCode.MethodNotFound) return "not-found";
    if (error.code === ErrorCode.InvalidParams || error.code === ErrorCode.InvalidRequest) {
      return "invalid";
    }
  }
  return "unavailable";
}

async function withPublication<T>(
  namespace: string,
  publicationId: string,
  action: (client: Client, signal: AbortSignal) => Promise<T>,
): Promise<McpResult<T>> {
  const { result } = await withLegacyGatewayUser(
    namespace,
    async ({ token }): Promise<McpResult<T>> => {
      try {
        const endpoint = configuredEndpoint(namespace, publicationId);
        if (!endpoint) return { ok: false, reason: "route-unconfigured" };
        const signal = AbortSignal.any([AbortSignal.timeout(timeoutMs), getRequest().signal]);
        const transport = new StreamableHTTPClientTransport(endpoint, {
          fetch: pinnedFetch(endpoint, token, signal),
          requestInit: { redirect: "error" },
          reconnectionOptions: {
            initialReconnectionDelay: 0,
            maxReconnectionDelay: 0,
            reconnectionDelayGrowFactor: 1,
            maxRetries: 0,
          },
        });
        const client = new Client({ name: "agent-board-console", version: "1" });
        try {
          await client.connect(transport, { signal });
          return { ok: true, value: await action(client, signal) };
        } finally {
          try {
            if (transport.sessionId && !signal.aborted) await transport.terminateSession();
          } catch {
            // Session cleanup must not change the outcome of a completed tool call.
          } finally {
            await client.close();
          }
        }
      } catch (error) {
        return { ok: false, reason: failureReason(error) };
      }
    },
  );
  return result;
}

export const listMcpTools = createServerOnlyFn((namespace: string, publicationId: string) =>
  withPublication(namespace, publicationId, async (client, signal) => {
    const tools: McpTool[] = [];
    let cursor: string | undefined;
    for (let page = 0; page < maxToolPages; page++) {
      const result = await client.request(
        { method: "tools/list", params: cursor ? { cursor } : undefined },
        ListToolsResultSchema,
        { signal },
      );
      for (const { name, description, inputSchema } of result.tools) {
        tools.push({ name, description, inputSchema });
      }
      cursor = result.nextCursor;
      if (!cursor) return tools;
    }
    throw new Error("Too many MCP tool pages");
  }),
);

export const callMcpTool = createServerOnlyFn(
  (namespace: string, publicationId: string, name: string, args: Record<string, unknown>) =>
    withPublication(namespace, publicationId, (client, signal) =>
      // The tool's success schema does not describe its error payloads.
      client.request({ method: "tools/call", params: { name, arguments: args } }, callEnvelope, {
        signal,
      }),
    ),
);
