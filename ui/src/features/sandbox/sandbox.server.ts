import { RpcError, RpcStatus } from "@agent-board/sdk";
import type { AgentBoard } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { createHash } from "node:crypto";
import { rpcResult, withScopedApi, withScopedUser } from "../../server/session.server";
import type { CreateAttempt, DeleteRequest, SandboxSearch } from "./sandbox-input";
import type {
  CreateResult,
  DeleteResult,
  ReferenceScan,
  SandboxBinding,
  SandboxDetail,
  SandboxPage,
  TaskReference,
} from "./sandbox-types";

const pageSize = 20;
const scanPageSize = 100;
const scanTimeoutMs = 6000;

function workspaceApi<T>(
  namespace: string | undefined,
  action: (client: AgentBoard["workspaces"], signal: AbortSignal) => Promise<T>,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "workspaces", address: process.env.AGENT_BOARD_WORKSPACE_ADDRESS || undefined },
    (api) => action(api.workspaces, signal),
  );
}

function taskReferences(namespace: string | undefined, workspaceId: string) {
  const signal = getRequest().signal;
  const tasks: TaskReference[] = [];
  return withScopedApi(
    namespace,
    { role: "execution", address: process.env.AGENT_BOARD_EXECUTION_ADDRESS || undefined },
    async ({ execution }) => {
      const deadline = Date.now() + scanTimeoutMs;
      const tokens = new Set<string>();
      const seen = new Set<string>();
      let pageToken: string | undefined;
      do {
        const page = await execution.tasks.list({
          workspaceId,
          pageToken,
          pageSize: scanPageSize,
          signal,
          deadline,
        });
        for (const { id, executable } of page.tasks) {
          if (seen.has(id)) continue;
          seen.add(id);
          tasks.push({ id, executable });
        }
        pageToken = page.nextPageToken;
        if (pageToken && tokens.has(pageToken)) {
          throw new RpcError(RpcStatus.DATA_LOSS, "Execution repeated a Task page token");
        }
        if (pageToken) tokens.add(pageToken);
      } while (pageToken);
      return createHash("sha256")
        .update(JSON.stringify([...seen].sort()))
        .digest("hex");
    },
  ).then(({ session, result }) => {
    const references: ReferenceScan = result.ok
      ? { complete: true, tasks, review: result.value }
      : { complete: false, tasks, reason: result.reason };
    return { session, references };
  });
}

async function recordedBinding(
  client: AgentBoard["workspaces"],
  signal: AbortSignal,
  id: string,
): Promise<SandboxBinding | null> {
  // Start just before this ID's prefix rather than walking unrelated inventory pages.
  const target = Buffer.from(id);
  const deadline = Date.now() + scanTimeoutMs;
  let afterWorkspaceId = id.replace(/.$/su, "") || undefined;
  do {
    const page = await client.list({ afterWorkspaceId, pageSize: scanPageSize, signal, deadline });
    const found = page.workspaces.find((workspace) => workspace.id === id);
    if (found) return found;
    const next = page.nextAfterWorkspaceId;
    if (!next || Buffer.compare(Buffer.from(next), target) >= 0) return null;
    if (afterWorkspaceId && Buffer.compare(Buffer.from(next), Buffer.from(afterWorkspaceId)) <= 0) {
      throw new RpcError(RpcStatus.DATA_LOSS, "Workspace did not advance the inventory cursor");
    }
    afterWorkspaceId = next;
  } while (afterWorkspaceId);
  return null;
}

export const loadSandbox = createServerOnlyFn(async (search: SandboxSearch) => {
  const { namespace, workspace } = search;
  if (search.create) {
    return {
      mode: "create" as const,
      ...(await withScopedUser<null, never>(namespace, allowScope)),
    };
  }
  if (!workspace) {
    const page = await workspaceApi(namespace, (client, signal): Promise<SandboxPage> =>
      client.list({ afterWorkspaceId: search.after, pageSize, signal }),
    );
    return { mode: "list" as const, ...page };
  }
  const [workspaceResult, execution] = await Promise.all([
    workspaceApi(namespace, async (client, signal) => {
      const [binding, observation] = await Promise.all([
        rpcResult(() => recordedBinding(client, signal, workspace)),
        rpcResult(() => client.get(workspace, { signal })),
      ]);
      return { binding, observation };
    }),
    taskReferences(namespace, workspace),
  ]);
  const { session, result } = workspaceResult;
  const differentSubject =
    session.state === "signed-in" &&
    execution.session.state === "signed-in" &&
    session.user.subject !== execution.session.user.subject;
  const value: SandboxDetail = {
    binding: result.ok ? result.value.binding : result,
    observation: result.ok ? result.value.observation : result,
    references: differentSubject
      ? { complete: false, tasks: [], reason: "denied" }
      : execution.references,
  };
  return { mode: "detail" as const, session, value };
});

async function allowScope() {
  return { ok: true, value: null } as const;
}

export const createSandbox = createServerOnlyFn(
  async (attempt: CreateAttempt): Promise<CreateResult> => {
    const { namespace, subject, operationId, image, ttlSeconds } = attempt;
    const scope = await withScopedUser<null, never>(namespace, allowScope);
    if (!scope.result.ok) return scope.result;
    if (scope.session.state !== "signed-in" || scope.session.user.subject !== subject) {
      return { ok: false, reason: "denied" };
    }
    const { result } = await workspaceApi(
      namespace,
      async (client, signal): Promise<CreateResult> => {
        try {
          const { id } = await client.create(
            {
              operationId,
              image,
              ttl: ttlSeconds === undefined ? undefined : { seconds: BigInt(ttlSeconds), nanos: 0 },
            },
            { signal },
          );
          return { ok: true, value: { id } };
        } catch (error) {
          if (error instanceof RpcError) {
            switch (error.code) {
              case RpcStatus.ALREADY_EXISTS:
                return { ok: false, reason: "conflict" };
              case RpcStatus.INVALID_ARGUMENT:
              case RpcStatus.OUT_OF_RANGE:
                return { ok: false, reason: "invalid" };
              case RpcStatus.UNAUTHENTICATED:
                return { ok: false, reason: "signed-out" };
              case RpcStatus.PERMISSION_DENIED:
                return { ok: false, reason: "denied" };
            }
          }
          // FAILED_PRECONDITION means outcome unknown, as can a lost reply or failed provider read.
          return { ok: false, reason: "unknown" };
        }
      },
    );
    return result.ok ? result.value : result;
  },
);

export const deleteSandbox = createServerOnlyFn(
  async (request: DeleteRequest): Promise<DeleteResult> => {
    const { namespace, subject, workspace, review } = request;
    const { session, references } = await taskReferences(namespace, workspace);
    if (session.state !== "signed-in" || session.user.subject !== subject) {
      return {
        state: "failed",
        dispatched: false,
        reason: session.state === "signed-in" ? "denied" : session.state,
      };
    }
    if (!references.complete || references.review !== review) {
      return { state: "blocked", references };
    }

    // This is a preflight, not a lock on Task configuration. Both roles revalidate the request session.
    let dispatched = false;
    const { result } = await workspaceApi(namespace, async (client, signal): Promise<null> => {
      dispatched = true;
      await client.delete(workspace, { signal });
      return null;
    });
    return result.ok
      ? { state: "deleted" }
      : { state: "failed", reason: result.reason, dispatched };
  },
);
