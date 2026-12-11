import { AgentBoard, getCaller, RpcError, RpcStatus } from "@agent-board/sdk";
import type { Role } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { deleteCookie, getCookie, setCookie } from "@tanstack/react-start/server";
import { randomBytes } from "node:crypto";

const ttl = 8 * 60 * 60;
const maxSessions = 1024;
const sessions = new Map<string, { token: string; expiresAt: number; generation: string }>();

function checkTransport(address: string, local: boolean) {
  if (local && !/^(127\.0\.0\.1|\[::1\]):[0-9]+$/.test(address)) {
    throw new Error("Plaintext console connections require a literal loopback address");
  }
}

function config() {
  const address = process.env.AGENT_BOARD_ADDRESS;
  if (!address) throw new Error("AGENT_BOARD_ADDRESS is required");
  const local = process.env.AGENT_BOARD_LOCAL_HTTP === "1";
  checkTransport(address, local);
  return { address, local };
}

function cookie() {
  const local = process.env.AGENT_BOARD_LOCAL_HTTP === "1";
  const name = local ? "agent-board-session" : "__Host-agent-board-session";
  return {
    name,
    options: { httpOnly: true, secure: !local, sameSite: "strict" as const, path: "/" },
  };
}

function revoke() {
  const { name, options } = cookie();
  const id = getCookie(name);
  if (id) sessions.delete(id);
  deleteCookie(name, options);
}

type SessionUser = { subject: string; namespaces: string[] };

async function verifiedUser(token: string): Promise<SessionUser | null> {
  const { address, local } = config();
  try {
    const caller = await getCaller({ address, token, tls: !local, timeoutMs: 4000 });
    if (caller.principalKind !== "user") return null;
    return { subject: caller.subjectId, namespaces: caller.namespaces };
  } catch (error) {
    if (error instanceof RpcError && error.code === RpcStatus.UNAUTHENTICATED) return null;
    throw error;
  }
}

export const beginSession = createServerOnlyFn(async (token: string) => {
  const user = await verifiedUser(token);
  if (!user) return { ok: false, reason: "credential" } as const;
  const now = Date.now();
  for (const [id, entry] of sessions) {
    if (entry.expiresAt <= now) sessions.delete(id);
  }
  const { name, options } = cookie();
  const previous = getCookie(name);
  if (previous) sessions.delete(previous);
  if (sessions.size >= maxSessions) return { ok: false, reason: "capacity" } as const;
  const id = randomBytes(32).toString("base64url");
  sessions.set(id, {
    token,
    expiresAt: now + ttl * 1000,
    generation: randomBytes(16).toString("base64url"),
  });
  setCookie(name, id, { ...options, maxAge: ttl });
  return { ok: true } as const;
});

export const endSession = createServerOnlyFn((generation: string) => {
  const id = getCookie(cookie().name);
  if (!id || sessions.get(id)?.generation !== generation) return;
  // Invalidate this credential without an old response clearing a newer session cookie.
  sessions.delete(id);
});

type Authenticated = { state: "signed-in"; user: SessionUser; token: string; generation: string };
type Authentication = Authenticated | { state: "signed-out" } | { state: "unavailable" };
type Session = Omit<Authenticated, "token"> | Exclude<Authentication, Authenticated>;

async function authenticate(): Promise<Authentication> {
  const id = getCookie(cookie().name);
  const entry = id ? sessions.get(id) : undefined;
  if (!id || !entry) return { state: "signed-out" };
  if (entry.expiresAt <= Date.now()) {
    revoke();
    return { state: "signed-out" };
  }
  try {
    const user = await verifiedUser(entry.token);
    if (sessions.get(id) !== entry) return { state: "signed-out" };
    if (!user) {
      revoke();
      return { state: "signed-out" };
    }
    return { state: "signed-in", user, token: entry.token, generation: entry.generation };
  } catch {
    return { state: "unavailable" };
  }
}

export const verifySession = createServerOnlyFn(async (): Promise<Session> => {
  const auth = await authenticate();
  if (auth.state !== "signed-in") return auth;
  const { state, user, generation } = auth;
  return { state, user, generation };
});

export type ApiFailure =
  | "signed-out"
  | "unavailable"
  | "namespace-required"
  | "denied"
  | "not-found"
  | "invalid"
  | "conflict";
export type ApiResult<T, Failure extends string = ApiFailure> =
  | { ok: true; value: T }
  | { ok: false; reason: Failure };

export const rpcResult = createServerOnlyFn(async function rpcResult<T>(
  action: () => Promise<T>,
): Promise<ApiResult<T>> {
  try {
    return { ok: true, value: await action() };
  } catch (error) {
    if (error instanceof RpcError) {
      switch (error.code) {
        case RpcStatus.UNAUTHENTICATED:
          return { ok: false, reason: "signed-out" };
        case RpcStatus.PERMISSION_DENIED:
          return { ok: false, reason: "denied" };
        case RpcStatus.NOT_FOUND:
          return { ok: false, reason: "not-found" };
        case RpcStatus.INVALID_ARGUMENT:
        case RpcStatus.OUT_OF_RANGE:
          return { ok: false, reason: "invalid" };
        case RpcStatus.ALREADY_EXISTS:
        case RpcStatus.ABORTED:
        case RpcStatus.FAILED_PRECONDITION:
          return { ok: false, reason: "conflict" };
      }
    }
    return { ok: false, reason: "unavailable" };
  }
});

export type SubjectGuard<Failure extends string> = string | { subject: string; mismatch: Failure };

export const withScopedUser = createServerOnlyFn(async function withScopedUser<
  T,
  Failure extends string,
>(
  namespace: string | undefined,
  action: (scope: {
    namespace: string;
    token: string;
    generation: string;
  }) => Promise<ApiResult<T, Failure>>,
  subjectGuard?: SubjectGuard<Failure>,
): Promise<{
  session: Session;
  result: ApiResult<T, ApiFailure | Failure>;
}> {
  const auth = await authenticate();
  if (auth.state !== "signed-in")
    return { session: auth, result: { ok: false, reason: auth.state } };
  const { token, ...session } = auth;
  if (!namespace) return { session, result: { ok: false, reason: "namespace-required" } };
  const expected = typeof subjectGuard === "string" ? subjectGuard : subjectGuard?.subject;
  if (expected !== undefined && session.user.subject !== expected) {
    const reason = typeof subjectGuard === "object" ? subjectGuard.mismatch : "denied";
    return { session, result: { ok: false, reason } };
  }
  if (!session.user.namespaces.includes(namespace))
    return { session, result: { ok: false, reason: "denied" } };
  return { session, result: await action({ namespace, token, generation: auth.generation }) };
});

export const withScopedApi = createServerOnlyFn(async function withScopedApi<
  T,
  Mismatch extends string = never,
>(
  namespace: string | undefined,
  endpoint: { role: Role; address?: string },
  action: (api: AgentBoard, generation: string) => Promise<T>,
  subjectGuard?: SubjectGuard<Mismatch>,
): Promise<{ session: Session; result: ApiResult<T, ApiFailure | Mismatch> }> {
  return withScopedUser<T, ApiFailure | Mismatch>(
    namespace,
    ({ namespace, token, generation }) =>
      rpcResult(async () => {
        const { address, local } = config();
        if (endpoint.address) checkTransport(endpoint.address, local);
        const api = new AgentBoard({
          namespace,
          address,
          token,
          tls: !local,
          timeoutMs: 6000,
          roles: endpoint.address ? { [endpoint.role]: { address: endpoint.address } } : undefined,
        });
        try {
          return await action(api, generation);
        } finally {
          api.close();
        }
      }),
    subjectGuard,
  );
});
