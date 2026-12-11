import { AccessAuthority, AgentBoard, getCaller, RpcError, RpcStatus } from "@agent-board/sdk";
import type { Role } from "@agent-board/sdk";
import { PrincipalKind } from "@agent-board/sdk/access/v1";
import { createServerOnlyFn } from "@tanstack/react-start";
import { deleteCookie, getCookie, setCookie } from "@tanstack/react-start/server";
import { randomBytes } from "node:crypto";

const ttl = 8 * 60 * 60;
const maxSessions = 1024;
type AccessBinding = { subject: string; authorityId: string };
type InboxBinding = { subject: string; binding: string };
export type AccessActor = AccessBinding & { generation: string };
type SessionEntry = {
  token: string;
  expiresAt: number;
  generation: string;
  access?: AccessBinding;
  inbox?: InboxBinding;
};
const sessions = {
  workbench: new Map<string, SessionEntry>(),
  access: new Map<string, SessionEntry>(),
};
type SessionKind = keyof typeof sessions;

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

function readSelectedInbox() {
  const authorityId = process.env.AGENT_BOARD_WORKBENCH_INBOX_AUTHORITY_ID;
  if (authorityId === undefined) return undefined;
  const address = process.env.AGENT_BOARD_INBOX_ADDRESS;
  if (!address || !/^[!-~]{1,128}$/.test(authorityId) || process.env.AGENT_BOARD_LOCAL_HTTP === "1")
    return null;
  try {
    const endpoint = new URL(`grpcs://${address}`);
    if (
      !endpoint.hostname ||
      !endpoint.port ||
      endpoint.port === "0" ||
      endpoint.href !== `grpcs://${address}` ||
      endpoint.host !== address
    )
      return null;
    return { address, authorityId, binding: randomBytes(16).toString("base64url") };
  } catch {
    return null;
  }
}

const selectedInbox = readSelectedInbox();

function workbenchTransport() {
  if (selectedInbox === null) throw new Error("Invalid selected Inbox binding");
  return selectedInbox ? { address: selectedInbox.address, local: false } : config();
}

function cookie(kind: SessionKind) {
  if (kind === "access") {
    return {
      name: "__Host-agent-board-access-session",
      options: { httpOnly: true, secure: true, sameSite: "strict" as const, path: "/" },
    };
  }
  const local = process.env.AGENT_BOARD_LOCAL_HTTP === "1";
  const name = local ? "agent-board-session" : "__Host-agent-board-session";
  return {
    name,
    options: { httpOnly: true, secure: !local, sameSite: "strict" as const, path: "/" },
  };
}

function revoke(kind: SessionKind) {
  const { name, options } = cookie(kind);
  const id = getCookie(name);
  if (id) sessions[kind].delete(id);
  deleteCookie(name, options);
}

function readStoredSession(kind: SessionKind) {
  const id = getCookie(cookie(kind).name);
  const entry = id ? sessions[kind].get(id) : undefined;
  if (!id || !entry) return undefined;
  if (entry.expiresAt <= Date.now()) {
    if (kind === "access" || selectedInbox !== undefined) sessions[kind].delete(id);
    else revoke(kind);
    return undefined;
  }
  return { id, entry };
}

type AccessEndpoint = { address: string; authorityId: string; timeoutMs: number };

function accessEndpoint(): AccessEndpoint | undefined {
  const address = process.env.AGENT_BOARD_ACCESS_ADDRESS;
  const authorityId = process.env.AGENT_BOARD_ACCESS_AUTHORITY_ID;
  if (address === undefined && authorityId === undefined) return undefined;
  if (!address || !authorityId || !/^[!-~]{1,128}$/.test(authorityId)) {
    throw new Error("Access authority address and ID are both required");
  }
  const endpoint = new URL(address);
  if (!endpoint.hostname || !endpoint.port || address !== `grpcs://${endpoint.host}`) {
    throw new Error("Access requires a grpcs://host:port endpoint");
  }
  return { address: endpoint.host, authorityId, timeoutMs: 4000 };
}

export const accessConfigured = createServerOnlyFn(() => {
  try {
    return accessEndpoint() !== undefined;
  } catch {
    return false;
  }
});

type SessionUser = { subject: string; namespaces: string[] };

async function verifiedUser(token: string): Promise<SessionUser | null> {
  const { address, local } = workbenchTransport();
  try {
    const caller = await getCaller({ address, token, tls: !local, timeoutMs: 4000 });
    if (caller.principalKind !== "user") return null;
    if (selectedInbox && (caller.authorityId !== selectedInbox.authorityId || !caller.subjectId)) {
      throw new Error("Inbox caller did not match the pinned authority");
    }
    return { subject: caller.subjectId, namespaces: caller.namespaces };
  } catch (error) {
    if (error instanceof RpcError && error.code === RpcStatus.UNAUTHENTICATED) return null;
    throw error;
  }
}

function establishSession(
  kind: SessionKind,
  token: string,
  access?: AccessBinding,
  inbox?: InboxBinding,
) {
  const store = sessions[kind];
  const now = Date.now();
  for (const [id, entry] of store) {
    if (entry.expiresAt <= now) store.delete(id);
  }
  const { name, options } = cookie(kind);
  const previous = getCookie(name);
  if (previous) store.delete(previous);
  if (store.size >= maxSessions) return { ok: false, reason: "capacity" } as const;
  const id = randomBytes(32).toString("base64url");
  store.set(id, {
    token,
    expiresAt: now + ttl * 1000,
    generation: randomBytes(16).toString("base64url"),
    access,
    inbox,
  });
  setCookie(name, id, { ...options, maxAge: ttl });
  return { ok: true } as const;
}

export const beginSession = createServerOnlyFn(async (token: string) => {
  const user = await verifiedUser(token);
  if (!user) return { ok: false, reason: "credential" } as const;
  return establishSession(
    "workbench",
    token,
    undefined,
    selectedInbox ? { subject: user.subject, binding: selectedInbox.binding } : undefined,
  );
});

export const beginAccessSession = createServerOnlyFn(async (token: string) => {
  const endpoint = accessEndpoint();
  if (!endpoint) return { ok: false, reason: "not-configured" } as const;
  const client = new AccessAuthority({ ...endpoint, token });
  try {
    const caller = await client.getCaller();
    if (caller.principalKind !== "user") return { ok: false, reason: "credential" } as const;
    return establishSession("access", token, {
      subject: caller.subjectId,
      authorityId: caller.authorityId,
    });
  } catch (error) {
    if (error instanceof RpcError && error.code === RpcStatus.UNAUTHENTICATED)
      return { ok: false, reason: "credential" } as const;
    throw error;
  } finally {
    client.close();
  }
});

export const endSession = createServerOnlyFn((generation: string) => {
  const id = getCookie(cookie("workbench").name);
  if (!id || sessions.workbench.get(id)?.generation !== generation) return;
  // Invalidate this credential without an old response clearing a newer session cookie.
  sessions.workbench.delete(id);
});

export const endAccessSession = createServerOnlyFn((generation: string) => {
  const id = getCookie(cookie("access").name);
  if (!id || sessions.access.get(id)?.generation !== generation) return;
  // Leave the browser cookie alone so a late reply cannot clear a replacement.
  sessions.access.delete(id);
});

type SignedInSession = {
  state: "signed-in";
  user: SessionUser;
  generation: string;
  inboxBinding?: string;
};
type Session = SignedInSession | { state: "signed-out" } | { state: "unavailable" };
type Authentication = (SignedInSession & { token: string }) | Exclude<Session, SignedInSession>;

async function authenticate(): Promise<Authentication> {
  const session = readStoredSession("workbench");
  if (!session) return { state: "signed-out" };
  const { id, entry } = session;
  if (entry.inbox?.binding !== selectedInbox?.binding) return { state: "signed-out" };
  try {
    const user = await verifiedUser(entry.token);
    if (sessions.workbench.get(id) !== entry) return { state: "signed-out" };
    if (!user) {
      if (entry.inbox) sessions.workbench.delete(id);
      else revoke("workbench");
      return { state: "signed-out" };
    }
    if (entry.inbox && user.subject !== entry.inbox.subject) {
      sessions.workbench.delete(id);
      return { state: "signed-out" };
    }
    return {
      state: "signed-in",
      user,
      token: entry.token,
      generation: entry.generation,
      inboxBinding: entry.inbox?.binding,
    };
  } catch {
    return { state: "unavailable" };
  }
}

export const verifySession = createServerOnlyFn(async (): Promise<Session> => {
  const auth = await authenticate();
  if (auth.state !== "signed-in") return auth;
  const { state, user, generation, inboxBinding } = auth;
  return { state, user, generation, inboxBinding };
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

export type AccessFailure = ApiFailure | "not-configured";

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

export const withAccessAdmin = createServerOnlyFn(async function withAccessAdmin<
  Result extends ApiResult<unknown, string>,
>(
  action: (client: AccessAuthority, actor: AccessActor) => Promise<Result>,
  expected?: AccessActor,
): Promise<Result | { ok: false; reason: AccessFailure }> {
  let endpoint: AccessEndpoint | undefined;
  try {
    endpoint = accessEndpoint();
  } catch {
    return { ok: false, reason: "unavailable" };
  }
  if (!endpoint) return { ok: false, reason: "not-configured" };
  const session = readStoredSession("access");
  if (!session?.entry.access) return { ok: false, reason: "signed-out" };
  const { id, entry } = session;
  const { subject, authorityId } = session.entry.access;
  const generation = entry.generation;
  if (authorityId !== endpoint.authorityId) return { ok: false, reason: "unavailable" };
  if (
    expected &&
    (expected.subject !== subject ||
      expected.authorityId !== authorityId ||
      expected.generation !== generation)
  )
    return { ok: false, reason: "denied" };

  let client: AccessAuthority;
  try {
    client = new AccessAuthority({
      ...endpoint,
      token: entry.token,
      expectedPrincipal: { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: subject },
    });
  } catch {
    return { ok: false, reason: "unavailable" };
  }
  try {
    // The SDK verifies the pinned identity; the receiver checks admin privilege.
    const result = await action(client, { subject, authorityId, generation });
    if (sessions.access.get(id) !== entry) return { ok: false, reason: "signed-out" };
    if (!result.ok && result.reason === "signed-out") sessions.access.delete(id);
    return result;
  } finally {
    client.close();
  }
});

export const verifyAccessNavigation = createServerOnlyFn(async () => {
  const result = await withAccessAdmin((client) => rpcResult(() => client.getCaller()));
  if (result.ok) return result.value.accessAdmin ? "admin" : "denied";
  if (result.reason === "signed-out" || result.reason === "not-configured") return result.reason;
  return "unavailable";
});

export type SubjectGuard<Failure extends string> = string | { subject: string; mismatch: Failure };

export type ScopedSession = {
  namespace: string;
  generation: string;
  subject: string;
  inboxBinding?: string;
};

async function withWorkbenchScope<T, Failure extends string>(
  namespace: string | undefined,
  action: (scope: ScopedSession, token: string) => Promise<ApiResult<T, Failure>>,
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
  const { generation, inboxBinding } = session;
  const result = await action(
    { namespace, generation, subject: session.user.subject, inboxBinding },
    token,
  );
  if (
    inboxBinding !== undefined &&
    readStoredSession("workbench")?.entry.generation !== generation
  ) {
    return { session: { state: "signed-out" }, result: { ok: false, reason: "signed-out" } };
  }
  return { session, result };
}

export const withScopedSession = createServerOnlyFn(
  <T, Failure extends string>(
    namespace: string | undefined,
    action: (scope: ScopedSession) => Promise<ApiResult<T, Failure>>,
  ) => withWorkbenchScope(namespace, (scope) => action(scope)),
);

export const withLegacyGatewayUser = createServerOnlyFn(
  <T, Failure extends string>(
    namespace: string | undefined,
    action: (scope: { namespace: string; token: string }) => Promise<ApiResult<T, Failure>>,
  ) =>
    withWorkbenchScope<T, Failure | ApiFailure>(namespace, (scope, token) =>
      scope.inboxBinding === undefined
        ? action({ namespace: scope.namespace, token })
        : Promise.resolve({ ok: false, reason: "denied" }),
    ),
);

export const withScopedApi = createServerOnlyFn(async function withScopedApi<
  R extends Role,
  T,
  Mismatch extends string = never,
>(
  namespace: string | undefined,
  endpoint: { role: R; address?: string },
  action: (client: AgentBoard[R], scope: ScopedSession) => Promise<T>,
  subjectGuard?: SubjectGuard<Mismatch>,
): Promise<{ session: Session; result: ApiResult<T, ApiFailure | Mismatch> }> {
  return withWorkbenchScope<T, ApiFailure | Mismatch>(
    namespace,
    async (scope, token) => {
      if (selectedInbox && endpoint.role !== "inbox") return { ok: false, reason: "denied" };
      return rpcResult(async () => {
        const { address, local } = workbenchTransport();
        const override = selectedInbox ? undefined : endpoint.address;
        if (override) checkTransport(override, local);
        const api = new AgentBoard({
          namespace: scope.namespace,
          address,
          token,
          tls: !local,
          timeoutMs: 6000,
          roles: override ? { [endpoint.role]: { address: override } } : undefined,
        });
        try {
          return await action(api[endpoint.role], scope);
        } finally {
          api.close();
        }
      });
    },
    subjectGuard,
  );
});
