import { getCaller, RpcError, RpcStatus } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import {
  deleteCookie,
  getCookie,
  setCookie,
  setResponseHeader,
} from "@tanstack/react-start/server";
import { randomBytes } from "node:crypto";

const ttl = 8 * 60 * 60;
const maxSessions = 1024;
const sessions = new Map<string, { token: string; expiresAt: number }>();

function config() {
  const address = process.env.AGENT_BOARD_ADDRESS;
  if (!address) throw new Error("AGENT_BOARD_ADDRESS is required");
  const local = process.env.AGENT_BOARD_LOCAL_HTTP === "1";
  if (local && !/^(127\.0\.0\.1|\[::1\]):[0-9]+$/.test(address)) {
    throw new Error("Plaintext console connections require a literal loopback address");
  }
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

async function verifiedUser(token: string) {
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
  setResponseHeader("Cache-Control", "private, no-store");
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
  sessions.set(id, { token, expiresAt: now + ttl * 1000 });
  setCookie(name, id, { ...options, maxAge: ttl });
  return { ok: true } as const;
});

export const endSession = createServerOnlyFn(() => {
  setResponseHeader("Cache-Control", "private, no-store");
  revoke();
});

export const currentUser = createServerOnlyFn(async () => {
  setResponseHeader("Cache-Control", "private, no-store");
  const id = getCookie(cookie().name);
  const session = id ? sessions.get(id) : undefined;
  if (!session) return { state: "signed-out" } as const;
  if (session.expiresAt <= Date.now()) {
    revoke();
    return { state: "signed-out" } as const;
  }
  try {
    const user = await verifiedUser(session.token);
    if (!user) {
      revoke();
      return { state: "signed-out" } as const;
    }
    return { state: "signed-in", user } as const;
  } catch {
    return { state: "unavailable" } as const;
  }
});
