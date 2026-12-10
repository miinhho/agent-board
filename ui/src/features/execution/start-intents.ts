import type { ApiFailure, ApiResult } from "../../server/session.server";

export type StartScope = Readonly<{ subject: string; namespace: string; taskId: string }>;
export type StartRequest = StartScope & Readonly<{ operationId: string; input: string }>;

type StartEntry =
  | { state: "pending"; intent: StartRequest }
  | { state: "uncertain"; intent: StartRequest; reason: ApiFailure }
  | { state: "rejected"; input: string; reason: ApiFailure }
  | { state: "started"; runId: string };

function scopeKey({ subject, namespace, taskId }: StartScope) {
  return JSON.stringify([subject, namespace, taskId]);
}

export function createStartIntents(
  write: (intent: StartRequest) => Promise<ApiResult<{ id: string }>>,
) {
  const entries = new Map<string, StartEntry>();
  const listeners = new Set<() => void>();

  function notify() {
    for (const listener of listeners) listener();
  }

  function put(key: string, entry: StartEntry) {
    entries.set(key, entry);
    notify();
  }

  return {
    get: (scope: StartScope) => entries.get(scopeKey(scope)),
    subscribe(listener: () => void) {
      listeners.add(listener);
      return () => listeners.delete(listener);
    },
    clear() {
      if (!entries.size) return;
      entries.clear();
      notify();
    },
    clearReceipt(scope: StartScope) {
      const key = scopeKey(scope);
      if (entries.get(key)?.state !== "started") return;
      entries.delete(key);
      notify();
    },
    async start(scope: StartScope, input: string) {
      const key = scopeKey(scope);
      const prior = entries.get(key);
      if (prior?.state === "pending" || prior?.state === "started") return;
      const retry = prior?.state === "uncertain";
      const intent = retry ? prior.intent : { ...scope, operationId: crypto.randomUUID(), input };
      const pending = { state: "pending", intent } as const;
      put(key, pending);

      let result: ApiResult<{ id: string }>;
      try {
        result = await write(intent);
      } catch {
        result = { ok: false, reason: "unavailable" };
      }
      if (entries.get(key) !== pending) return;

      if (result.ok) {
        put(key, { state: "started", runId: result.value.id });
        return result.value.id;
      }
      const { reason } = result;
      // A retry's rejection cannot tell us whether the original request committed.
      put(
        key,
        retry || reason === "unavailable"
          ? { state: "uncertain", intent, reason }
          : { state: "rejected", input: intent.input, reason },
      );
    },
  };
}
