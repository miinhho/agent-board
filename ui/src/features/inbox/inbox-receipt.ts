import type { ParsedLocation, RegisteredRouter } from "@tanstack/react-router";
import type { ApiResult } from "../../server/session.server";
import { readSession } from "../auth/session.functions";
import { inboxLocation } from "./inbox-input";
import type { InboxChange, InboxLocation } from "./inbox-input";
import { publicationInboxLocation } from "./inbox-location";
import { getInbox, getInboxWorkloads, writeInbox } from "./inbox.functions";
import type { InboxResult, InboxWorkloadResult } from "./inbox.server";

export type InboxWriteReceipt =
  | { action: "register"; subscriptionId: string }
  | { action: "publish"; messageId: string };

export const privateInboxFetch: typeof fetch = (input, options) =>
  fetch(input, { ...options, referrerPolicy: "origin" });

type InboxAccount =
  | {
      state: "signed-in";
      subject: string;
      generation: string;
      inboxBinding?: string;
      admitted: boolean;
    }
  | { state: "signed-out" | "unavailable" };

type ScopeCheck = "current" | "session-changed" | "unavailable" | "denied";

export type InboxReceiptActions = {
  commit: (change: InboxChange) => Promise<ApiResult<InboxWriteReceipt> | undefined>;
  readWorkloads?: (
    pageToken: string | undefined,
    signal: AbortSignal,
  ) => Promise<InboxWorkloadResult>;
  recheckSession?: (signal: AbortSignal) => Promise<ScopeCheck>;
  refresh: () => void;
  verifyPublication: (messageId: string) => Promise<ApiResult<InboxLocation | null> | undefined>;
};

export function inboxReceiptActions(
  router: RegisteredRouter,
  account: InboxAccount,
  namespace: string | undefined,
): InboxReceiptActions {
  const routeId = "/inbox";

  function matchesNamespace({ pathname, search }: ParsedLocation) {
    if (inboxLocation.parse(search).namespace !== namespace) return false;
    const [, params, route] = router.getMatchedRoutes(pathname);
    return route?.id === routeId && !params["**"];
  }

  function matchesAccount() {
    const current = router.state.matches.find((match) => match.routeId === routeId)?.loaderData
      ?.session;
    return (
      current?.state === account.state &&
      (account.state !== "signed-in" ||
        (current.state === "signed-in" &&
          current.generation === account.generation &&
          current.inboxBinding === account.inboxBinding &&
          current.user.subject === account.subject &&
          (!account.admitted ||
            (namespace !== undefined && current.user.namespaces.includes(namespace)))))
    );
  }

  function matchesScope() {
    return matchesNamespace(router.latestLocation) && matchesAccount();
  }

  function invalidate() {
    void router.invalidate({ filter: (match) => match.routeId === routeId });
  }

  function refresh() {
    if (router.state.status === "idle" && matchesScope()) invalidate();
  }

  async function runInScope<T>(request: () => Promise<T>): Promise<T | undefined> {
    if (!matchesScope()) return;
    let left = false;
    let resume: (() => void) | undefined;
    const stopBefore = router.subscribe("onBeforeNavigate", ({ toLocation }) => {
      if (!matchesNamespace(toLocation)) {
        left = true;
        resume?.();
      }
    });
    const stopResolved = router.subscribe("onResolved", () => {
      if (!matchesAccount()) left = true;
      resume?.();
    });
    try {
      const result = await request();
      // A pending navigation may still be resolving the account.
      while (!left && router.state.status === "pending") {
        await new Promise<void>((resolve) => {
          resume = resolve;
        });
      }
      if (!left && matchesScope()) return result;
    } finally {
      stopBefore();
      stopResolved();
    }
  }

  async function confirmSelectedSession(signal?: AbortSignal): Promise<ScopeCheck> {
    if (account.state !== "signed-in" || !matchesScope()) return "session-changed";
    const live = await readSession({ signal, fetch: privateInboxFetch }).catch(
      () => ({ state: "unavailable" }) as const,
    );
    if (signal?.aborted) return "session-changed";
    if (live.state === "unavailable") return "unavailable";
    if (
      live.state !== "signed-in" ||
      live.generation !== account.generation ||
      live.user.subject !== account.subject ||
      live.inboxBinding !== account.inboxBinding
    ) {
      invalidate();
      return "session-changed";
    }
    if (!namespace || !live.user.namespaces.includes(namespace)) {
      invalidate();
      return "denied";
    }
    return matchesScope() ? "current" : "session-changed";
  }

  async function readWorkloads(
    pageToken: string | undefined,
    signal: AbortSignal,
  ): Promise<InboxWorkloadResult> {
    if (account.state !== "signed-in" || !account.inboxBinding || !namespace)
      return { ok: false, reason: "session-changed" };
    const { subject, generation, inboxBinding } = account;
    const result = await runInScope(() =>
      getInboxWorkloads({
        data: { namespace, subject, generation, binding: inboxBinding, pageToken },
        fetch: privateInboxFetch,
        signal,
      }).catch<InboxWorkloadResult>(() => ({ ok: false, reason: "unavailable" })),
    );
    if (!result || signal.aborted) return { ok: false, reason: "session-changed" };
    const current = await confirmSelectedSession(signal);
    return current === "current" ? result : { ok: false, reason: current };
  }

  async function fenceSelectedResult<Result extends { ok: boolean }>(
    result: Result | undefined,
  ): Promise<Result | { ok: false; reason: "unavailable" | "denied" } | undefined> {
    if (!result || account.state !== "signed-in" || account.inboxBinding === undefined)
      return result;
    const current = await confirmSelectedSession();
    if (current === "session-changed") return;
    return current === "current" ? result : { ok: false, reason: current };
  }

  async function commit(change: InboxChange) {
    if (account.state !== "signed-in" || !account.admitted || change.namespace !== namespace)
      return;
    const result = await fenceSelectedResult(
      await runInScope(() =>
        writeInbox({
          data: {
            change,
            generation: account.generation,
            subject: account.subject,
            binding: account.inboxBinding,
          },
          fetch: privateInboxFetch,
        }).catch<ApiResult<InboxWriteReceipt>>(() => ({ ok: false, reason: "unavailable" })),
      ),
    );
    if (result?.ok) invalidate();
    return result;
  }

  async function verifyPublication(
    messageId: string,
  ): Promise<ApiResult<InboxLocation | null> | undefined> {
    if (account.state !== "signed-in" || !account.admitted || !namespace) return;
    const generation = account.generation;
    const result = await fenceSelectedResult(
      await runInScope(() =>
        getInbox({
          data: { namespace, publicationId: messageId, generation },
          fetch: privateInboxFetch,
        })
          .then(({ result }) => result)
          .catch<InboxResult>(() => ({ ok: false, reason: "unavailable" })),
      ),
    );
    if (!result) return;
    if (!result.ok) {
      return result.reason === "query-expired" || result.reason === "invalid-cursor"
        ? { ok: false, reason: "unavailable" }
        : { ok: false, reason: result.reason };
    }
    if (result.value.view !== "publication" || result.value.messageId !== messageId) {
      return { ok: false, reason: "unavailable" };
    }
    return {
      ok: true,
      value:
        result.value.deliveries.length === 0
          ? null
          : publicationInboxLocation(
              inboxLocation.parse(router.latestLocation.search),
              generation,
              messageId,
            ),
    };
  }

  const selected = account.state === "signed-in" && account.inboxBinding !== undefined;

  return {
    commit,
    readWorkloads: selected ? readWorkloads : undefined,
    recheckSession: selected ? confirmSelectedSession : undefined,
    refresh,
    verifyPublication,
  };
}
