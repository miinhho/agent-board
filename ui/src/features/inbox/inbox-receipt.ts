import type { ParsedLocation, RegisteredRouter } from "@tanstack/react-router";
import type { ApiResult } from "../../server/session.server";
import { inboxLocation } from "./inbox-input";
import type { InboxChange, InboxLocation } from "./inbox-input";
import { publicationInboxLocation } from "./inbox-location";
import { getInbox, writeInbox } from "./inbox.functions";
import type { InboxResult } from "./inbox.server";

export type InboxWriteReceipt =
  | { action: "register"; subscriptionId: string }
  | { action: "publish"; messageId: string };

export const privateInboxFetch: typeof fetch = (input, options) =>
  fetch(input, { ...options, referrerPolicy: "origin" });

type InboxAccount =
  | { state: "signed-in"; subject: string; generation: string; admitted: boolean }
  | { state: "signed-out" | "unavailable" };

export type InboxReceiptActions = {
  commit: (change: InboxChange) => Promise<ApiResult<InboxWriteReceipt> | undefined>;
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

  async function commit(change: InboxChange) {
    if (account.state !== "signed-in" || !account.admitted || change.namespace !== namespace)
      return;
    const result = await runInScope(() =>
      writeInbox({
        data: { change, generation: account.generation },
        fetch: privateInboxFetch,
      }).catch<ApiResult<InboxWriteReceipt>>(() => ({ ok: false, reason: "unavailable" })),
    );
    if (result?.ok) invalidate();
    return result;
  }

  async function verifyPublication(
    messageId: string,
  ): Promise<ApiResult<InboxLocation | null> | undefined> {
    if (account.state !== "signed-in" || !account.admitted || !namespace) return;
    const generation = account.generation;
    const result = await runInScope(() =>
      getInbox({
        data: { namespace, publicationId: messageId, generation },
        fetch: privateInboxFetch,
      })
        .then(({ result }) => result)
        .catch<InboxResult>(() => ({ ok: false, reason: "unavailable" })),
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

  return { commit, refresh, verifyPublication };
}
