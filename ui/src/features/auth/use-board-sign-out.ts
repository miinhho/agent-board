import { useRouter } from "@tanstack/react-router";
import { useSyncExternalStore } from "react";
import { focusBoardWork } from "../../components/board-work-focus";
import { clearInboxQueries } from "../inbox/inbox-location";
import { readSession, signOut } from "./session.functions";
import { notifyWorkbenchSessionChanged } from "./workbench-session-events";

export type BoardSignOut = {
  confirmSignOut?: () => boolean;
  onSignOutFailure?: () => void;
  onSignOutUnconfirmed?: () => void;
};

export function useBoardSignOut({
  area,
  generation,
  confirmSignOut,
  onSignOutFailure,
  onSignOutUnconfirmed,
}: BoardSignOut & { area: string; generation: string | undefined }) {
  const router = useRouter();
  const operation = useSyncExternalStore(
    router.accountOperation.subscribe,
    router.accountOperation.get,
    () => undefined,
  );
  const phase = operation && operation.generation === generation ? operation.phase : undefined;
  const busy = phase === "revoking" || phase === "checking";
  // Gateway owns its editor's write barrier while the POST is in flight.
  // After a lost reply, no protected work is shown before re-verification.
  const canDismissAccount = !busy || (phase === "revoking" && confirmSignOut !== undefined);
  const locked = !canDismissAccount || phase === "unconfirmed";

  function clearSessionWork() {
    clearInboxQueries();
    router.startIntents.clear();
    router.clearCache();
  }

  async function finishSignOut() {
    notifyWorkbenchSessionChanged();
    clearSessionWork();
    const destination = { to: "/", search: {}, replace: true, ignoreBlocker: true } as const;
    try {
      await router.navigate(destination);
      if (
        router.state.matches.some(
          (match) => match.routeId === "/" && match.loaderData?.session?.state === "signed-out",
        )
      ) {
        router.clearCache();
        focusBoardWork();
        return;
      }
    } catch {
      // Revocation was confirmed; a client routing failure cannot restore the session.
    }
    window.location.replace(router.buildLocation(destination).publicHref);
  }

  async function handleSignOut(recheck: boolean) {
    if (!generation || busy || (!recheck && confirmSignOut && !confirmSignOut())) return;
    const attempt = router.accountOperation.begin(generation, recheck);
    if (!attempt) return;
    function currentSession() {
      const data = router.state.matches.at(-1)?.loaderData;
      if (data && typeof data === "object" && "session" in data) return data.session;
    }
    function currentAttempt() {
      if (!attempt?.owns()) return false;
      const session = currentSession();
      if (session?.state !== "signed-in" || session.generation === generation) return true;
      attempt.clear();
      return false;
    }
    if (!recheck) {
      await signOut({ data: generation }).catch(() => undefined);
      if (!currentAttempt()) return;
      onSignOutUnconfirmed?.();
      attempt.update("checking");
    }

    const session = await readSession().catch(() => ({ state: "unavailable" }) as const);
    if (!currentAttempt()) return;
    if (router.latestLocation.pathname === "/admin/access") {
      if (session.state === "unavailable") {
        attempt.update("unconfirmed");
      } else {
        router.publishAdminWorkbench(session);
        if (session.state === "signed-out" || session.generation !== generation) {
          notifyWorkbenchSessionChanged();
          clearSessionWork();
          attempt.clear();
        } else {
          attempt.update("failed");
        }
      }
      return;
    }
    if (session.state === "signed-out") {
      await finishSignOut();
      attempt.clear();
      return;
    }
    if (session.state === "unavailable") {
      attempt.update("unconfirmed");
      return;
    }
    if (session.generation !== generation) {
      notifyWorkbenchSessionChanged();
      clearSessionWork();
      await router.invalidate({ sync: true });
      attempt.clear();
      return;
    }

    const routeId = router.state.matches.at(-1)?.routeId;
    await router.invalidate({ sync: true, filter: (match) => match.routeId === routeId });
    if (!currentAttempt()) return;
    const current = currentSession();
    if (current?.state === "signed-out") {
      await finishSignOut();
      attempt.clear();
    } else if (current?.state === "signed-in") {
      if (routeId === area) onSignOutFailure?.();
      attempt.update("failed");
    } else {
      attempt.update("unconfirmed");
    }
  }

  return { phase, busy, locked, canDismissAccount, handleSignOut };
}
