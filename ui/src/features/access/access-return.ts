import { focusBoardWork } from "../../components/board-work-focus";
import type { WorkbenchArea } from "../../components/BoardNavigation";
import type { getRouter } from "../../router";
import { stringifyConsoleSearch } from "../inbox/inbox-location";

type Router = ReturnType<typeof getRouter>;
type FocusTarget = "account" | "access";
type WorkbenchOrigin = {
  href: string;
  entry: string;
  browserEntry?: { key: string; id: string };
  namespace?: string;
  generation: string;
  focus: FocusTarget;
};
export type AccessEntryState = { workbenchOrigin?: WorkbenchOrigin };
export type WorkbenchReturnFocus = {
  href: string;
  entry?: string;
  generation: string;
  focus: FocusTarget;
};

declare module "@tanstack/history" {
  interface HistoryState extends AccessEntryState {}
}

export function accessEntryState(
  router: Router,
  area: WorkbenchArea,
  generation: string,
  focus: FocusTarget,
): AccessEntryState {
  const { state, hash } = router.state.location;
  const leaf = router.state.matches.at(-1);
  if (!state.__TSR_key || leaf?.routeId !== area) return {};
  const browserEntry = typeof window === "undefined" ? null : window.navigation?.currentEntry;
  return {
    workbenchOrigin: {
      href: `${area}${stringifyConsoleSearch(leaf.search)}${hash ? `#${hash}` : ""}`,
      entry: state.__TSR_key,
      browserEntry: browserEntry ? { key: browserEntry.key, id: browserEntry.id } : undefined,
      namespace: leaf.search.namespace,
      generation,
      focus,
    },
  };
}

export async function returnToWorkbench(router: Router, origin: WorkbenchOrigin) {
  const navigation = window.navigation;
  const current = navigation?.currentEntry;
  const entry = origin.browserEntry
    ? navigation
        ?.entries()
        .find(({ key, id }) => key === origin.browserEntry?.key && id === origin.browserEntry.id)
    : undefined;
  const steps = current && entry ? entry.index - current.index : 0;
  router.workbenchReturnFocus = {
    href: origin.href,
    entry: steps < 0 ? origin.entry : undefined,
    generation: origin.generation,
    focus: origin.focus,
  };
  if (steps < 0) router.history.go(steps);
  else await router.navigate({ href: origin.href });
}

export function restoreWorkbenchFocus(router: Router, location: Router["state"]["location"]) {
  const target = router.workbenchReturnFocus;
  if (!target || location.pathname === "/admin/access") return false;
  router.workbenchReturnFocus = undefined;
  if (target.entry ? location.state.__TSR_key !== target.entry : location.href !== target.href)
    return false;
  const data = router.state.matches.at(-1)?.loaderData;
  const session = data && "session" in data ? data.session : undefined;
  if (session?.state === "signed-in" && session.generation === target.generation) {
    const keys =
      target.focus === "account" ? ["account"] : ["access", "drawer-toggle", "admin", "collapse"];
    for (const key of keys) {
      const node = Array.from(
        document.querySelectorAll<HTMLElement>(`[data-board-nav="${key}"]`),
      ).find((candidate) => candidate.getClientRects().length && !candidate.closest("[inert]"));
      if (node) {
        node.focus({ preventScroll: true });
        return true;
      }
    }
  }
  focusBoardWork();
  return true;
}
