import { createRouter as createTanStackRouter } from "@tanstack/react-router";
import type { WorkbenchReturnFocus } from "./features/access/access-return";
import { createAccountOperation } from "./features/auth/account-operation";
import type { readSession } from "./features/auth/session.functions";
import { submitRun } from "./features/execution/execution.functions";
import { createStartIntents } from "./features/execution/start-intents";
import { parseConsoleSearch, stringifyConsoleSearch } from "./features/inbox/inbox-location";
import { routeTree } from "./routeTree.gen";

type WorkbenchListener = (session: Awaited<ReturnType<typeof readSession>>) => void;

export function getRouter() {
  let adminWorkbenchListener: WorkbenchListener | undefined;
  const router = createTanStackRouter({
    routeTree,
    parseSearch: parseConsoleSearch,
    stringifySearch: stringifyConsoleSearch,
    scrollRestoration: true,
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
  });
  return Object.assign(router, {
    observeAdminWorkbench(listener: WorkbenchListener) {
      adminWorkbenchListener = listener;
      return () => {
        if (adminWorkbenchListener === listener) adminWorkbenchListener = undefined;
      };
    },
    publishAdminWorkbench(session: Parameters<WorkbenchListener>[0]) {
      adminWorkbenchListener?.(session);
    },
    accountOperation: createAccountOperation(),
    drawerFocusTarget: null as string | null,
    workbenchReturnFocus: undefined as WorkbenchReturnFocus | undefined,
    startIntents: createStartIntents((data) => submitRun({ data })),
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
  }
}
