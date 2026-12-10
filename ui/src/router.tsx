import { createRouter as createTanStackRouter } from "@tanstack/react-router";
import { createAccountOperation } from "./features/auth/account-operation";
import { submitRun } from "./features/execution/execution.functions";
import { createStartIntents } from "./features/execution/start-intents";
import { parseConsoleSearch, stringifyConsoleSearch } from "./features/inbox/inbox-location";
import { routeTree } from "./routeTree.gen";

export function getRouter() {
  const router = createTanStackRouter({
    routeTree,
    parseSearch: parseConsoleSearch,
    stringifySearch: stringifyConsoleSearch,
    scrollRestoration: true,
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
  });
  return Object.assign(router, {
    accountOperation: createAccountOperation(),
    drawerFocusTarget: null as string | null,
    startIntents: createStartIntents((data) => submitRun({ data })),
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
  }
}
