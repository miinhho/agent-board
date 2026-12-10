import { createRouter as createTanStackRouter } from "@tanstack/react-router";
import { parseConsoleSearch, stringifyConsoleSearch } from "./features/inbox/inbox-location";
import { routeTree } from "./routeTree.gen";

export function getRouter() {
  return createTanStackRouter({
    routeTree,
    parseSearch: parseConsoleSearch,
    stringifySearch: stringifyConsoleSearch,
    scrollRestoration: true,
    defaultPreload: "intent",
    defaultPreloadStaleTime: 0,
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
  }
}
