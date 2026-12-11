import { HeadContent, Link, Scripts, createRootRoute, useRouter } from "@tanstack/react-router";
import { TanStackRouterDevtoolsPanel } from "@tanstack/react-router-devtools";
import { TanStackDevtools } from "@tanstack/react-devtools";
import { useEffect, useState } from "react";

import { appearanceCookie, type AppearanceMode } from "../appearance";
import { defaultThemeSlug } from "../astryx-themes";
import { AgentBoardTheme } from "../components/AgentBoardTheme";
import { focusBoardWork } from "../components/board-work-focus";
import { AccessNavigationProvider } from "../features/access/AccessNavigation";
import { restoreWorkbenchFocus } from "../features/access/access-return";
import { readAccessConfiguration } from "../features/auth/session.functions";
import { readAppearance } from "../server/appearance.functions";
import { privateHeaders } from "../server/private-response";

export const Route = createRootRoute({
  loader: async () => {
    const [appearance, accessConfigured] = await Promise.all([
      readAppearance(),
      readAccessConfiguration(),
    ]);
    return { appearance, accessConfigured };
  },
  head: () => ({
    meta: [
      {
        charSet: "utf-8",
      },
      {
        name: "viewport",
        content: "width=device-width, initial-scale=1",
      },
      {
        title: "Agent Board",
      },
    ],
  }),
  headers: () => privateHeaders,
  notFoundComponent: NotFound,
  shellComponent: RootDocument,
});

function RootDocument({ children }: { children: React.ReactNode }) {
  const router = useRouter();
  const { appearance, accessConfigured } = Route.useLoaderData();
  const [mode, setMode] = useState(appearance);

  function changeAppearance(next: AppearanceMode) {
    const secure = window.location.protocol === "https:" ? "; Secure" : "";
    document.cookie = `${appearanceCookie}=${next}; Path=/; SameSite=Lax; Max-Age=31536000${secure}`;
    setMode(next);
  }

  useEffect(() => {
    const stopBefore = router.subscribe("onBeforeNavigate", ({ toLocation }) => {
      if (router.drawerFocusTarget !== toLocation.href) router.drawerFocusTarget = null;
    });
    const stopRendered = router.subscribe(
      "onRendered",
      ({ fromLocation, toLocation, pathChanged }) => {
        if (restoreWorkbenchFocus(router, toLocation)) {
          router.drawerFocusTarget = null;
        } else if (router.drawerFocusTarget === toLocation.href) {
          router.drawerFocusTarget = null;
          focusBoardWork();
        } else if (fromLocation && pathChanged && document.activeElement === document.body) {
          document
            .querySelector<HTMLElement>('[role="main"][tabindex]')
            ?.focus({ preventScroll: true });
        }
      },
    );
    return () => {
      stopBefore();
      stopRendered();
    };
  }, [router]);

  return (
    <html
      lang="en"
      data-astryx-theme={defaultThemeSlug}
      data-theme={mode === "system" ? undefined : mode}
    >
      <head>
        <HeadContent />
      </head>
      <body>
        <AgentBoardTheme mode={mode} onModeChange={changeAppearance}>
          <AccessNavigationProvider configured={accessConfigured}>
            {children}
          </AccessNavigationProvider>
        </AgentBoardTheme>
        <TanStackDevtools
          config={{
            position: "bottom-right",
          }}
          plugins={[
            {
              name: "Tanstack Router",
              render: <TanStackRouterDevtoolsPanel />,
            },
          ]}
        />
        <Scripts />
      </body>
    </html>
  );
}

function NotFound() {
  return (
    <main>
      <h1>Page not found</h1>
      <Link to="/">Agent Board</Link>
    </main>
  );
}
