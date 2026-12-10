import {
  RouterProvider,
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
} from "@tanstack/react-router";
import { createContext, useContext, useState } from "react";
import type { ReactNode } from "react";

export const narrowViewport = { viewport: { value: "mobile1", isRotated: false } };

const StoryContent = createContext<ReactNode>(null);

function FixtureView() {
  return useContext(StoryContent);
}

// Supply Link context without importing the application's routes or loaders.

export function StoryRoute({
  path,
  children,
}: {
  path: "/" | "/inbox" | "/sandbox";
  children: ReactNode;
}) {
  const [router] = useState(() => {
    const root = createRootRoute();
    const route = createRoute({ getParentRoute: () => root, path, component: FixtureView });
    return createRouter({
      routeTree: root.addChildren([route]),
      history: createMemoryHistory({ initialEntries: [path] }),
    });
  });

  return (
    <StoryContent.Provider value={children}>
      <RouterProvider router={router} />
    </StoryContent.Provider>
  );
}
