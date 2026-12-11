import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useState } from "react";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { AccessScreen } from "../features/access/AccessScreen";
import { AccessReturn } from "../features/access/AccessReturn";
import { observeAccessSession } from "../features/access/access-session-events";
import { observeTabReturn } from "../features/access/observe-tab-return";
import { readSession } from "../features/auth/session.functions";
import { getAccess } from "../features/access/access.functions";
import { accessSearch } from "../features/access/access-input";
import { privateHeaders } from "../server/private-response";

export const Route = createFileRoute("/admin/access")({
  validateSearch: accessSearch,
  loaderDeps: ({ search }) => search,
  loader: {
    staleReloadMode: "blocking",
    handler: ({ deps, abortController }) =>
      getAccess({ data: deps, signal: abortController.signal }),
  },
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main>
      <Heading level={1}>Access</Heading>
      <output>Loading Access…</output>
    </main>
  ),
  errorComponent: AccessError,
  component: AdminAccess,
});

function AccessError() {
  const router = useRouter();
  return (
    <main>
      <Heading level={1}>Access</Heading>
      <p role="alert">Access could not load this request.</p>
      <Button label="Try again" onClick={() => void router.invalidate()} />
    </main>
  );
}

function AdminAccess() {
  const router = useRouter();
  const location = useRouterState({ select: (state) => state.location });
  const [workbenchOrigin] = useState(location.state.workbenchOrigin);
  const { workbench, dropOrigin } = useAdminWorkbench(workbenchOrigin?.generation);
  const result = Route.useLoaderData();
  const search = Route.useSearch();
  const [checking, setChecking] = useState(false);
  const [originDropped, dropOriginAfterReturn] = useState(false);
  const entry = location.state.__TSR_key;

  useEffect(() => {
    let request = 0;
    const stop = observeAccessSession(async () => {
      const checkingRequest = ++request;
      setChecking(true);
      try {
        await router.invalidate({
          sync: true,
          filter: (match) => match.routeId === "/admin/access",
        });
      } finally {
        if (request === checkingRequest) setChecking(false);
      }
    });
    return () => {
      ++request;
      stop();
    };
  }, [router]);

  const destination = dropOrigin || originDropped ? undefined : workbenchOrigin;
  return (
    <AgentBoardShell
      area="/admin/access"
      accessAuthorized={
        !checking && (result.ok || (result.reason === "not-found" && "generation" in result))
      }
      user={workbench?.user}
      generation={workbench?.generation}
      namespace={
        destination?.generation === workbench?.generation &&
        destination?.namespace &&
        workbench?.user.namespaces.includes(destination.namespace)
          ? destination.namespace
          : null
      }
    >
      <AccessScreen
        result={result}
        search={search}
        location={location.href}
        refreshing={checking}
        returnLink={
          <AccessReturn origin={destination} onOriginLost={() => dropOriginAfterReturn(true)} />
        }
        refresh={() =>
          router.invalidate({ sync: true, filter: (match) => match.routeId === "/admin/access" })
        }
        isCurrent={() => router.latestLocation.state.__TSR_key === entry}
      />
    </AgentBoardShell>
  );
}

function useAdminWorkbench(originGeneration: string | undefined) {
  const router = useRouter();
  const [workbench, setWorkbench] =
    useState<Extract<Awaited<ReturnType<typeof readSession>>, { state: "signed-in" }>>();
  const [dropOrigin, setDropOrigin] = useState(false);
  useEffect(() => {
    let request: AbortController | undefined;
    function update(result: Awaited<ReturnType<typeof readSession>>) {
      if (result.state === "unavailable") {
        // An unresolved Workbench logout still needs its Check session control.
        setWorkbench((previous) =>
          router.accountOperation.get()?.generation === previous?.generation ? previous : undefined,
        );
        return;
      }
      if (result.state !== "signed-in" || result.generation !== originGeneration)
        setDropOrigin(true);
      setWorkbench(result.state === "signed-in" ? result : undefined);
    }
    function refresh() {
      request?.abort();
      const next = new AbortController();
      request = next;
      void readSession({ signal: next.signal }).then(
        (result) => {
          if (!next.signal.aborted) update(result);
        },
        () => {
          if (!next.signal.aborted) update({ state: "unavailable" });
        },
      );
    }
    const stopObserving = router.observeAdminWorkbench((result) => {
      request?.abort();
      update(result);
    });
    refresh();
    const stop = observeTabReturn(refresh);
    return () => {
      stop();
      request?.abort();
      stopObserving();
    };
  }, [originGeneration, router]);
  return { workbench, dropOrigin };
}
