import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter } from "@tanstack/react-router";
import type { ParsedLocation } from "@tanstack/react-router";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { useRouteRetry } from "../components/use-route-retry";
import { PublishMessage, RegisterSubscription } from "../features/inbox/InboxActions";
import { InboxInspection } from "../features/inbox/InboxInspection";
import { inboxLocation } from "../features/inbox/inbox-input";
import type { InboxChange } from "../features/inbox/inbox-input";
import {
  compactInboxLocation,
  hasOpaqueInboxQuery,
  inboxReadRequest,
} from "../features/inbox/inbox-location";
import { InboxProblem, inboxStyles as styles } from "../features/inbox/inbox-ui";
import { getInbox, verifyOpaqueInboxRead, writeInbox } from "../features/inbox/inbox.functions";
import type { InboxResult } from "../features/inbox/inbox.server";
import { privateHeaders } from "../server/private-response";
import type { ApiResult } from "../server/session.server";

export const Route = createFileRoute("/inbox")({
  validateSearch: inboxLocation,
  loaderDeps: ({ search }) => search,
  loader: {
    handler: async ({ deps, abortController }) => {
      const signal = abortController.signal;
      const privateFetch: typeof fetch = (input, options) =>
        fetch(input, { ...options, referrerPolicy: "origin" });
      if (typeof document !== "undefined" && hasOpaqueInboxQuery(deps)) {
        const { session, result } = await verifyOpaqueInboxRead({
          data: deps.namespace,
          signal,
          fetch: privateFetch,
        });
        if (!result.ok) return { session, result };
        if (session.state === "signed-in") {
          const data = inboxReadRequest(deps, session.generation);
          if (data.issue === "query-expired") {
            return { session, result: { ok: false, reason: data.issue } satisfies InboxResult };
          }
          return getInbox({ data, signal, fetch: privateFetch });
        }
      }
      return getInbox({ data: inboxReadRequest(deps), signal, fetch: privateFetch });
    },
    staleReloadMode: "blocking",
  },
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main {...stylex.props(styles.page)}>
      <output>Loading Inbox…</output>
    </main>
  ),
  errorComponent: InboxLoadError,
  component: Inbox,
});

function InboxLoadError() {
  const retry = useRouteRetry();
  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <Heading level={1}>Inbox</Heading>
      <p role="alert">Could not load this Inbox page.</p>
      <Button label="Try again" onClick={retry} />
    </main>
  );
}

function Inbox() {
  const { session, result } = Route.useLoaderData();
  const search = Route.useSearch();
  const { namespace } = search;
  const navigate = Route.useNavigate();
  const router = useRouter();
  const failure =
    !result.ok && result.reason !== "invalid-cursor" && result.reason !== "query-expired"
      ? result.reason
      : undefined;
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;

  function isInboxScope({ pathname, search }: ParsedLocation) {
    if (inboxLocation.parse(search).namespace !== namespace) return false;
    const [, params, route] = router.getMatchedRoutes(pathname);
    return route?.id === Route.id && !params["**"];
  }

  function isCurrentAccount() {
    const match = router.state.matches.find((match) => match.routeId === Route.id);
    const current = match?.loaderData?.session;
    return (
      current?.state === session.state &&
      (session.state !== "signed-in" ||
        (current.state === "signed-in" &&
          current.generation === session.generation &&
          current.user.subject === session.user.subject &&
          (!active || current.user.namespaces.includes(active))))
    );
  }

  function invalidateInbox() {
    void router.invalidate({ filter: (match) => match.routeId === Route.id });
  }

  function refresh() {
    if (
      router.state.status === "idle" &&
      isInboxScope(router.latestLocation) &&
      isCurrentAccount()
    ) {
      invalidateInbox();
    }
  }

  async function commit(change: InboxChange): Promise<ApiResult<null> | undefined> {
    if (!isInboxScope(router.latestLocation) || !isCurrentAccount()) return;

    let leftScope = false;
    let resume: (() => void) | undefined;
    const stopBefore = router.subscribe("onBeforeNavigate", ({ toLocation }) => {
      if (!isInboxScope(toLocation)) {
        leftScope = true;
        resume?.();
      }
    });
    const stopResolved = router.subscribe("onResolved", () => {
      if (!isCurrentAccount()) leftScope = true;
      resume?.();
    });
    try {
      const result = await writeInbox({ data: change }).catch<ApiResult<null>>(() => ({
        ok: false,
        reason: "unavailable",
      }));
      // A pending inspection may still be reading pre-commit data or resolving the account.
      while (!leftScope && router.state.status === "pending") {
        await new Promise<void>((resolve) => {
          resume = resolve;
        });
      }
      if (leftScope || !isInboxScope(router.latestLocation) || !isCurrentAccount()) return;
      if (result.ok) invalidateInbox();
      return result;
    } finally {
      stopBefore();
      stopResolved();
    }
  }

  if (session.state !== "signed-in") {
    return (
      <main {...stylex.props(styles.page, styles.stack)}>
        <Heading level={1}>Inbox</Heading>
        {session.state === "signed-out" && (
          <Link to="/" search={namespace ? { namespace } : {}} preload={false}>
            Sign in to Agent Board
          </Link>
        )}
        {failure && <InboxProblem reason={failure} retry={refresh} />}
      </main>
    );
  }
  return (
    <AgentBoardShell
      area="/inbox"
      user={session.user}
      generation={session.generation}
      namespace={active}
      onNamespaceChange={(next) => void navigate({ search: next ? { namespace: next } : {} })}
    >
      <Heading level={1}>Inbox</Heading>
      {active ? (
        <>
          <InboxInspection
            key={session.generation}
            generation={session.generation}
            search={search}
            result={result}
            onSearch={(next) =>
              void navigate({ search: compactInboxLocation(next, session.generation) })
            }
            refresh={refresh}
            assignment={<RegisterSubscription key={active} namespace={active} commit={commit} />}
          />
          <PublishMessage
            key={JSON.stringify([session.generation, active])}
            namespace={active}
            subject={session.user.subject}
            commit={commit}
          />
        </>
      ) : (
        failure && <InboxProblem reason={failure} retry={refresh} />
      )}
    </AgentBoardShell>
  );
}
