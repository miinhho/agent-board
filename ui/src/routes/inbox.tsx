import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter } from "@tanstack/react-router";
import type { ParsedLocation } from "@tanstack/react-router";
import { useRouteRetry } from "../components/use-route-retry";
import { PublishMessage, RegisterSubscription } from "../features/inbox/InboxActions";
import { InboxInspection } from "../features/inbox/InboxInspection";
import { inboxSearch } from "../features/inbox/inbox-input";
import type { InboxChange } from "../features/inbox/inbox-input";
import { InboxProblem, inboxStyles as styles } from "../features/inbox/inbox-ui";
import { getInbox, writeInbox } from "../features/inbox/inbox.functions";
import { privateHeaders } from "../server/private-response";
import type { ApiResult } from "../server/session.server";

export const Route = createFileRoute("/inbox")({
  validateSearch: inboxSearch,
  loaderDeps: ({ search }) => search,
  loader: {
    handler: ({ deps, abortController }) =>
      getInbox({ data: deps, signal: abortController.signal }),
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
      <InboxProblem reason="unavailable" retry={retry} />
    </main>
  );
}

function Inbox() {
  const { session, result } = Route.useLoaderData();
  const search = Route.useSearch();
  const { namespace } = search;
  const navigate = Route.useNavigate();
  const router = useRouter();
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;

  function isInboxScope({ pathname, search }: ParsedLocation) {
    if (inboxSearch.parse(search).namespace !== namespace) return false;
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

  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={1}>Inbox</Heading>
        <Link
          to="/"
          search={namespace ? { namespace } : {}}
          preload={false}
          {...stylex.props(styles.link)}
        >
          {session.state === "signed-out" ? "Sign in to Agent Board" : "Back to Execution"}
        </Link>
      </header>
      {session.state === "signed-in" && (
        <section aria-label="Inbox namespace">
          {session.user.namespaces.length > 0 ? (
            <Selector
              label="Namespace"
              hasClear
              value={active}
              options={session.user.namespaces}
              placeholder="Choose a namespace"
              onChange={(next) => void navigate({ search: next ? { namespace: next } : {} })}
              width="min(100%, 20rem)"
            />
          ) : (
            <p>No namespaces are available to this account.</p>
          )}
        </section>
      )}
      {session.state === "signed-in" && active ? (
        <>
          <section aria-label="Inbox actions" {...stylex.props(styles.group)}>
            {result.ok && result.value.view === "subscriptions" && (
              <RegisterSubscription
                key={JSON.stringify([session.user.subject, active])}
                namespace={active}
                commit={commit}
              />
            )}
            <PublishMessage
              key={JSON.stringify([session.user.subject, active])}
              namespace={active}
              subject={session.user.subject}
              commit={commit}
            />
          </section>
          <InboxInspection search={search} result={result} refresh={refresh} />
        </>
      ) : (
        !result.ok && <InboxProblem reason={result.reason} retry={refresh} />
      )}
    </main>
  );
}
