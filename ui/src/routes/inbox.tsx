import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { PublishMessage, RegisterSubscription } from "../features/inbox/InboxActions";
import { InboxInspection } from "../features/inbox/InboxInspection";
import { inboxSearch } from "../features/inbox/inbox-input";
import { InboxProblem, inboxStyles as styles } from "../features/inbox/inbox-ui";
import { getInbox } from "../features/inbox/inbox.functions";
import { privateHeaders } from "../server/private-response";

export const Route = createFileRoute("/inbox")({
  validateSearch: inboxSearch,
  loaderDeps: ({ search }) => search,
  loader: ({ deps, abortController }) => getInbox({ data: deps, signal: abortController.signal }),
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main {...stylex.props(styles.page)}>
      <output>Loading Inbox…</output>
    </main>
  ),
  errorComponent: ({ reset }) => (
    <main {...stylex.props(styles.page, styles.stack)}>
      <Heading level={1}>Inbox</Heading>
      <InboxProblem reason="unavailable" retry={reset} />
    </main>
  ),
  component: Inbox,
});

function Inbox() {
  const { session, result } = Route.useLoaderData();
  const search = Route.useSearch();
  const { namespace } = search;
  const navigate = Route.useNavigate();
  const router = useRouter();
  const origin = useRouterState({ select: (state) => state.location.href });
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;

  function refresh() {
    if (router.latestLocation.href === origin) void router.invalidate();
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
                refresh={refresh}
              />
            )}
            <PublishMessage
              key={JSON.stringify([session.user.subject, active])}
              namespace={active}
              subject={session.user.subject}
              refresh={refresh}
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
