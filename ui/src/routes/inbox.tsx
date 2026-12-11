import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter } from "@tanstack/react-router";
import { useEffect, useEffectEvent, useRef, useState } from "react";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { useRouteRetry } from "../components/use-route-retry";
import { observeWorkbenchSession } from "../features/auth/workbench-session-events";
import { PublishMessage, RegisterSubscription } from "../features/inbox/InboxActions";
import { InboxInspection } from "../features/inbox/InboxInspection";
import { InboxPublication } from "../features/inbox/InboxPublication";
import { inboxLocation } from "../features/inbox/inbox-input";
import type { InboxLocation } from "../features/inbox/inbox-input";
import {
  compactInboxLocation,
  hasOpaqueInboxQuery,
  inboxReadRequest,
  publicationOrigin,
} from "../features/inbox/inbox-location";
import { useInboxReceiptFocus } from "../features/inbox/inbox-receipt-focus";
import { inboxReceiptActions, privateInboxFetch } from "../features/inbox/inbox-receipt";
import type { InboxReceiptActions } from "../features/inbox/inbox-receipt";
import { InboxProblem, inboxStyles as styles } from "../features/inbox/inbox-ui";
import { getInbox, verifyOpaqueInboxRead } from "../features/inbox/inbox.functions";
import type { InboxResult } from "../features/inbox/inbox.server";
import { privateHeaders } from "../server/private-response";

export const Route = createFileRoute("/inbox")({
  validateSearch: inboxLocation,
  loaderDeps: ({ search }) => search,
  loader: {
    handler: async ({ deps, abortController }) => {
      const signal = abortController.signal;
      if (typeof document !== "undefined" && hasOpaqueInboxQuery(deps)) {
        const { session, result } = await verifyOpaqueInboxRead({
          data: deps.namespace,
          signal,
          fetch: privateInboxFetch,
        });
        if (!result.ok) return { session, result };
        if (session.state === "signed-in") {
          const data = inboxReadRequest(deps, session.generation);
          if (data.issue === "query-expired") {
            return { session, result: { ok: false, reason: data.issue } satisfies InboxResult };
          }
          return getInbox({ data, signal, fetch: privateInboxFetch });
        }
      }
      return getInbox({ data: inboxReadRequest(deps), signal, fetch: privateInboxFetch });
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

  const actions = inboxReceiptActions(
    router,
    session.state === "signed-in"
      ? {
          state: session.state,
          subject: session.user.subject,
          generation: session.generation,
          inboxBinding: session.inboxBinding,
          admitted: Boolean(active),
        }
      : session,
    namespace,
  );

  if (session.state !== "signed-in") {
    return (
      <main {...stylex.props(styles.page, styles.stack)}>
        <Heading level={1}>Inbox</Heading>
        {session.state === "signed-out" && (
          <Link to="/" search={namespace ? { namespace } : {}} preload={false}>
            Sign in to Agent Board
          </Link>
        )}
        {failure && <InboxProblem reason={failure} retry={actions.refresh} />}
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
        <InboxWorkspace
          key={JSON.stringify([session.generation, session.inboxBinding, active])}
          namespace={active}
          subject={session.user.subject}
          generation={session.generation}
          search={search}
          result={result}
          actions={actions}
          onSearch={(next) =>
            void navigate({ search: compactInboxLocation(next, session.generation) })
          }
        />
      ) : (
        failure && <InboxProblem reason={failure} retry={actions.refresh} />
      )}
    </AgentBoardShell>
  );
}

function InboxWorkspace({
  namespace,
  subject,
  generation,
  search,
  result,
  actions,
  onSearch,
}: {
  namespace: string;
  subject: string;
  generation: string;
  search: InboxLocation;
  result: InboxResult;
  actions: InboxReceiptActions;
  onSearch: (next: InboxLocation) => void;
}) {
  const { commit, readWorkloads, recheckSession, refresh, verifyPublication } = actions;
  const selected = recheckSession !== undefined;
  const [{ status: scopeStatus, revision: workloadRevision }, setScope] = useState<{
    status: "current" | "checking" | "unavailable";
    revision: number;
  }>({ status: "current", revision: 0 });
  const check = useRef<AbortController>(undefined);
  const quarantined = scopeStatus !== "current";

  async function recheck() {
    if (!recheckSession) return;
    check.current?.abort();
    const request = new AbortController();
    check.current = request;
    setScope((scope) => ({ ...scope, status: "checking" }));
    const current = await recheckSession(request.signal);
    if (check.current !== request || request.signal.aborted) return;
    setScope((scope) =>
      current === "current"
        ? { status: "current", revision: scope.revision + 1 }
        : { ...scope, status: current === "unavailable" ? "unavailable" : "checking" },
    );
  }

  const recheckWhenObserved = useEffectEvent(() => void recheck());
  useEffect(() => {
    if (!selected) return;
    const stop = observeWorkbenchSession(() => recheckWhenObserved());
    return () => {
      stop();
      check.current?.abort();
    };
  }, [selected]);
  useInboxReceiptFocus(search, generation);
  return (
    <>
      {scopeStatus === "checking" && <output>Checking the Workbench session…</output>}
      {scopeStatus === "unavailable" && (
        <InboxProblem reason="unavailable" retry={() => void recheck()} />
      )}
      {search.publicationQuery !== undefined && !search.deliveryId ? (
        <InboxPublication
          key={generation}
          location={search}
          origin={publicationOrigin(search, generation) ?? { namespace }}
          result={result}
          refresh={refresh}
        />
      ) : (
        <InboxInspection
          key={generation}
          generation={generation}
          search={search}
          result={result}
          onSearch={onSearch}
          refresh={refresh}
          assignment={
            <RegisterSubscription
              key={readWorkloads ? JSON.stringify(search) : namespace}
              namespace={namespace}
              commit={commit}
              quarantined={quarantined}
              readWorkloads={readWorkloads}
              workloadRevision={workloadRevision}
              openSubscription={(id) =>
                compactInboxLocation({ namespace, filterSubscriptionId: id }, generation)
              }
            />
          }
        />
      )}
      <PublishMessage
        namespace={namespace}
        subject={subject}
        inspectionDenied={!result.ok && result.reason === "denied"}
        commit={commit}
        quarantined={quarantined}
        verify={verifyPublication}
      />
    </>
  );
}
