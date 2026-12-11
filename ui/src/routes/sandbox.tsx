import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useRef, useState } from "react";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { useRouteRetry } from "../components/use-route-retry";
import { SandboxCreate } from "../features/sandbox/SandboxCreate";
import { SandboxDetails } from "../features/sandbox/SandboxDetails";
import { SandboxInventory } from "../features/sandbox/SandboxInventory";
import { sandboxSearch } from "../features/sandbox/sandbox-input";
import { SandboxLink, sandboxStyles as styles } from "../features/sandbox/sandbox-ui";
import { getSandbox } from "../features/sandbox/sandbox.functions";
import { privateHeaders } from "../server/private-response";

declare module "@tanstack/history" {
  interface HistoryState {
    sandboxExactLookup?: boolean;
  }
}

export const Route = createFileRoute("/sandbox")({
  validateSearch: sandboxSearch,
  loaderDeps: ({ search }) => search,
  loader: ({ deps, abortController }) => getSandbox({ data: deps, signal: abortController.signal }),
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: () => (
    <main {...stylex.props(styles.page)}>
      <output>Loading Sandbox…</output>
    </main>
  ),
  errorComponent: SandboxLoadError,
  component: Sandbox,
});

function SandboxLoadError() {
  const retry = useRouteRetry();
  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <Heading level={1}>Sandbox</Heading>
      <p role="alert">Sandbox is unavailable.</p>
      <Button label="Try again" onClick={retry} />
    </main>
  );
}

function Sandbox() {
  const data = Route.useLoaderData();
  const { session } = data;
  const { namespace, after, workspace } = Route.useSearch();
  const inventory = { namespace, after };
  const navigate = Route.useNavigate();
  const router = useRouter();
  const origin = useRouterState({ select: (state) => state.location.href });
  const fromExactLookup = useRouterState({
    select: (state) => state.location.state.sandboxExactLookup,
  });
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;
  const subject = session.state === "signed-in" ? session.user.subject : "";
  const scopeKey = JSON.stringify([active, subject]);
  const [created, setCreated] = useState<{ scopeKey: string; id: string }>();
  const [lastLookup, setLastLookup] = useState<{ scopeKey: string; id: string }>();
  const pane = useRef<HTMLElement>(null);
  const selection =
    data.mode === "create"
      ? "sandbox-create-link"
      : data.mode === "detail"
        ? `sandbox-row-${workspace}`
        : "";
  const exactLookup = data.mode === "detail" && fromExactLookup;
  const previous = useRef({ selection, exactLookup, after });

  useEffect(() => {
    const prior = previous.current;
    if (selection === prior.selection && after === prior.after) return;
    previous.current = { selection, exactLookup, after };
    const target = selection
      ? null
      : (document.getElementById(prior.exactLookup ? "sandbox-exact-lookup" : prior.selection) ??
        document.getElementById("sandbox-inventory"));
    (target ?? pane.current)?.focus();
  }, [after, exactLookup, selection]);

  function refresh() {
    if (router.latestLocation.href === origin) void router.invalidate();
  }

  async function refreshDetails() {
    if (router.latestLocation.href !== origin) return false;
    // Do not reopen the delete gate on a background load acknowledgment.
    await router.invalidate({ filter: (match) => match.routeId === Route.id, sync: true });
    return router.latestLocation.href === origin;
  }

  if (session.state !== "signed-in") {
    return (
      <main {...stylex.props(styles.page, styles.stack)}>
        <Heading level={1}>Sandbox</Heading>
        {session.state === "signed-out" ? (
          <Link to="/" search={namespace ? { namespace } : {}} preload={false}>
            Sign in to Agent Board
          </Link>
        ) : (
          <section aria-label="Session unavailable" {...stylex.props(styles.row)}>
            <p role="alert">Agent Board could not verify your session.</p>
            <Button label="Try again" onClick={refresh} />
          </section>
        )}
      </main>
    );
  }
  return (
    <AgentBoardShell
      area="/sandbox"
      user={session.user}
      generation={session.generation}
      namespace={active}
      onNamespaceChange={(next) => void navigate({ search: next ? { namespace: next } : {} })}
    >
      <Heading level={1}>Sandbox</Heading>
      {namespace && !active && <p role="alert">You do not have access to this namespace.</p>}
      {!namespace && session.user.namespaces.length > 0 && (
        <p>Choose a namespace to view its sandboxes.</p>
      )}
      {active && (
        <section
          ref={pane}
          tabIndex={-1}
          aria-label={data.mode === "detail" ? undefined : "Sandbox work area"}
          aria-labelledby={data.mode === "detail" ? "sandbox-detail" : undefined}
          {...stylex.props(styles.stack)}
        >
          {selection && (
            <nav aria-label="Sandbox navigation">
              <SandboxLink search={inventory}>Back to sandbox inventory</SandboxLink>
            </nav>
          )}
          {data.mode === "list" && (
            <SandboxInventory
              key={scopeKey}
              result={data.result}
              search={inventory}
              initialLookup={lastLookup?.scopeKey === scopeKey ? lastLookup.id : undefined}
              open={(id) => {
                setLastLookup({ scopeKey, id });
                void navigate({
                  search: { ...inventory, workspace: id },
                  state: { sandboxExactLookup: true },
                });
              }}
              refresh={refresh}
            />
          )}
          {data.mode === "create" && (
            <SandboxCreate
              key={scopeKey}
              namespace={active}
              subject={subject}
              onCreated={(id) => {
                if (router.latestLocation.href !== origin) return;
                setCreated({ scopeKey, id });
                void navigate({ search: { ...inventory, workspace: id } });
              }}
            />
          )}
          {data.mode === "detail" && workspace && (
            <>
              {created?.scopeKey === scopeKey && created.id === workspace && (
                <output>Create confirmed for this sandbox.</output>
              )}
              <SandboxDetails
                key={JSON.stringify([scopeKey, workspace])}
                detail={data.value}
                namespace={active}
                subject={subject}
                workspace={workspace}
                refresh={refreshDetails}
              />
            </>
          )}
        </section>
      )}
    </AgentBoardShell>
  );
}
