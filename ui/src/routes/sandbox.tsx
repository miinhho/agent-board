import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useRef, useState } from "react";
import { useRouteRetry } from "../components/use-route-retry";
import { SandboxCreate } from "../features/sandbox/SandboxCreate";
import { SandboxDetails } from "../features/sandbox/SandboxDetails";
import { SandboxInventory } from "../features/sandbox/SandboxInventory";
import { sandboxSearch } from "../features/sandbox/sandbox-input";
import { SandboxLink, sandboxStyles as styles } from "../features/sandbox/sandbox-ui";
import { getSandbox } from "../features/sandbox/sandbox.functions";
import { privateHeaders } from "../server/private-response";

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
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;
  const subject = session.state === "signed-in" ? session.user.subject : "";
  const scopeKey = JSON.stringify([active, subject]);
  const [created, setCreated] = useState<{ scopeKey: string; id: string }>();
  const pane = useRef<HTMLElement>(null);
  const selection =
    data.mode === "create"
      ? "sandbox-create-link"
      : data.mode === "detail"
        ? `sandbox-row-${workspace}`
        : "";
  const previous = useRef(selection);

  useEffect(() => {
    const prior = previous.current;
    previous.current = selection;
    if (selection === prior) return;
    const target = (!selection && prior ? document.getElementById(prior) : null) ?? pane.current;
    target?.focus({ preventScroll: true });
  }, [selection]);

  function refresh() {
    if (router.latestLocation.href === origin) void router.invalidate();
  }

  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <header {...stylex.props(styles.row, styles.toolbar)}>
        <Heading level={1}>Sandbox</Heading>
        <Link
          to="/"
          search={namespace ? { namespace } : {}}
          preload={false}
          {...stylex.props(styles.link)}
        >
          {session.state === "signed-out" ? "Sign in to Agent Board" : "Back to Execution"}
        </Link>
      </header>
      {session.state === "unavailable" && (
        <section aria-label="Session unavailable" {...stylex.props(styles.row)}>
          <p role="alert">Agent Board could not verify your session.</p>
          <Button label="Try again" onClick={refresh} />
        </section>
      )}
      {session.state === "signed-in" && (
        <section aria-label="Sandbox namespace" {...stylex.props(styles.group)}>
          {session.user.namespaces.length > 0 ? (
            <Selector
              label="Namespace"
              value={active}
              options={session.user.namespaces}
              hasClear
              placeholder="Choose a namespace"
              width="min(100%, 20rem)"
              onChange={(next) => void navigate({ search: next ? { namespace: next } : {} })}
            />
          ) : (
            <p>No namespaces are available to this account.</p>
          )}
          {namespace && !active && <p role="alert">You do not have access to this namespace.</p>}
        </section>
      )}
      {active && (
        <section
          ref={pane}
          tabIndex={-1}
          aria-label="Sandbox work area"
          {...stylex.props(styles.stack, selection ? styles.detail : undefined)}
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
              open={(id) => void navigate({ search: { ...inventory, workspace: id } })}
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
                refresh={refresh}
              />
            </>
          )}
        </section>
      )}
    </main>
  );
}
