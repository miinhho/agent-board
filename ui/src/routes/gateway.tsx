import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react";
import { AgentBoardShell } from "../components/AgentBoardShell";
import { focusBoardWork } from "../components/board-work-focus";
import { useRevealFocusOnResize } from "../components/use-reveal-focus-on-resize";
import { useRouteRetry } from "../components/use-route-retry";
import { gatewayWorkspaces } from "../features/gateway/gateway-workspaces";
import { GatewayA2ARoutes } from "../features/gateway/GatewayA2ARoutes";
import {
  GatewayConfiguredGrants,
  useConfiguredGrantFocus,
} from "../features/gateway/GatewayConfiguredGrants";
import {
  GrantConfiguration,
  RevisionConfiguration,
  UpstreamConfiguration,
} from "../features/gateway/GatewayConfiguration";
import { PublicationList, usePublicationEditor } from "../features/gateway/GatewayPublications";
import { RegisteredCommands } from "../features/gateway/RegisteredCommands";
import { GatewayTools } from "../features/gateway/GatewayTools";
import {
  GatewayUpstreamUses,
  useUpstreamTraceFocus,
} from "../features/gateway/GatewayUpstreamUses";
import { getGateway } from "../features/gateway/gateway.functions";
import { gatewaySearch } from "../features/gateway/gateway-input";
import type { GatewaySearch } from "../features/gateway/gateway-input";
import type { GatewayView } from "../features/gateway/gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "../features/gateway/gateway-ui";
import type { ApiResult } from "../server/session.server";
import { privateHeaders } from "../server/private-response";

export const Route = createFileRoute("/gateway")({
  validateSearch: gatewaySearch,
  loaderDeps: ({ search }) => ({
    namespace: search.namespace,
    area: search.area,
    publication:
      search.area === "mcp" || search.area === "publications" ? search.publication : undefined,
    create: search.area === "publications" ? search.create : undefined,
    capability: search.area === "commands" ? search.capability : undefined,
    revision: search.area === "commands" ? search.revision : undefined,
    upstream: search.area === "upstreams" ? search.upstream : undefined,
    usesPageToken:
      search.area === "upstreams" && search.upstream !== undefined
        ? search.usesPageToken
        : undefined,
    grantSource: search.area === "grants" ? search.grantSource : undefined,
    grantPageToken: search.area === "grants" ? search.grantPageToken : undefined,
  }),
  loader: async ({ deps, abortController }) => {
    try {
      return await getGateway({ data: deps, signal: abortController.signal });
    } catch (error) {
      if (abortController.signal.aborted) throw error;
      return {
        session: { state: "unavailable" },
        result: { ok: false, reason: "unavailable" },
      } as const;
    }
  },
  shouldReload: ({ deps }) =>
    deps.grantSource !== undefined || deps.grantPageToken !== undefined ? true : undefined,
  gcTime: 0,
  preload: false,
  headers: () => privateHeaders,
  pendingComponent: GatewayPending,
  errorComponent: GatewayError,
  component: Gateway,
});

function GatewayPending() {
  return (
    <main {...stylex.props(styles.page)}>
      <output>Loading Gateway…</output>
    </main>
  );
}

function GatewayError() {
  const retry = useRouteRetry();
  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <Heading level={1}>Gateway</Heading>
      <Problem reason="unavailable" retry={retry} />
    </main>
  );
}

function Gateway() {
  const { session, result } = Route.useLoaderData();
  const search = Route.useSearch();
  const area = search.area ?? "tools";
  const navigate = Route.useNavigate();
  const router = useRouter();
  const origin = useRouterState({ select: (state) => state.location.href });
  const originEntry = useRouterState({ select: (state) => state.location.state.__TSR_key });
  const work = useRef<HTMLElement>(null);
  useRevealFocusOnResize(work, '[id^="configured-grants-"]');
  const settled = useRouterState({
    select: (state) =>
      state.status === "idle" &&
      !state.matches.some((match) => match.routeId === "/gateway" && match.isFetching),
  });
  const namespace = search.namespace;
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;
  const operatorWorkspace = gatewayWorkspaces[area].operator;
  const view = result.ok ? result.value : undefined;
  const showOperator = settled && active !== null && view?.access.ok === true;

  useEffect(() => {
    let popTarget: string | undefined;
    const stopHistory = router.history.subscribe(({ action, location }) => {
      popTarget =
        action.type === "BACK" || action.type === "FORWARD" || action.type === "GO"
          ? location.state.__TSR_key
          : undefined;
    });
    const stopRendered = router.subscribe("onRendered", ({ fromLocation, toLocation }) => {
      if (!popTarget || popTarget !== toLocation.state.__TSR_key) return;
      popTarget = undefined;
      if (
        fromLocation?.pathname !== "/gateway" ||
        toLocation.pathname !== "/gateway" ||
        document.activeElement !== document.body
      ) {
        return;
      }
      const { search: from } = fromLocation;
      const { search: to } = toLocation;
      const areaSearch = gatewaySearch.shape.area;
      const previous = areaSearch.parse("area" in from ? from.area : undefined) ?? "tools";
      const restored = areaSearch.parse("area" in to ? to.area : undefined) ?? "tools";
      if (previous !== restored) focusBoardWork();
    });
    return () => {
      stopHistory();
      stopRendered();
    };
  }, [router]);

  function refresh() {
    if (router.latestLocation.href === origin) void router.invalidate();
  }
  function refreshGrant() {
    const latest = router.latestLocation;
    if (latest.href === origin && latest.state.__TSR_key === originEntry) {
      rememberGrantRetryFocus();
      void router.invalidate({ filter: (match) => match.routeId === "/gateway" });
    }
  }
  const subject = session.state === "signed-in" ? session.user.subject : undefined;
  const signOut = useGatewaySignOut(result, subject);
  const canShowTrace = settled && !signOut.pending;
  useUpstreamTraceFocus(
    search,
    active !== null && view?.area === "upstream-uses" && canShowTrace,
    settled,
  );
  const rememberGrantRetryFocus = useConfiguredGrantFocus(
    search,
    active !== null && !signOut.pending,
    settled,
  );
  const { editor, confirmDiscard } = usePublicationEditor({
    search,
    subject,
    result,
    retry: refresh,
    signOut,
    onCreate(publication) {
      if (router.latestLocation.href === origin) {
        void navigate({
          search: { namespace: active ?? undefined, area: "publications", publication },
          replace: true,
          ignoreBlocker: true,
        });
      }
    },
  });
  if (session.state !== "signed-in") {
    return (
      <main {...stylex.props(styles.page, styles.stack)}>
        <Heading level={1}>Gateway</Heading>
        {session.state === "signed-out" && (
          <Link to="/" search={namespace ? { namespace } : {}} preload={false}>
            Sign in to Agent Board
          </Link>
        )}
        {!result.ok && (
          <Problem
            reason={result.reason}
            retry={session.state === "unavailable" ? refresh : undefined}
          />
        )}
      </main>
    );
  }
  return (
    <AgentBoardShell
      area="/gateway"
      gateway={{ workspace: area, showOperator }}
      user={session.user}
      namespace={active}
      generation={session.generation}
      onNamespaceChange={(next) => void navigate({ search: next ? { namespace: next, area } : {} })}
      confirmSignOut={() => {
        if (!signOut.isBlocked() && !confirmDiscard()) return false;
        signOut.begin();
        return true;
      }}
      onSignOutUnconfirmed={signOut.unconfirmed}
      onSignOutFailure={() => {
        const checked = router.state.matches.find((match) => match.routeId === "/gateway");
        if (checked?.loaderData) signOut.verified(checked.loaderData.result);
      }}
    >
      <section ref={work} {...stylex.props(styles.stack)}>
        <Heading level={1}>Gateway</Heading>
        {!result.ok ? (
          <>
            {operatorWorkspace && <Heading level={2}>{gatewayWorkspaces[area].label}</Heading>}
            <Problem
              reason={result.reason}
              retry={result.reason === "unavailable" ? refresh : undefined}
            />
          </>
        ) : view?.area === "upstream-uses" ? (
          active &&
          canShowTrace && (
            <GatewayUpstreamUses view={view} namespace={active} search={search} retry={refresh} />
          )
        ) : view?.area === "configured-grants" ? (
          active &&
          (canShowTrace ? (
            <GatewayConfiguredGrants
              view={view}
              namespace={active}
              search={search}
              retry={refreshGrant}
            />
          ) : (
            <output>Loading configured grants…</output>
          ))
        ) : (
          active &&
          view && (
            <>
              <GatewayContent
                key={JSON.stringify([
                  session.generation,
                  active,
                  operatorWorkspace ? area : "caller",
                ])}
                editor={editor}
                view={view}
                namespace={active}
                search={search}
                subject={session.user.subject}
                refresh={refresh}
                showGrantLinks={canShowTrace}
              />
              {!operatorWorkspace && !view.access.ok && view.access.reason !== "denied" && (
                <section {...stylex.props(styles.row)}>
                  <p {...stylex.props(styles.note)}>Could not verify Gateway operator access.</p>
                  <Button label="Check access again" onClick={refresh} />
                </section>
              )}
            </>
          )
        )}
      </section>
    </AgentBoardShell>
  );
}

type GatewaySignOutAttempt = {
  phase: "request" | "checking" | "retry";
  subject?: string;
  previous: ApiResult<GatewayView>;
};

function gatewayAdmissionError(result: ApiResult<GatewayView>) {
  if (!result.ok) return result.reason;
  const view = result.value;
  switch (view.area) {
    case "blocked":
      return view.access.reason;
    case "upstream-uses":
      return view.page.ok ? undefined : view.page.reason;
    case "configured-grants":
      return view.access.ok ? undefined : view.access.reason;
    case "publication":
      return view.snapshot.ok ? undefined : view.snapshot.reason;
    case "create-publication":
      return view.targets.ok ? undefined : view.targets.reason;
  }
}

function useGatewaySignOut(result: ApiResult<GatewayView>, subject: string | undefined) {
  const [attempt, setAttempt] = useState<GatewaySignOutAttempt | null>(null);
  const attemptRef = useRef(attempt);
  const resultRef = useRef(result);
  let current = attempt;
  if (attempt && attempt.phase !== "request" && result !== attempt.previous) {
    const error = gatewayAdmissionError(result);
    if (error && attempt.phase === "checking") {
      current = { ...attempt, phase: "retry", previous: result };
    } else if (
      !error &&
      (attempt.phase === "retry" || (subject !== undefined && subject !== attempt.subject))
    ) {
      current = null;
    }
  }
  if (current !== attempt) setAttempt(current);
  useLayoutEffect(() => {
    attemptRef.current = current;
    resultRef.current = result;
  }, [current, result]);

  function record(next: GatewaySignOutAttempt) {
    attemptRef.current = next;
    setAttempt(next);
  }

  function begin() {
    record({ phase: "request", subject, previous: resultRef.current });
  }

  return {
    pending: current !== null,
    quarantined: current !== null && current.phase !== "request",
    isBlocked: () => attemptRef.current !== null,
    begin,
    unconfirmed() {
      const pending = attemptRef.current;
      if (pending?.phase === "request") {
        // A destination loaded while the POST was pending is not a sign-out recheck.
        record({ ...pending, phase: "checking", previous: resultRef.current });
      }
    },
    verified(checked: ApiResult<GatewayView>) {
      const pending = attemptRef.current;
      if (pending?.phase !== "checking" && pending?.phase !== "retry") return;
      const next = gatewayAdmissionError(checked)
        ? { ...pending, phase: "retry" as const, previous: checked }
        : null;
      attemptRef.current = next;
      setAttempt(next);
    },
  };
}

function GatewayContent({
  view,
  namespace,
  editor,
  search,
  subject,
  refresh,
  showGrantLinks,
}: {
  view: Exclude<GatewayView, { area: "upstream-uses" | "configured-grants" }>;
  namespace: string;
  editor: ReactNode;
  subject: string;
  search: GatewaySearch;
  refresh: () => void;
  showGrantLinks: boolean;
}) {
  switch (view.area) {
    case "tools":
    case "mcp":
      return <GatewayTools view={view} namespace={namespace} search={search} retry={refresh} />;
    case "a2a":
      return (
        <GatewayA2ARoutes
          routes={view.routes}
          namespace={namespace}
          path={search.a2aPath}
          refresh={refresh}
          showGrantLink={showGrantLinks}
        />
      );
    case "blocked":
      return (
        <section {...stylex.props(styles.stack)}>
          <Heading level={2}>{gatewayWorkspaces[search.area ?? "tools"].label}</Heading>
          <Problem
            reason={view.access.reason}
            retry={view.access.reason === "unavailable" ? refresh : undefined}
          />
        </section>
      );
    case "upstreams":
      return (
        <UpstreamConfiguration namespace={namespace} upstreams={view.upstreams} refresh={refresh} />
      );
    case "revisions":
      return <RevisionConfiguration namespace={namespace} upstreams={view.upstreams} />;
    case "commands":
    case "command":
      return (
        <RegisteredCommands
          view={view}
          namespace={namespace}
          subject={subject}
          retry={refresh}
          showGrantLink={showGrantLinks}
        />
      );
    case "grants":
      return <GrantConfiguration namespace={namespace} grants={view.grants} refresh={refresh} />;
    case "create-publication":
    case "publication":
      return (
        <section {...stylex.props(styles.stack)}>
          <GatewayLink search={{ namespace, area: "publications" }}>
            All managed publications
          </GatewayLink>
          {editor}
        </section>
      );
    case "publications":
      return <PublicationList namespace={namespace} ids={view.ids} retry={refresh} />;
  }
}
