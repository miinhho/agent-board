import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import type { ReactNode } from "react";
import { ConsoleFrame } from "../components/ConsoleFrame";
import { useRouteRetry } from "../components/use-route-retry";
import {
  GrantConfiguration,
  RevisionConfiguration,
  UpstreamConfiguration,
} from "../features/gateway/GatewayConfiguration";
import { PublicationList, usePublicationEditor } from "../features/gateway/GatewayPublications";
import { GatewayTools } from "../features/gateway/GatewayTools";
import { getGateway } from "../features/gateway/gateway.functions";
import { gatewaySearch } from "../features/gateway/gateway-input";
import type { GatewaySearch } from "../features/gateway/gateway-input";
import type { GatewayView } from "../features/gateway/gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "../features/gateway/gateway-ui";
import { privateHeaders } from "../server/private-response";

const configuration = [
  ["upstreams", "Upstreams"],
  ["revisions", "Register capability"],
  ["grants", "Grants"],
  ["publications", "Publications"],
] as const;

export const Route = createFileRoute("/gateway")({
  validateSearch: gatewaySearch,
  loaderDeps: ({ search: { namespace, area, publication, create } }) => ({
    namespace,
    area,
    publication: area === "mcp" || area === "publications" ? publication : undefined,
    create: area === "publications" ? create : undefined,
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
  const namespace = search.namespace;
  const active =
    session.state === "signed-in" && namespace && session.user.namespaces.includes(namespace)
      ? namespace
      : null;
  const configurationActive = area !== "tools" && area !== "mcp";
  const view = result.ok ? result.value : undefined;
  const canConfigure = view?.access.ok === true;
  function refresh() {
    if (router.latestLocation.href === origin) void router.invalidate();
  }
  const { editor, confirmSignOut, onSignOutUnconfirmed, onSignOutFailure } = usePublicationEditor({
    search,
    subject: session.state === "signed-in" ? session.user.subject : undefined,
    result,
    retry: refresh,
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
    <ConsoleFrame
      area="/gateway"
      user={session.user}
      namespace={active}
      onNamespaceChange={(next) => void navigate({ search: next ? { namespace: next, area } : {} })}
      confirmSignOut={confirmSignOut}
      onSignOutUnconfirmed={onSignOutUnconfirmed}
      onSignOutFailure={onSignOutFailure}
    >
      <Heading level={1}>Gateway</Heading>
      {!result.ok ? (
        <Problem
          reason={result.reason}
          retry={result.reason === "unavailable" ? refresh : undefined}
        />
      ) : (
        active &&
        view && (
          <>
            <header {...stylex.props(styles.toolbar, styles.nav)}>
              <nav aria-label="Gateway views" {...stylex.props(styles.row)}>
                <GatewayLink search={{ namespace: active }} selected={area === "tools"}>
                  Tool catalog
                </GatewayLink>
                <GatewayLink search={{ namespace: active, area: "mcp" }} selected={area === "mcp"}>
                  Live MCP
                </GatewayLink>
              </nav>
              {canConfigure && (
                <nav aria-label="Gateway administration">
                  <GatewayLink
                    search={{ namespace: active, area: "upstreams" }}
                    selected={configurationActive}
                  >
                    Configuration
                  </GatewayLink>
                </nav>
              )}
            </header>
            {configurationActive && canConfigure && (
              <nav aria-label="Gateway configuration" {...stylex.props(styles.row)}>
                {configuration.map(([key, label]) => (
                  <GatewayLink
                    key={key}
                    search={{ namespace: active, area: key }}
                    selected={area === key}
                  >
                    {label}
                  </GatewayLink>
                ))}
              </nav>
            )}
            <GatewayContent
              key={JSON.stringify([
                session.user.subject,
                active,
                configurationActive ? area : "caller",
              ])}
              editor={editor}
              view={view}
              namespace={active}
              search={search}
              refresh={refresh}
            />
            {!configurationActive && !view.access.ok && view.access.reason !== "denied" && (
              <section {...stylex.props(styles.row)}>
                <p {...stylex.props(styles.note)}>Could not verify configuration access.</p>
                <Button label="Check access again" onClick={refresh} />
              </section>
            )}
          </>
        )
      )}
    </ConsoleFrame>
  );
}

function GatewayContent({
  view,
  namespace,
  editor,
  search,
  refresh,
}: {
  view: GatewayView;
  namespace: string;
  editor: ReactNode;
  search: GatewaySearch;
  refresh: () => void;
}) {
  switch (view.area) {
    case "tools":
    case "mcp":
      return <GatewayTools view={view} namespace={namespace} search={search} retry={refresh} />;
    case "blocked":
      return (
        <section {...stylex.props(styles.stack)}>
          <Heading level={2}>Gateway configuration</Heading>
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
