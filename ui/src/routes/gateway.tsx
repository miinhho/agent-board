import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import * as stylex from "@stylexjs/stylex";
import { Link, createFileRoute, useRouter, useRouterState } from "@tanstack/react-router";
import { useRouteRetry } from "../components/use-route-retry";
import {
  GrantConfiguration,
  RevisionConfiguration,
  UpstreamConfiguration,
} from "../features/gateway/GatewayConfiguration";
import {
  ManagedPublicationEditor,
  PublicationEditor,
  PublicationList,
} from "../features/gateway/GatewayPublications";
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
  loader: ({ deps, abortController }) => getGateway({ data: deps, signal: abortController.signal }),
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
  return (
    <main {...stylex.props(styles.page, styles.stack)}>
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={1}>Gateway</Heading>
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
        <section aria-label="Gateway namespace" {...stylex.props(styles.row)}>
          {session.user.namespaces.length > 0 ? (
            <Selector
              label="Namespace"
              hasClear
              value={active}
              options={session.user.namespaces}
              placeholder="Choose a namespace"
              onChange={(next) => void navigate({ search: next ? { namespace: next, area } : {} })}
              width="min(100%, 20rem)"
            />
          ) : (
            <p>No namespaces are available to this account.</p>
          )}
        </section>
      )}
      {!result.ok ? (
        <Problem
          reason={result.reason}
          retry={result.reason === "unavailable" ? refresh : undefined}
        />
      ) : (
        active &&
        view &&
        session.state === "signed-in" && (
          <>
            <nav aria-label="Gateway views" {...stylex.props(styles.row, styles.nav)}>
              <GatewayLink search={{ namespace: active }} selected={area === "tools"}>
                Tool revisions
              </GatewayLink>
              <GatewayLink search={{ namespace: active, area: "mcp" }} selected={area === "mcp"}>
                Live MCP
              </GatewayLink>
              {canConfigure && (
                <GatewayLink
                  search={{ namespace: active, area: "upstreams" }}
                  selected={configurationActive}
                >
                  Configuration
                </GatewayLink>
              )}
            </nav>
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
            {!configurationActive && !view.access.ok && view.access.reason !== "denied" && (
              <section {...stylex.props(styles.row)}>
                <p {...stylex.props(styles.note)}>Could not verify configuration access.</p>
                <Button label="Check access again" onClick={refresh} />
              </section>
            )}
            <GatewayContent
              key={JSON.stringify([
                session.user.subject,
                active,
                configurationActive ? area : "caller",
              ])}
              view={view}
              namespace={active}
              search={search}
              refresh={refresh}
              onCreate={(publication) => {
                if (router.latestLocation.href === origin) {
                  void navigate({
                    search: { namespace: active, area: "publications", publication },
                    replace: true,
                  });
                }
              }}
            />
          </>
        )
      )}
    </main>
  );
}

function GatewayContent({
  view,
  namespace,
  search,
  refresh,
  onCreate,
}: {
  view: GatewayView;
  namespace: string;
  search: GatewaySearch;
  refresh: () => void;
  onCreate: (id: string) => void;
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
    case "publications":
      return search.create ? (
        <section {...stylex.props(styles.stack)}>
          <GatewayLink search={{ namespace, area: "publications" }}>
            All managed publications
          </GatewayLink>
          <PublicationEditor namespace={namespace} onCreate={onCreate} />
        </section>
      ) : (
        <PublicationList namespace={namespace} ids={view.ids} retry={refresh} />
      );
    case "publication":
      return (
        <ManagedPublicationEditor namespace={namespace} snapshot={view.snapshot} retry={refresh} />
      );
  }
}
