import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useRouterState } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import { focusBoardWork } from "../../components/board-work-focus";
import { gatewaySearch, type ConfiguredGrantSource, type GatewaySearch } from "./gateway-input";
import type { ConfiguredGrantFailure, GatewayView } from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "./gateway-ui";

const grantsHeading = "configured-grants-heading";
export const grantSourceHeading = "configured-grants-source-heading";

function sourceLinkId(source: ConfiguredGrantSource) {
  switch (source.kind) {
    case "binding":
      return `configured-grants-${JSON.stringify([source.kind, source.publication, source.alias, source.capability, source.revision])}`;
    case "command":
      return `configured-grants-${JSON.stringify([source.kind, source.capability, source.revision])}`;
    case "a2a":
      return `configured-grants-${JSON.stringify([source.kind, source.path, source.capability])}`;
  }
}

declare module "@tanstack/history" {
  interface HistoryState {
    configuredGrantsOpener?: string;
    configuredGrantsReturn?: ConfiguredGrantSource;
  }
}

export function ConfiguredGrantsLink({
  namespace,
  source,
  traceOrigin,
}: {
  namespace: string;
  source: ConfiguredGrantSource;
  traceOrigin?: GatewaySearch["traceOrigin"];
}) {
  const entry = useRouterState({ select: (state) => state.location.state.__TSR_key });
  return (
    <GatewayLink
      id={sourceLinkId(source)}
      search={{ namespace, area: "grants", grantSource: source, traceOrigin }}
      state={{ configuredGrantsOpener: entry }}
    >
      {source.kind === "binding"
        ? `Configured grants for ${source.alias}`
        : "View configured grants"}
    </GatewayLink>
  );
}

function sourceLocation(
  namespace: string,
  source: ConfiguredGrantSource,
  traceOrigin?: GatewaySearch["traceOrigin"],
): GatewaySearch {
  switch (source.kind) {
    case "binding":
      return {
        namespace,
        area: "publications",
        publication: source.publication,
        tool: source.alias,
        traceOrigin,
      };
    case "command":
      return {
        namespace,
        area: "commands",
        capability: source.capability,
        revision: source.revision,
      };
    case "a2a":
      return { namespace, area: "a2a", a2aPath: source.path };
  }
}

function isSource(search: GatewaySearch, source: ConfiguredGrantSource) {
  switch (source.kind) {
    case "binding":
      return search.area === "publications" && search.publication === source.publication;
    case "command":
      return (
        search.area === "commands" &&
        search.capability === source.capability &&
        search.revision === source.revision
      );
    case "a2a":
      return search.area === "a2a" && search.a2aPath === source.path;
  }
}

export function useConfiguredGrantFocus(search: GatewaySearch, active: boolean, settled: boolean) {
  const location = useRouterState({ select: (state) => state.resolvedLocation ?? state.location });
  const previous = useRef<typeof location>(undefined);
  const retry = useRef<typeof location>(undefined);
  useEffect(() => {
    if (!settled) return;
    const from = previous.current;
    const retrying = retry.current;
    previous.current = location;
    retry.current = undefined;
    if (!active) return;
    const sameEntry =
      from?.state.__TSR_key === location.state.__TSR_key && from?.href === location.href;
    if (
      sameEntry &&
      (retrying?.state.__TSR_key !== location.state.__TSR_key ||
        retrying?.href !== location.href ||
        document.activeElement !== document.body)
    ) {
      return;
    }
    // Keep focus on surviving shell controls; only restore work focus.
    const focused = document.activeElement;
    if (focused !== document.body && !focused?.closest("[data-board-gateway-work]")) return;
    if (
      search.area === "grants" &&
      (search.grantSource !== undefined || search.grantPageToken !== undefined)
    ) {
      document.getElementById(grantsHeading)?.focus();
      return;
    }
    if (!from || from.pathname !== "/gateway" || location.pathname !== "/gateway") return;
    const prior = gatewaySearch.parse(from.search);
    if (prior.area !== "grants" || prior.namespace !== search.namespace) return;
    const { grantSource } = prior;
    if (!grantSource || grantSource === "invalid" || !isSource(search, grantSource)) return;
    const back =
      location.state.__TSR_index < from.state.__TSR_index &&
      !!location.state.__TSR_key &&
      from.state.configuredGrantsOpener === location.state.__TSR_key;
    const returned = location.state.configuredGrantsReturn;
    const explicit =
      location.state.__TSR_index > from.state.__TSR_index &&
      returned &&
      sourceLinkId(returned) === sourceLinkId(grantSource);
    if (!back && !explicit) return;
    const target =
      document.getElementById(sourceLinkId(grantSource)) ??
      document.getElementById(grantSourceHeading);
    if (target) target.focus();
    else focusBoardWork();
  }, [active, location, search, settled]);
  return () => {
    if (document.getElementById(grantsHeading)?.parentElement?.contains(document.activeElement)) {
      retry.current = location;
    }
  };
}

export function GatewayConfiguredGrants({
  view,
  namespace,
  search,
  retry,
}: {
  view: Extract<GatewayView, { area: "configured-grants" }>;
  namespace: string;
  search: GatewaySearch;
  retry: () => void;
}) {
  const { source, page, access } = view;
  const base = {
    namespace,
    area: "grants",
    grantSource: source,
    traceOrigin: search.traceOrigin,
  } as const;
  return (
    <section aria-labelledby={grantsHeading} {...stylex.props(styles.stack)}>
      {source !== "invalid" && (access.ok || (!page.ok && page.reason === "unavailable")) && (
        <nav aria-label="Grant context navigation" {...stylex.props(styles.row)}>
          <GatewayLink
            search={sourceLocation(namespace, source, search.traceOrigin)}
            state={{ configuredGrantsReturn: source }}
          >
            Return to{" "}
            {source.kind === "binding"
              ? "saved binding"
              : source.kind === "command"
                ? "command revision"
                : "A2A route"}
          </GatewayLink>
          {access.ok && (
            <GatewayLink search={{ namespace, area: "grants" }}>All grants</GatewayLink>
          )}
        </nav>
      )}
      <Heading id={grantsHeading} level={2} tabIndex={-1}>
        Configured grants
      </Heading>
      {page.ok && source !== "invalid" ? (
        <>
          <dl {...stylex.props(styles.wrap)}>
            <dt>
              {source.kind === "binding"
                ? "Saved binding"
                : source.kind === "command"
                  ? "Command revision"
                  : "Mounted A2A route"}
            </dt>
            <dd>
              {source.kind === "binding"
                ? `${source.publication} / ${source.alias}`
                : source.kind === "command"
                  ? `${source.capability} / ${source.revision}`
                  : source.path}
            </dd>
            {source.kind !== "command" && (
              <>
                <dt>Capability</dt>
                <dd>
                  {source.kind === "binding"
                    ? `${source.capability} / ${source.revision || "Unversioned"}`
                    : source.capability}
                </dd>
              </>
            )}
            <dt>Configured permission</dt>
            <dd>
              <code>{page.value.permission}</code>
            </dd>
          </dl>
          <p {...stylex.props(styles.note)}>
            These are saved grants, not a current invocation decision or a live endpoint check.
          </p>
          {(search.grantPageToken || page.value.nextPageToken) && (
            <nav aria-label="Configured grants pages" {...stylex.props(styles.row)}>
              {search.grantPageToken && (
                <GatewayLink id="configured-grants-first" search={base}>
                  First page
                </GatewayLink>
              )}
              {page.value.nextPageToken && (
                <GatewayLink
                  id="configured-grants-next"
                  search={{ ...base, grantPageToken: page.value.nextPageToken }}
                >
                  Next page
                </GatewayLink>
              )}
            </nav>
          )}
          {page.value.principals.length > 0 ? (
            <ul aria-label="Configured grant principals" {...stylex.props(styles.list)}>
              {page.value.principals.map(({ principalKind, subjectId }) => (
                <li
                  key={JSON.stringify([principalKind, subjectId])}
                  {...stylex.props(styles.item, styles.wrap)}
                >
                  <strong>{subjectId}</strong>
                  <small>{principalKind === "user" ? "User" : "Workload"}</small>
                </li>
              ))}
            </ul>
          ) : (
            <p>
              {search.grantPageToken
                ? "No more grants on this page."
                : "No grants configured for this permission."}
            </p>
          )}
        </>
      ) : (
        !page.ok && (
          <>
            <GrantProblem
              reason={page.reason}
              source={source}
              paging={!!search.grantPageToken}
              retry={retry}
            />
            {source !== "invalid" &&
              search.grantPageToken &&
              (page.reason === "page-changed" || page.reason === "invalid") && (
                <GatewayLink id="configured-grants-first" search={base}>
                  First page
                </GatewayLink>
              )}
          </>
        )
      )}
    </section>
  );
}

function GrantProblem({
  reason,
  source,
  paging,
  retry,
}: {
  reason: ConfiguredGrantFailure;
  source: ConfiguredGrantSource | "invalid";
  paging: boolean;
  retry: () => void;
}) {
  let message: string;
  switch (reason) {
    case "source-changed":
      message =
        source !== "invalid" && source.kind === "a2a"
          ? "This A2A route was remapped. Reopen the route to inspect its configured grants."
          : "This saved binding was removed or changed. Reopen the publication to inspect its configured grants.";
      break;
    case "page-changed":
      message = "The configured permission changed. Start at the first page.";
      break;
    case "unmapped":
      message = "This exact A2A path is not mounted in this namespace.";
      break;
    case "unresolved":
      message = "This A2A route has no resolved configured capability.";
      break;
    case "not-found":
      message =
        source !== "invalid" && source.kind === "binding"
          ? "This publication could not be found in this namespace."
          : "This configured command revision could not be found in this namespace.";
      break;
    case "invalid":
      message =
        paging && source !== "invalid"
          ? "This grants page is no longer valid. Start at the first page."
          : "This configured grant selection is invalid.";
      break;
    default:
      return <Problem reason={reason} retry={reason === "unavailable" ? retry : undefined} />;
  }
  return (
    <p role="alert" {...stylex.props(styles.error)}>
      {message}
    </p>
  );
}
