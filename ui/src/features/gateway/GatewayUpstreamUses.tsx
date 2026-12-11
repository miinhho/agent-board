import type { ManagedMcpUpstreamUse } from "@agent-board/sdk";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useRouterState } from "@tanstack/react-router";
import { useEffect, useRef } from "react";
import { useRevealFocusOnResize } from "../../components/use-reveal-focus-on-resize";
import { gatewaySearch, type GatewaySearch } from "./gateway-input";
import type { GatewayView } from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "./gateway-ui";

const headingId = "gateway-upstream-uses-heading";
type FocusKey = NonNullable<GatewaySearch["traceFocus"]>;

declare module "@tanstack/history" {
  interface HistoryState {
    gatewayUpstreamUsesEntry?: string;
  }
}

function rowId({ capability, revision, publication, alias }: FocusKey) {
  return `upstream-use-${JSON.stringify([capability, revision, publication, alias])}`;
}

export function followedUpstreamBinding(search: GatewaySearch) {
  if (
    search.area !== "publications" ||
    search.create ||
    !search.traceOrigin ||
    !search.publication ||
    !search.tool ||
    !search.namespace
  )
    return;
  const { upstream, pageToken, capability, revision } = search.traceOrigin;
  const focus = { capability, revision, publication: search.publication, alias: search.tool };
  return {
    upstream,
    focus,
    returnSearch: {
      namespace: search.namespace,
      area: "upstreams",
      upstream,
      usesPageToken: pageToken,
      traceFocus: focus,
    } satisfies GatewaySearch,
  };
}

export function useUpstreamTraceFocus(search: GatewaySearch, active: boolean, settled: boolean) {
  const location = useRouterState({ select: (state) => state.resolvedLocation ?? state.location });
  const previous = useRef<typeof location>(undefined);
  useEffect(() => {
    if (!settled || previous.current === location) return;
    const from = previous.current;
    previous.current = location;
    if (!active) return;
    const entry = location.state.__TSR_key;
    const back =
      from &&
      entry &&
      from.state.gatewayUpstreamUsesEntry === entry &&
      location.state.__TSR_index < from.state.__TSR_index
        ? followedUpstreamBinding(gatewaySearch.parse(from.search))
        : undefined;
    const restored =
      back?.returnSearch.namespace === search.namespace &&
      back?.upstream === search.upstream &&
      back?.returnSearch.usesPageToken === search.usesPageToken
        ? back?.focus
        : undefined;
    const focus = restored ?? search.traceFocus;
    const target =
      (focus && document.getElementById(rowId(focus))) ?? document.getElementById(headingId);
    target?.focus();
  }, [active, location, search, settled]);
}

export function GatewayUpstreamUses({
  view,
  namespace,
  search,
  retry,
}: {
  view: Extract<GatewayView, { area: "upstream-uses" }>;
  namespace: string;
  search: GatewaySearch;
  retry: () => void;
}) {
  const pane = useRef<HTMLElement>(null);
  const entry = useRouterState({
    select: (state) => (state.resolvedLocation ?? state.location).state.__TSR_key,
  });
  useRevealFocusOnResize(pane, `a[id^="upstream-use-"], #${headingId}`);
  if (!view.page.ok) {
    return (
      <section {...stylex.props(styles.stack)}>
        <Heading level={2} id={headingId} tabIndex={-1}>
          Configured uses
        </Heading>
        <Problem
          reason={view.page.reason}
          retry={view.page.reason === "unavailable" ? retry : undefined}
        />
      </section>
    );
  }
  const { uses, nextPageToken, unused } = view.page.value;
  const base = { namespace, area: "upstreams", upstream: view.upstream } as const;
  return (
    <section ref={pane} aria-labelledby={headingId} {...stylex.props(styles.stack)}>
      <GatewayLink search={{ namespace, area: "upstreams" }}>All upstreams</GatewayLink>
      <Heading level={2} id={headingId} tabIndex={-1} wordBreak="break-word">
        {view.upstream}
      </Heading>
      <Heading level={3} id="gateway-upstream-uses-list">
        Configured uses
      </Heading>
      <p {...stylex.props(styles.note)}>
        Saved relationships only. This view does not check the upstream or live MCP.
      </p>
      {unused ? (
        <p>No configured uses for this upstream.</p>
      ) : uses.length === 0 ? (
        <p>No more configured uses on this page.</p>
      ) : (
        <ul aria-labelledby="gateway-upstream-uses-list" {...stylex.props(styles.list)}>
          {uses.map((use) => (
            <UpstreamUseRow
              key={rowId(focusKey(use))}
              use={use}
              source={base}
              pageToken={search.usesPageToken}
              sourceEntry={entry}
            />
          ))}
        </ul>
      )}
      {(search.usesPageToken || nextPageToken) && (
        <nav aria-label="Configured uses pages" {...stylex.props(styles.row)}>
          {search.usesPageToken && <GatewayLink search={base}>First page</GatewayLink>}
          {nextPageToken && (
            <GatewayLink search={{ ...base, usesPageToken: nextPageToken }}>Next page</GatewayLink>
          )}
        </nav>
      )}
    </section>
  );
}

function focusKey(use: ManagedMcpUpstreamUse): FocusKey {
  return {
    capability: use.capabilityId,
    revision: use.revision,
    publication: use.publicationId,
    alias: use.alias,
  };
}

function UpstreamUseRow({
  use,
  source,
  pageToken,
  sourceEntry,
}: {
  use: ManagedMcpUpstreamUse;
  source: { namespace: string; upstream: string };
  pageToken?: string;
  sourceEntry?: string;
}) {
  const { capability, revision, publication, alias } = focusKey(use);
  return (
    <li {...stylex.props(styles.item, styles.binding)}>
      <strong>{capability}</strong>
      <p {...stylex.props(styles.note)}>
        {revision || "Unversioned"} · Upstream tool: <code>{use.upstreamTool}</code>
      </p>
      {publication ? (
        <GatewayLink
          id={rowId({ capability, revision, publication, alias })}
          state={{ gatewayUpstreamUsesEntry: sourceEntry }}
          search={{
            namespace: source.namespace,
            area: "publications",
            publication,
            tool: alias,
            traceOrigin: { upstream: source.upstream, pageToken, capability, revision },
          }}
        >
          {publication} / {alias}
        </GatewayLink>
      ) : (
        <p {...stylex.props(styles.note)}>Unpublished</p>
      )}
    </li>
  );
}
