import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useEffect, useRef, useState } from "react";
import type { ApiResult } from "../../server/session.server";
import type { A2ARejected, A2ARoute, A2AVerification } from "./a2a-types";
import { runA2AVerification } from "./gateway.functions";
import { ConfiguredGrantsLink, grantSourceHeading } from "./GatewayConfiguredGrants";
import { GatewayLink, Problem, gatewayStyles as styles, useGatewayAction } from "./gateway-ui";

export function GatewayA2ARoutes({
  routes,
  namespace,
  path,
  refresh,
  showGrantLink,
}: {
  routes: ApiResult<A2ARoute[]>;
  namespace: string;
  path?: string;
  refresh: () => void;
  showGrantLink: boolean;
}) {
  const list = { namespace, area: "a2a" } as const;
  const pane = useRef<HTMLElement>(null);
  const lastPath = useRef(path);
  useEffect(() => {
    if (lastPath.current !== path) pane.current?.focus();
    lastPath.current = path;
  }, [path]);
  if (!routes.ok) {
    return (
      <section {...stylex.props(styles.stack)}>
        <Heading level={2}>A2A routes</Heading>
        <p role="alert" {...stylex.props(styles.error)}>
          {routes.reason === "denied"
            ? "Route inspection denied."
            : "Route inspection unavailable."}
        </p>
        {routes.reason !== "denied" && <Button label="Re-read routes" onClick={refresh} />}
      </section>
    );
  }
  if (path !== undefined) {
    const selected = routes.value.find((route) => route.path === path);
    return (
      <section
        {...stylex.props(styles.stack)}
        aria-label="A2A route inspection"
        ref={pane}
        tabIndex={-1}
      >
        <nav aria-label="A2A route navigation">
          <GatewayLink search={list}>All A2A routes</GatewayLink>
        </nav>
        <header {...stylex.props(styles.wrap)}>
          <Heading level={2} id={grantSourceHeading} tabIndex={-1}>
            {path}
          </Heading>
        </header>
        {selected ? (
          <A2ARouteDetail
            key={selected.path}
            route={selected}
            namespace={namespace}
            showGrantLink={showGrantLink}
          />
        ) : (
          <p role="alert" {...stylex.props(styles.error)}>
            This exact path is not mounted in this namespace.
          </p>
        )}
      </section>
    );
  }
  return (
    <section
      {...stylex.props(styles.stack)}
      aria-label="Deployed A2A routes"
      ref={pane}
      tabIndex={-1}
    >
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={2}>A2A routes</Heading>
        <Button label="Re-read routes" onClick={refresh} />
      </header>
      {routes.value.length === 0 ? (
        <p>No configured A2A routes in this namespace.</p>
      ) : (
        <ul aria-label="Deployed A2A paths" {...stylex.props(styles.list)}>
          {routes.value.map((route) => (
            <li key={route.path} {...stylex.props(styles.item, styles.wrap)}>
              <GatewayLink search={{ ...list, a2aPath: route.path }}>{route.path}</GatewayLink>
              <p {...stylex.props(styles.note)}>
                {route.capabilityId} · {route.upstreamId ?? "Unresolved upstream"}
              </p>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function A2ARouteDetail({
  route: selected,
  namespace,
  showGrantLink,
}: {
  route: A2ARoute;
  namespace: string;
  showGrantLink: boolean;
}) {
  // Metadata revalidation cannot replace the selection the operator opened.
  const [route] = useState(selected);
  const { pending, result, send } = useGatewayAction<A2AVerification>();
  const outcome = result?.ok ? result.value : undefined;
  const needsNewSelection =
    outcome?.kind === "stale" ||
    outcome?.kind === "unmapped" ||
    outcome?.kind === "ineligible" ||
    (outcome?.kind === "task" && outcome.observed?.kind === "stale");
  return (
    <section {...stylex.props(styles.stack)}>
      <dl {...stylex.props(styles.wrap)}>
        <dt>Capability</dt>
        <dd>{route.capabilityId}</dd>
        <dt>Upstream</dt>
        <dd>{route.upstreamId ?? "Unresolved"}</dd>
        <dt>Ingress version</dt>
        <dd>{route.version}</dd>
      </dl>
      {showGrantLink && (
        <ConfiguredGrantsLink
          namespace={namespace}
          source={{ kind: "a2a", path: route.path, capability: route.capabilityId }}
        />
      )}
      {route.eligible ? (
        <section {...stylex.props(styles.row)}>
          <Button
            label="Verify route"
            isDisabled={pending || needsNewSelection}
            onClick={() => {
              void send(() =>
                runA2AVerification({ data: { namespace, path: route.path, tag: route.tag } }),
              );
            }}
          />
          <p {...stylex.props(styles.note)}>
            Sends one fixed test message to the configured disposable fixture.
          </p>
        </section>
      ) : (
        <p>This route is not configured for fixture verification.</p>
      )}
      <section aria-live="polite">
        {pending && <p>Verifying {route.path}…</p>}
        {result &&
          !result.ok &&
          (result.reason === "unavailable" ? (
            <VerificationResult outcome={{ kind: "indeterminate" }} />
          ) : (
            <Problem reason={result.reason} />
          ))}
        {outcome && <VerificationResult outcome={outcome} />}
      </section>
    </section>
  );
}

function rejection(value: A2ARejected) {
  switch (value.kind) {
    case "http":
      return `Gateway returned HTTP ${value.status}.`;
    case "rpc":
      return `A2A rejected the request (JSON-RPC ${value.code}).`;
    case "indeterminate":
      return "No valid correlated reply. The request may have reached the fixture.";
    case "stale":
      return "The selected route changed. Re-read the routes and select it again.";
  }
}

function stateLabel(state: string) {
  return state
    .replace(/^TASK_STATE_/, "")
    .toLowerCase()
    .replaceAll("_", " ");
}

function VerificationResult({ outcome }: { outcome: A2AVerification }) {
  if (outcome.kind === "message" || outcome.kind === "task") {
    return (
      <section aria-label="A2A verification result" {...stylex.props(styles.result, styles.wrap)}>
        <Heading level={3}>Send receipt</Heading>
        <p>Request ID: {outcome.correlationId}</p>
        {outcome.kind === "message" ? (
          <>
            <p>Agent replied with a message, not a task.</p>
            <p>Message ID: {outcome.messageId}</p>
            {outcome.text && <p>{outcome.text}</p>}
          </>
        ) : (
          <>
            <p>Task handle: {outcome.taskId}</p>
            <p>State at send: {stateLabel(outcome.sendState)}</p>
            {outcome.observed && (
              <>
                <Heading level={3}>Task read</Heading>
                <p>
                  {outcome.observed.kind === "state"
                    ? `Observed state: ${stateLabel(outcome.observed.state)}`
                    : rejection(outcome.observed)}
                </p>
              </>
            )}
          </>
        )}
      </section>
    );
  }
  let text: string;
  switch (outcome.kind) {
    case "inspection-denied":
      text = "Route inspection denied. Verification was not sent.";
      break;
    case "inspection-unavailable":
      text = "Route inspection unavailable. Verification was not sent.";
      break;
    case "unmapped":
      text = "This exact path is no longer mounted in this namespace.";
      break;
    case "ineligible":
      text = "This route is not configured for fixture verification.";
      break;
    default:
      text = rejection(outcome);
  }
  return (
    <p role="alert" {...stylex.props(styles.error)}>
      {text}
    </p>
  );
}
