import type { CommandDeployment } from "@agent-board/sdk";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useEffect, useId, useRef } from "react";
import { ConfiguredGrantsLink, grantSourceHeading } from "./GatewayConfiguredGrants";
import { InvokeForm } from "./GatewayTools";
import { runGatewayTool } from "./gateway.functions";
import type { GatewaySearch } from "./gateway-input";
import type { GatewayView } from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "./gateway-ui";

export function RegisteredCommands({
  namespace,
  subject,
  view,
  retry,
  showGrantLink,
}: {
  namespace: string;
  subject: string;
  view: Extract<GatewayView, { area: "commands" | "command" }>;
  retry: () => void;
  showGrantLink: boolean;
}) {
  const list: GatewaySearch = { namespace, area: "commands" };
  const selection = view.area === "command" ? `${view.capability}/${view.revision}` : "";
  const previousSelection = useRef(selection);
  const pane = useRef<HTMLElement>(null);
  const title = useId();
  useEffect(() => {
    const previous = previousSelection.current;
    previousSelection.current = selection;
    if (selection !== previous) pane.current?.focus();
  }, [selection]);
  if (view.area === "commands") {
    const commands = view.targets.ok
      ? view.targets.value.filter(({ revision, target }) => revision && target.kind === "command")
      : undefined;
    return (
      <section ref={pane} tabIndex={-1} aria-labelledby={title} {...stylex.props(styles.stack)}>
        <Heading id={title} level={2}>
          Registered commands
        </Heading>
        <p {...stylex.props(styles.note)}>
          Configured command revisions, including unpublished ones.
        </p>
        {!view.targets.ok ? (
          <Problem
            reason={view.targets.reason}
            retry={view.targets.reason === "unavailable" ? retry : undefined}
          />
        ) : commands?.length ? (
          <ul {...stylex.props(styles.list)}>
            {commands.map(({ capabilityId, revision }) => (
              <li key={JSON.stringify([capabilityId, revision])} {...stylex.props(styles.item)}>
                <GatewayLink search={{ ...list, capability: capabilityId, revision }}>
                  {capabilityId} · {revision}
                </GatewayLink>
              </li>
            ))}
          </ul>
        ) : (
          <p>No versioned commands are configured in this namespace.</p>
        )}
      </section>
    );
  }
  const { capability, revision, detail } = view;
  return (
    <section
      ref={pane}
      tabIndex={-1}
      aria-labelledby={grantSourceHeading}
      {...stylex.props(styles.stack)}
    >
      <GatewayLink search={list}>All registered commands</GatewayLink>
      <Heading id={grantSourceHeading} level={2} tabIndex={-1} wordBreak="break-word">
        {capability} · {revision}
      </Heading>
      {!detail.ok ? (
        detail.reason === "not-found" ? (
          <p>No configured command at this capability revision.</p>
        ) : (
          <section aria-label="Inspection unavailable" {...stylex.props(styles.stack)}>
            <Heading level={3}>Inspection unavailable</Heading>
            <Problem
              reason={detail.reason}
              retry={detail.reason === "unavailable" ? retry : undefined}
            />
          </section>
        )
      ) : (
        <>
          <section aria-label="Configured command" {...stylex.props(styles.stack, styles.wrap)}>
            <Heading level={3}>Configured command</Heading>
            <p>
              <code>{detail.value.command.id}</code> · <code>{detail.value.command.revision}</code>
            </p>
          </section>
          {showGrantLink && (
            <ConfiguredGrantsLink
              namespace={namespace}
              source={{ kind: "command", capability, revision }}
            />
          )}
          <section aria-label="Deployment match" {...stylex.props(styles.stack, styles.wrap)}>
            <Heading level={3}>Deployment match</Heading>
            <Deployment description={detail.value.deployment} />
            {detail.value.deployment.kind !== "none" && (
              <p {...stylex.props(styles.note)}>
                {detail.value.invocationAllowed
                  ? "This account passes Gateway’s current invocation checks."
                  : "Invocation is not allowed for this account."}
              </p>
            )}
          </section>
          {detail.value.invocationAllowed ? (
            <InvokeForm
              key={selection}
              call={(argumentsJson) =>
                runGatewayTool({
                  data: {
                    namespace,
                    capability,
                    revision,
                    argumentsJson,
                    expectedSubject: subject,
                  },
                })
              }
            />
          ) : (
            <section aria-label="Invocation result" {...stylex.props(styles.stack, styles.result)}>
              <Heading level={3}>Result</Heading>
              <p {...stylex.props(styles.note)}>Not invoked</p>
            </section>
          )}
        </>
      )}
    </section>
  );
}

function Deployment({ description }: { description: CommandDeployment }) {
  switch (description.kind) {
    case "none":
      return <p>No matching deployment</p>;
    case "wasm":
      return (
        <>
          <p>Matched WASM registration</p>
          <p>
            Runtime: <code>{description.runtime}</code>
          </p>
          <p>
            Artifact SHA-256: <code>{description.artifactSha256}</code>
          </p>
        </>
      );
    case "localWorkspace":
      return (
        <>
          <p>Matched Workspace registration</p>
          <p>
            Image digest: <code>{description.imageDigest}</code>
          </p>
        </>
      );
    case "remoteWorkspaceRoute":
      return <p>Remote route configured; peer deployment not checked.</p>;
  }
}
