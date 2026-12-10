import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Text } from "@astryxdesign/core/Text";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useHydrated } from "@tanstack/react-router";
import { useEffect, useId, useRef, useState } from "react";
import type { FormEvent } from "react";
import { runGatewayTool, runMcpTool } from "./gateway.functions";
import { maxJsonLength, readJsonObject } from "./gateway-input";
import type { GatewaySearch } from "./gateway-input";
import type {
  GatewayFailure,
  GatewayResult,
  GatewayView,
  Invocation,
  VisibleRevision,
} from "./gateway-types";
import {
  GatewayLink,
  Problem,
  RawPreview,
  gatewayStyles as styles,
  useGatewayAction,
} from "./gateway-ui";

type CallerView = Extract<GatewayView, { area: "tools" | "mcp" }>;
type ViewProps = { namespace: string; search: GatewaySearch; retry: () => void };

export function GatewayTools({ view, namespace, search, retry }: ViewProps & { view: CallerView }) {
  const [filter, setFilter] = useState("");
  const pane = useRef<HTMLElement>(null);
  const { capability, revision } = search;
  const selection =
    view.area === "tools" && capability && revision ? `${capability}/${revision}` : "";
  const previousSelection = useRef(selection);
  const title = useId();

  useEffect(() => {
    const previous = previousSelection.current;
    previousSelection.current = selection;
    if (selection !== previous) pane.current?.focus();
  }, [selection]);

  if (view.area === "mcp")
    return <McpCatalog view={view} namespace={namespace} search={search} retry={retry} />;
  if (!view.tools.ok) return <Problem reason={view.tools.reason} retry={retry} />;
  const tools = view.tools.value;
  if (capability && revision) {
    const tool = tools.find((entry) => entry.id === capability && entry.revision === revision);
    return (
      <section aria-labelledby={title} ref={pane} tabIndex={-1} {...stylex.props(styles.stack)}>
        <nav aria-label="Tool revision navigation">
          <GatewayLink search={{ namespace }}>Back to tool catalog</GatewayLink>
        </nav>
        {tool ? (
          <ToolRevision key={selection} tool={tool} title={title} namespace={namespace} />
        ) : (
          <>
            <Heading level={2} id={title}>
              Tool revision not found
            </Heading>
            <Problem reason="not-found" retry={retry} />
          </>
        )}
      </section>
    );
  }
  const query = filter.trim().toLowerCase();
  const filtered = query
    ? tools.filter(
        ({ id, revision, description }) =>
          id.toLowerCase().includes(query) ||
          revision.toLowerCase().includes(query) ||
          description?.toLowerCase().includes(query),
      )
    : tools;
  return (
    <section aria-labelledby={title} ref={pane} tabIndex={-1} {...stylex.props(styles.stack)}>
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={2} id={title}>
          Tool catalog
        </Heading>
        {tools.length > 0 && (
          <TextInput
            label="Find a tool"
            type="search"
            placeholder="Name or revision"
            value={filter}
            onChange={setFilter}
            width="min(100%, 18rem)"
          />
        )}
      </header>
      {tools.length === 0 ? (
        <p>No tool revisions are visible to this account.</p>
      ) : filtered.length === 0 ? (
        <output>No revisions match this search.</output>
      ) : (
        <ul aria-label="Tool revisions" {...stylex.props(styles.list)}>
          {filtered.map((tool) => (
            <li key={JSON.stringify([tool.id, tool.revision])} {...stylex.props(styles.item)}>
              <section {...stylex.props(styles.pair)}>
                <GatewayLink search={{ namespace, capability: tool.id, revision: tool.revision }}>
                  <strong>{tool.id}</strong> <small>Revision {tool.revision}</small>
                </GatewayLink>
                <Target tool={tool} />
              </section>
              {tool.description && (
                <Text as="p" color="secondary" maxLines={2} wordBreak="break-word">
                  {tool.description}
                </Text>
              )}
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

function ToolRevision({
  tool,
  title,
  namespace,
}: {
  tool: VisibleRevision;
  title: string;
  namespace: string;
}) {
  const { id: capability, revision, description, inputSchema, outputSchema } = tool;
  return (
    <>
      <header {...stylex.props(styles.stack)}>
        <Heading level={2} id={title} wordBreak="break-word">
          {capability}
        </Heading>
        <section {...stylex.props(styles.row)}>
          <Text as="p" wordBreak="break-word">
            Revision {revision}
          </Text>
          <Target tool={tool} />
        </section>
        {description && <p {...stylex.props(styles.note)}>{description}</p>}
      </header>
      <InvokeForm
        call={(argumentsJson) =>
          runGatewayTool({ data: { namespace, capability, revision, argumentsJson } })
        }
      />
      {(inputSchema || outputSchema) && (
        <section aria-label="Tool schemas">
          {inputSchema && <RawPreview label="Input schema" preview={inputSchema} />}
          {outputSchema && <RawPreview label="Output schema" preview={outputSchema} />}
        </section>
      )}
    </>
  );
}

function Target({ tool }: { tool: VisibleRevision }) {
  return (
    <p {...stylex.props(styles.note)}>
      Execution target:{" "}
      {tool.command ? (
        <>
          Registered command <code>{tool.command.id}</code>, revision{" "}
          <code>{tool.command.revision}</code>
        </>
      ) : (
        <>
          MCP upstream <code>{tool.upstreamId}</code>, tool <code>{tool.upstreamTool}</code>
        </>
      )}
    </p>
  );
}

function McpCatalog({
  view,
  namespace,
  search,
  retry,
}: ViewProps & { view: Extract<CallerView, { area: "mcp" }> }) {
  const base = { namespace, area: "mcp" as const };
  if ("ids" in view) {
    if (!view.ids.ok) return <Problem reason={view.ids.reason} retry={retry} />;
    return (
      <section {...stylex.props(styles.stack)}>
        <Heading level={2}>Live MCP publications</Heading>
        <p>Select a publication to list its tools over MCP.</p>
        {view.ids.value.length === 0 ? (
          <p>No publications are visible to this account.</p>
        ) : (
          <ul {...stylex.props(styles.list)}>
            {view.ids.value.map((id) => (
              <li key={id} {...stylex.props(styles.item)}>
                <GatewayLink search={{ ...base, publication: id }}>{id}</GatewayLink>
              </li>
            ))}
          </ul>
        )}
      </section>
    );
  }

  const { publication, tools } = view;
  const { tool: selected } = search;
  const publicationSearch = { ...base, publication };
  const tool = tools.ok && selected ? tools.value.find(({ name }) => name === selected) : undefined;
  return (
    <section {...stylex.props(styles.stack)}>
      {selected ? (
        <GatewayLink search={publicationSearch}>Back to tools in {publication}</GatewayLink>
      ) : (
        <GatewayLink search={base}>All live MCP publications</GatewayLink>
      )}
      <Heading level={2} wordBreak="break-word">
        {selected ?? publication}
      </Heading>
      {view.access.ok && selected && (
        <GatewayLink search={{ namespace, area: "publications", publication, tool: selected }}>
          Open managed binding
        </GatewayLink>
      )}
      {!tools.ok ? (
        <Problem
          reason={tools.reason}
          retry={tools.reason === "route-unconfigured" ? undefined : retry}
        />
      ) : tool ? (
        <>
          <p {...stylex.props(styles.note)}>
            Live MCP publication: <code>{publication}</code>
          </p>
          {tool.description && <p>{tool.description}</p>}
          <InvokeForm
            key={JSON.stringify([publication, selected])}
            call={(argumentsJson) =>
              runMcpTool({ data: { namespace, publication, tool: tool.name, argumentsJson } })
            }
          />
          <RawPreview label="Input schema" preview={tool.inputSchema} />
        </>
      ) : (
        <>
          {selected && <p>The live endpoint did not list this alias for this account.</p>}
          {tools.value.length === 0 ? (
            <p>The live MCP endpoint returned no tools for this account.</p>
          ) : (
            <ul {...stylex.props(styles.list)}>
              {tools.value.map((entry) => (
                <li key={entry.name} {...stylex.props(styles.item)}>
                  <GatewayLink search={{ ...publicationSearch, tool: entry.name }}>
                    {entry.name}
                  </GatewayLink>
                  {entry.description && (
                    <Text as="p" color="secondary" maxLines={2} wordBreak="break-word">
                      {entry.description}
                    </Text>
                  )}
                </li>
              ))}
            </ul>
          )}
        </>
      )}
    </section>
  );
}

export function InvokeForm({
  call,
}: {
  call: (json: string) => Promise<GatewayResult<Invocation>>;
}) {
  const hydrated = useHydrated();
  const [args, setArgs] = useState("{}");
  const [invalid, setInvalid] = useState(false);
  const [submitted, setSubmitted] = useState(false);
  const errorId = useId();
  const action = useGatewayAction<Invocation>();
  const stale = action.result?.ok === false && action.result.reason === "stale-session";
  const disabled = !hydrated || stale;
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (disabled) return;
    setSubmitted(true);
    if (!readJsonObject(args)) {
      action.reset();
      setInvalid(true);
      return;
    }
    setInvalid(false);
    void action.send(() => call(args));
  }
  return (
    <section aria-label="Invocation" {...stylex.props(styles.invocation)}>
      <form onSubmit={submit} {...stylex.props(styles.form)}>
        <TextArea
          label="Arguments (JSON object)"
          value={args}
          onChange={(value) => {
            setArgs(value);
            setInvalid(false);
          }}
          htmlMaxLength={maxJsonLength}
          hasSpellCheck={false}
          isDisabled={disabled || action.pending}
          status={invalid ? { type: "error" } : undefined}
          aria-describedby={invalid ? errorId : undefined}
        />
        {invalid && (
          <p id={errorId} role="alert" {...stylex.props(styles.error)}>
            Arguments must be a JSON object with supported numbers.
          </p>
        )}
        <section {...stylex.props(styles.row)}>
          <Button
            type="submit"
            label="Invoke tool"
            variant="primary"
            isLoading={action.pending}
            isDisabled={disabled}
          />
        </section>
      </form>
      <InvocationResult pending={action.pending} result={action.result} submitted={submitted} />
    </section>
  );
}

function InvocationResult({
  pending,
  result,
  submitted,
}: {
  pending: boolean;
  result: GatewayResult<Invocation> | undefined;
  submitted: boolean;
}) {
  const invocation = result?.ok ? result.value : undefined;
  const failure = result && !result.ok ? result.reason : undefined;
  const outcome = invocation?.failed ? "Tool failed" : "Tool completed";
  return (
    <section aria-label="Invocation result" {...stylex.props(styles.stack, styles.result)}>
      <Heading level={3}>Result</Heading>
      <output aria-live="polite">{pending ? "Calling tool…" : invocation ? outcome : ""}</output>
      {!pending && !result && (
        <p {...stylex.props(styles.note)}>
          {submitted ? "No result for this submission." : "Not invoked"}
        </p>
      )}
      {invocation && (
        <>
          {invocation.failed && (
            <p {...stylex.props(styles.note)}>Gateway reported a failure for this call.</p>
          )}
          <RawPreview label="Raw result" preview={invocation.output} />
        </>
      )}
      {failure && (
        <section {...stylex.props(styles.stack)}>
          <Heading level={4}>{invocationFailureHeading(failure)}</Heading>
          <Problem reason={failure} />
          {failure === "stale-session" ? (
            <Button label="Review current command" onClick={() => window.location.reload()} />
          ) : (
            <p {...stylex.props(styles.note)}>
              This response does not establish whether execution started.
            </p>
          )}
        </section>
      )}
    </section>
  );
}

function invocationFailureHeading(reason: GatewayFailure) {
  switch (reason) {
    case "stale-session":
      return "Account changed";
    case "unavailable":
      return "Invocation outcome unknown";
    case "signed-out":
    case "namespace-required":
      return "Invocation unavailable";
    case "route-unconfigured":
      return "Live MCP route unavailable";
    default:
      return "Gateway rejected the invocation";
  }
}
