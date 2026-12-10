import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Text } from "@astryxdesign/core/Text";
import { TextArea } from "@astryxdesign/core/TextArea";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useState } from "react";
import type { FormEvent } from "react";
import { runGatewayTool, runMcpTool } from "./gateway.functions";
import { maxJsonLength, readJsonObject } from "./gateway-input";
import type { GatewaySearch } from "./gateway-input";
import type { GatewayResult, GatewayView, Invocation } from "./gateway-types";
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
  if (view.area === "mcp")
    return <McpCatalog view={view} namespace={namespace} search={search} retry={retry} />;
  if (!view.tools.ok) return <Problem reason={view.tools.reason} retry={retry} />;
  const tools = view.tools.value;
  if (search.capability && search.revision) {
    const { capability, revision } = search;
    const tool = tools.find((entry) => entry.id === capability && entry.revision === revision);
    const back = <GatewayLink search={{ namespace }}>All tool revisions</GatewayLink>;
    return (
      <section {...stylex.props(styles.stack)}>
        {back}
        {!tool ? (
          <Problem reason="not-found" retry={retry} />
        ) : (
          <>
            <header {...stylex.props(styles.stack)}>
              <Heading level={2} wordBreak="break-word">
                {tool.id}
              </Heading>
              <Text as="p" color="secondary">
                Revision {tool.revision}
              </Text>
              {tool.description && <p>{tool.description}</p>}
            </header>
            {tool.inputSchema && <RawPreview label="Input schema" preview={tool.inputSchema} />}
            {tool.outputSchema && <RawPreview label="Output schema" preview={tool.outputSchema} />}
            <InvokeForm
              key={JSON.stringify([capability, revision])}
              call={(argumentsJson) =>
                runGatewayTool({ data: { namespace, capability, revision, argumentsJson } })
              }
            />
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
    <section {...stylex.props(styles.stack)}>
      <Heading level={2}>Tool revisions</Heading>
      {tools.length === 0 ? (
        <p>No tool revisions are visible to this account.</p>
      ) : (
        <>
          <TextInput
            label="Filter tool revisions"
            type="search"
            value={filter}
            onChange={setFilter}
            width="min(100%, 26rem)"
          />
          {filtered.length === 0 ? (
            <output>No revisions match this filter.</output>
          ) : (
            <ul {...stylex.props(styles.list)}>
              {filtered.map((tool) => (
                <li key={JSON.stringify([tool.id, tool.revision])} {...stylex.props(styles.item)}>
                  <GatewayLink search={{ namespace, capability: tool.id, revision: tool.revision }}>
                    <strong>{tool.id}</strong> <small>Revision {tool.revision}</small>
                  </GatewayLink>
                  {tool.description && (
                    <Text as="p" color="secondary" maxLines={2} wordBreak="break-word">
                      {tool.description}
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

function McpCatalog({
  view,
  namespace,
  search,
  retry,
}: ViewProps & { view: Extract<CallerView, { area: "mcp" }> }) {
  const base = { namespace, area: "mcp" as const };
  if (!view.ids.ok) return <Problem reason={view.ids.reason} retry={retry} />;
  const { publication, tool: selected } = search;
  if (!publication) {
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

  const tools = view.tools;
  const publicationSearch = { ...base, publication };
  const tool =
    tools?.ok && selected ? tools.value.find(({ name }) => name === selected) : undefined;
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
      {!tools ? (
        <Problem reason="not-found" retry={retry} />
      ) : !tools.ok ? (
        <Problem
          reason={tools.reason}
          retry={tools.reason === "route-unconfigured" ? undefined : retry}
        />
      ) : selected ? (
        tool ? (
          <>
            {tool.description && <p>{tool.description}</p>}
            <RawPreview label="Input schema" preview={tool.inputSchema} />
            <InvokeForm
              key={JSON.stringify([publication, selected])}
              call={(argumentsJson) =>
                runMcpTool({ data: { namespace, publication, tool: selected, argumentsJson } })
              }
            />
          </>
        ) : (
          <Problem reason="not-found" retry={retry} />
        )
      ) : tools.value.length === 0 ? (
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
    </section>
  );
}

function InvokeForm({ call }: { call: (json: string) => Promise<GatewayResult<Invocation>> }) {
  const [args, setArgs] = useState("{}");
  const [invalid, setInvalid] = useState(false);
  const action = useGatewayAction<Invocation>();
  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!readJsonObject(args)) {
      action.reset();
      setInvalid(true);
      return;
    }
    setInvalid(false);
    void action.send(() => call(args));
  }
  const result = action.result;
  return (
    <section aria-label="Invocation" {...stylex.props(styles.stack)}>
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
          isDisabled={action.pending}
          status={
            invalid
              ? { type: "error", message: "Enter a JSON object with supported numbers." }
              : undefined
          }
        />
        {invalid && (
          <p role="alert" {...stylex.props(styles.error)}>
            Arguments must be a JSON object.
          </p>
        )}
        <section {...stylex.props(styles.row)}>
          <Button type="submit" label="Invoke tool" variant="primary" isLoading={action.pending} />
        </section>
      </form>
      <output aria-live="polite">
        {action.pending
          ? "Calling tool…"
          : result?.ok
            ? result.value.failed
              ? "Tool failed"
              : "Tool completed"
            : ""}
      </output>
      {result?.ok && <RawPreview label="Raw result" preview={result.value.output} />}
      {result && !result.ok && (
        <section {...stylex.props(styles.stack)}>
          <Heading level={3}>
            {result.reason === "unavailable" ||
            result.reason === "signed-out" ||
            result.reason === "namespace-required"
              ? "Invocation unavailable"
              : result.reason === "route-unconfigured"
                ? "Live MCP route unavailable"
                : "Gateway rejected the invocation"}
          </Heading>
          <Problem reason={result.reason} />
        </section>
      )}
    </section>
  );
}
