import type { ToolBinding } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import * as stylex from "@stylexjs/stylex";
import { useRef, useState } from "react";
import type { FormEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import { ConfigRow, ConfigTable, Field, field } from "./GatewayConfiguration";
import { getManagedPublication, writeGateway } from "./gateway.functions";
import { bindingInput, publicationInput } from "./gateway-input";
import type { ManagedPublication } from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles, useGatewayAction } from "./gateway-ui";

type Props = { namespace: string; retry: () => void };

export function PublicationList({ namespace, ids, retry }: Props & { ids: ApiResult<string[]> }) {
  const base = { namespace, area: "publications" as const };
  return (
    <section {...stylex.props(styles.stack)}>
      <header {...stylex.props(styles.toolbar)}>
        <Heading level={2}>Managed publications</Heading>
        <GatewayLink search={{ ...base, create: true }}>Create publication</GatewayLink>
      </header>
      {!ids.ok ? (
        <Problem reason={ids.reason} retry={retry} />
      ) : ids.value.length === 0 ? (
        <p>No publications are configured.</p>
      ) : (
        <ul {...stylex.props(styles.list)}>
          {ids.value.map((id) => (
            <li key={id} {...stylex.props(styles.item)}>
              <GatewayLink search={{ ...base, publication: id }}>{id}</GatewayLink>
            </li>
          ))}
        </ul>
      )}
    </section>
  );
}

export function ManagedPublicationEditor({
  namespace,
  snapshot,
  retry,
}: Props & { snapshot: ApiResult<ManagedPublication> }) {
  return (
    <section {...stylex.props(styles.stack)}>
      <GatewayLink search={{ namespace, area: "publications" }}>
        All managed publications
      </GatewayLink>
      {snapshot.ok ? (
        <PublicationEditor
          key={snapshot.value.virtualServer.id}
          namespace={namespace}
          initial={snapshot.value}
        />
      ) : (
        <Problem reason={snapshot.reason} retry={retry} />
      )}
    </section>
  );
}

type DraftBinding = ToolBinding & { removed?: boolean };

export function PublicationEditor({
  namespace,
  initial,
  onCreate,
}: {
  namespace: string;
  initial?: ManagedPublication;
  onCreate?: (id: string) => void;
}) {
  const [snapshot, setSnapshot] = useState(initial);
  const [draft, setDraft] = useState<DraftBinding[]>(initial?.virtualServer.tools ?? []);
  const [error, setError] = useState("");
  const [bindingError, setBindingError] = useState("");
  const [bindingFormVersion, clearBindingForm] = useState(0);
  const [notice, setNotice] = useState("");
  const [needsRead, setNeedsRead] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const write = useGatewayAction<null>();
  const reread = useGatewayAction<ManagedPublication>();
  const busy = write.pending || reread.pending;
  const locked = busy || needsRead;

  function stage(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked) return;
    const values = new FormData(event.currentTarget);
    const parsed = bindingInput.safeParse({
      alias: field(values, "alias"),
      capabilityId: field(values, "capabilityId"),
      revision: field(values, "revision"),
    });
    if (!parsed.success) {
      setBindingError(
        "Enter an alias, a tool ID, and an exact revision using letters, numbers, dots, underscores, or hyphens.",
      );
      return;
    }
    const binding = parsed.data;
    setBindingError("");
    setNotice(`Staged ${binding.alias}.`);
    setDraft((previous) =>
      previous.some((item) => item.alias === binding.alias)
        ? previous.map((item) => (item.alias === binding.alias ? binding : item))
        : [...previous, binding],
    );
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked) return;
    const id = snapshot?.virtualServer.id ?? field(new FormData(event.currentTarget), "id");
    const tools = draft.flatMap(({ removed, alias, capabilityId, revision }) =>
      removed ? [] : [{ alias, capabilityId, revision }],
    );
    const publication = { id, tools };
    if (!publicationInput.safeParse(publication).success) {
      setError("Enter a valid publication ID and check each binding.");
      return;
    }
    setError("");
    setNotice("");
    const result = await write.send(() =>
      writeGateway({
        data: snapshot
          ? {
              operation: "replace-publication",
              namespace,
              publication,
              contentTag: snapshot.contentTag,
            }
          : { operation: "create-publication", namespace, publication },
      }),
    );
    if (result?.ok) {
      setNeedsRead(true);
      setNotice(
        snapshot
          ? "Publication replaced. Re-read its current configuration before editing again."
          : "Publication created.",
      );
      if (!snapshot) onCreate?.(id);
    } else if (
      snapshot &&
      result &&
      (result.reason === "conflict" || result.reason === "unavailable")
    ) {
      setNeedsRead(true);
      setNotice(
        result.reason === "conflict"
          ? "The publication changed. This draft was not saved."
          : "Could not confirm whether the replacement was saved.",
      );
    }
  }

  async function reload() {
    if (!snapshot || busy) return;
    const result = await reread.send(() =>
      getManagedPublication({ data: { namespace, publication: snapshot.virtualServer.id } }),
    );
    if (result?.ok) {
      setSnapshot(result.value);
      setDraft(result.value.virtualServer.tools);
      clearBindingForm((version) => version + 1);
      write.reset();
      setBindingError("");
      setError("");
      setNeedsRead(false);
      setNotice("Current complete configuration loaded.");
      heading.current?.focus();
    }
  }

  return (
    <section {...stylex.props(styles.stack)}>
      <h2 ref={heading} tabIndex={-1} {...stylex.props(styles.wrap)}>
        {snapshot?.virtualServer.id ?? "Create publication"}
      </h2>
      <p {...stylex.props(styles.note)}>
        {snapshot
          ? "This is the complete binding list, including aliases this account cannot invoke. Saving replaces every binding at once."
          : "Create a new publication with exact tool revisions. An existing publication will not be overwritten."}
      </p>
      {draft.length === 0 ? (
        <p>No bindings in this draft.</p>
      ) : (
        <ConfigTable
          label="Publication bindings"
          columns={["Alias", "Tool ID", "Revision", "Change"]}
        >
          {draft.map(({ alias, capabilityId, revision, removed }) => (
            <ConfigRow
              key={alias}
              cells={[
                alias,
                capabilityId,
                revision,
                <Button
                  key="remove"
                  label={removed ? `Keep ${alias}` : `Remove ${alias}`}
                  variant="ghost"
                  isDisabled={locked}
                  onClick={() => {
                    setNotice(
                      removed ? `Keeping ${alias}.` : `${alias} will be removed when you save.`,
                    );
                    setDraft((previous) =>
                      previous.map((row) =>
                        row.alias === alias ? { ...row, removed: !removed } : row,
                      ),
                    );
                  }}
                >
                  {removed ? "Undo removal" : "Remove"}
                </Button>,
              ]}
            />
          ))}
        </ConfigTable>
      )}
      <form key={bindingFormVersion} onSubmit={stage} {...stylex.props(styles.form)}>
        <Heading level={3}>Set a binding</Heading>
        <p {...stylex.props(styles.note)}>Enter an existing alias to change its target.</p>
        <Field label="Alias" name="alias" disabled={locked} />
        <section {...stylex.props(styles.pair)}>
          <Field label="Tool ID" name="capabilityId" disabled={locked} />
          <Field label="Exact revision" name="revision" disabled={locked} />
        </section>
        <section {...stylex.props(styles.row)}>
          <Button label="Stage binding" type="submit" isDisabled={locked} />
        </section>
        {bindingError && (
          <p role="alert" {...stylex.props(styles.error)}>
            {bindingError}
          </p>
        )}
      </form>
      <form onSubmit={save} {...stylex.props(styles.form)}>
        {!snapshot && <Field label="Publication ID" name="id" disabled={locked} />}
        <section {...stylex.props(styles.row)}>
          <Button
            label={snapshot ? "Replace publication" : "Create publication"}
            type="submit"
            variant="primary"
            isLoading={write.pending}
            isDisabled={needsRead || reread.pending}
          />
        </section>
        {error && (
          <p role="alert" {...stylex.props(styles.error)}>
            {error}
          </p>
        )}
        {!error &&
          !needsRead &&
          write.result &&
          !write.result.ok &&
          (!snapshot && write.result.reason === "conflict" ? (
            <p role="alert" {...stylex.props(styles.error)}>
              That publication ID already exists. Open it from managed publications to edit it.
            </p>
          ) : (
            <Problem reason={write.result.reason} />
          ))}
      </form>
      <output aria-live="polite">{notice}</output>
      {snapshot && needsRead && (
        <section {...stylex.props(styles.stack)}>
          <p>Re-reading loads the current complete configuration and discards this draft.</p>
          <section {...stylex.props(styles.row)}>
            <Button
              label="Re-read configuration"
              onClick={() => void reload()}
              isLoading={reread.pending}
            />
          </section>
          {reread.result && !reread.result.ok && <Problem reason={reread.result.reason} />}
        </section>
      )}
    </section>
  );
}
