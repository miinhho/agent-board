import type { ManagedMcpTarget, ToolBinding } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useMemo, useRef, useState } from "react";
import type { FormEvent } from "react";
import type { ApiResult } from "../../server/session.server";
import { Field, field } from "./GatewayConfiguration";
import { getManagedPublication, writeGateway } from "./gateway.functions";
import { bindingInput, publicationInput, replacementInput } from "./gateway-input";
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
  selectedAlias,
  retry,
}: Props & { snapshot: ApiResult<ManagedPublication>; selectedAlias?: string }) {
  return (
    <section {...stylex.props(styles.stack)}>
      <GatewayLink search={{ namespace, area: "publications" }}>
        All managed publications
      </GatewayLink>
      {snapshot.ok ? (
        <PublicationEditor
          key={JSON.stringify([snapshot.value.virtualServer.id, selectedAlias])}
          namespace={namespace}
          initial={snapshot.value}
          selectedAlias={selectedAlias}
        />
      ) : (
        <Problem reason={snapshot.reason} retry={retry} />
      )}
    </section>
  );
}

type DraftBinding = ToolBinding & { removed?: boolean };

function targetKey({ capabilityId, revision }: Pick<ToolBinding, "capabilityId" | "revision">) {
  return `${capabilityId}/${revision}`;
}

function targetName({ target }: ManagedMcpTarget) {
  return target.kind === "command"
    ? `Command ${target.id} / ${target.revision}`
    : `MCP upstream ${target.upstreamId} / ${target.tool}`;
}

type EditorProps = { namespace: string } & (
  | { initial: ManagedPublication; selectedAlias?: string; targets?: never; onCreate?: never }
  | {
      initial?: never;
      selectedAlias?: never;
      targets: ManagedMcpTarget[];
      onCreate: (id: string) => void;
    }
);

export function PublicationEditor({
  namespace,
  initial,
  selectedAlias,
  targets,
  onCreate,
}: EditorProps) {
  const [snapshot, setSnapshot] = useState(initial);
  const [draft, setDraft] = useState<DraftBinding[]>(initial?.virtualServer.tools ?? []);
  const [error, setError] = useState("");
  const [bindingError, setBindingError] = useState("");
  const [alias, setAlias] = useState(selectedAlias ?? "");
  const [chosenKey, setChosenKey] = useState(() => {
    const selected = initial?.virtualServer.tools.find(
      (binding) => binding.alias === selectedAlias,
    );
    return selected?.revision ? targetKey(selected) : null;
  });
  const [notice, setNotice] = useState("");
  const [needsRead, setNeedsRead] = useState(false);
  const heading = useRef<HTMLHeadingElement>(null);
  const bindingHeading = useRef<HTMLHeadingElement>(null);
  const write = useGatewayAction<null>();
  const reread = useGatewayAction<ManagedPublication>();
  const busy = write.pending || reread.pending;
  const locked = busy || needsRead;
  const targetResult = snapshot?.targets;
  const metadata = targets ?? (targetResult?.ok ? targetResult.value : undefined);
  const { byTarget, choices } = useMemo(() => {
    const byTarget = new Map<string, ManagedMcpTarget>();
    const choices: Array<{ value: string; label: string; description: string }> = [];
    for (const entry of metadata ?? []) {
      const key = targetKey(entry);
      byTarget.set(key, entry);
      if (entry.revision) {
        choices.push({
          value: key,
          label: `${entry.capabilityId} / ${entry.revision}`,
          description: targetName(entry),
        });
      }
    }
    return { byTarget, choices };
  }, [metadata]);
  const chosen = chosenKey ? byTarget.get(chosenKey) : undefined;
  const savedBindings = useMemo(
    () => new Map(snapshot?.virtualServer.tools.map((binding) => [binding.alias, binding])),
    [snapshot],
  );

  function editBinding(binding: ToolBinding) {
    setAlias(binding.alias);
    setChosenKey(binding.revision ? targetKey(binding) : null);
    setBindingError("");
    bindingHeading.current?.focus();
  }

  function toggleRemoval({ alias, removed }: DraftBinding) {
    setNotice(removed ? `Keeping ${alias}.` : `${alias} will be removed when you save.`);
    setDraft((previous) =>
      previous.map((row) => (row.alias === alias ? { ...row, removed: !removed } : row)),
    );
  }

  function stage(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked || !chosen) return;
    const parsed = bindingInput.safeParse({
      alias: alias.trim(),
      capabilityId: chosen.capabilityId,
      revision: chosen.revision,
    });
    if (!parsed.success) {
      setBindingError(
        "Enter a valid tool alias using letters, numbers, dots, underscores, or hyphens.",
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
    if (!(snapshot ? replacementInput : publicationInput).safeParse(publication).success) {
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
      const selected = result.value.virtualServer.tools.find((binding) => binding.alias === alias);
      setChosenKey(selected?.revision ? targetKey(selected) : null);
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
      {snapshot && !needsRead && (
        <GatewayLink search={{ namespace, area: "mcp", publication: snapshot.virtualServer.id }}>
          Inspect live endpoint
        </GatewayLink>
      )}
      <p {...stylex.props(styles.note)}>
        {snapshot
          ? "This is the complete binding list, including aliases this account cannot invoke. Saving replaces every binding at once."
          : "Create a new publication with exact tool revisions. An existing publication will not be overwritten."}
      </p>
      <PublicationBindings
        bindings={draft}
        editingAlias={alias}
        targets={byTarget}
        savedBindings={savedBindings}
        locked={locked}
        liveSearch={
          snapshot && !needsRead ? { namespace, publication: snapshot.virtualServer.id } : undefined
        }
        onEdit={editBinding}
        onToggleRemoval={toggleRemoval}
      />
      <form aria-label="Set a binding" onSubmit={stage} {...stylex.props(styles.form)}>
        <h3 ref={bindingHeading} tabIndex={-1}>
          Set a binding
        </h3>
        <TextInput label="Alias" value={alias} onChange={setAlias} isRequired isDisabled={locked} />
        {targetResult && !targetResult.ok ? (
          <Problem reason={targetResult.reason} />
        ) : choices.length ? (
          <Selector
            label="Binding target"
            hasClear
            options={choices}
            value={chosenKey}
            onChange={setChosenKey}
            isDisabled={locked}
            width="100%"
          />
        ) : (
          <p>No versioned tool targets are registered.</p>
        )}
        {chosen && <p {...stylex.props(styles.note)}>Selected target: {targetName(chosen)}</p>}
        <section {...stylex.props(styles.row)}>
          <Button label="Stage binding" type="submit" isDisabled={locked || !chosen} />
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
      {snapshot && (needsRead || (targetResult && !targetResult.ok)) && (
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

function PublicationBindings({
  bindings,
  editingAlias,
  targets,
  savedBindings,
  locked,
  liveSearch,
  onEdit,
  onToggleRemoval,
}: {
  bindings: DraftBinding[];
  editingAlias: string;
  targets: ReadonlyMap<string, ManagedMcpTarget>;
  savedBindings: ReadonlyMap<string, ToolBinding>;
  locked: boolean;
  liveSearch?: { namespace: string; publication: string };
  onEdit: (binding: ToolBinding) => void;
  onToggleRemoval: (binding: DraftBinding) => void;
}) {
  if (!bindings.length) return <p>No bindings in this draft.</p>;
  return (
    <ul aria-label="Publication bindings" {...stylex.props(styles.list)}>
      {bindings.map((binding) => {
        const { alias, capabilityId, revision, removed } = binding;
        const target = targets.get(targetKey(binding));
        const saved = savedBindings.get(alias);
        const editing = alias === editingAlias;
        const canInspect =
          liveSearch &&
          !removed &&
          saved?.capabilityId === capabilityId &&
          saved.revision === revision;
        return (
          <li
            key={alias}
            {...stylex.props(styles.item, styles.binding, editing && styles.editingBinding)}
          >
            <div>
              <strong>{alias}</strong>
              {editing && <p {...stylex.props(styles.note)}>Editing</p>}
            </div>
            <div>
              <span>
                <code>{capabilityId}</code>
                {" / "}
                <span>{revision || "Unversioned"}</span>
              </span>
              <p {...stylex.props(styles.note)}>
                {target ? targetName(target) : "Target not available"}
              </p>
            </div>
            <div {...stylex.props(styles.row)}>
              <Button
                label={`Edit ${alias}`}
                variant="ghost"
                isDisabled={locked}
                onClick={() => onEdit(binding)}
              >
                Edit
              </Button>
              <Button
                label={removed ? `Keep ${alias}` : `Remove ${alias}`}
                variant="ghost"
                isDisabled={locked}
                onClick={() => onToggleRemoval(binding)}
              >
                {removed ? "Undo removal" : "Remove"}
              </Button>
              {canInspect && (
                <GatewayLink search={{ ...liveSearch, area: "mcp", tool: alias }}>
                  Check live alias
                </GatewayLink>
              )}
            </div>
          </li>
        );
      })}
    </ul>
  );
}
