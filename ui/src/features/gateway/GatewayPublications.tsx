import type { ManagedMcpTarget, ToolBinding } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useBlocker } from "@tanstack/react-router";
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, RefObject } from "react";
import type { ApiResult } from "../../server/session.server";
import { getManagedPublication, writeGateway } from "./gateway.functions";
import { bindingInput, gatewaySearch, publicationInput, replacementInput } from "./gateway-input";
import type { GatewayResult, ManagedPublication } from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles, useGatewayAction } from "./gateway-ui";

type Props = { namespace: string; retry: () => void };
type EditorScope = {
  namespace: string;
  subject: string;
  signOutGuardRef: RefObject<(() => boolean) | null>;
};

function confirmDiscard() {
  return window.confirm("Discard unsaved changes to this publication?");
}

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
  subject,
  signOutGuardRef,
  snapshot,
  selectedAlias,
  retry,
}: EditorScope & {
  snapshot: ApiResult<ManagedPublication>;
  selectedAlias?: string;
  retry: () => void;
}) {
  return (
    <section {...stylex.props(styles.stack)}>
      <GatewayLink search={{ namespace, area: "publications" }}>
        All managed publications
      </GatewayLink>
      {snapshot.ok ? (
        <PublicationEditor
          key={JSON.stringify([snapshot.value.virtualServer.id, selectedAlias])}
          namespace={namespace}
          subject={subject}
          signOutGuardRef={signOutGuardRef}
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

type EditorProps = EditorScope &
  (
    | { initial: ManagedPublication; selectedAlias?: string; targets?: never; onCreate?: never }
    | {
        initial?: never;
        selectedAlias?: never;
        targets: ManagedMcpTarget[];
        onCreate: (id: string) => void;
      }
  );

function accessFailure(result?: GatewayResult<unknown>) {
  if (!result || result.ok) return;
  if (
    result.reason === "signed-out" ||
    result.reason === "denied" ||
    result.reason === "namespace-required"
  ) {
    return result.reason;
  }
}

function usePublicationPersistence({ namespace, subject, initial }: EditorProps) {
  const [snapshot, setSnapshot] = useState(initial);
  const write = useGatewayAction<ToolBinding[]>();
  const reread = useGatewayAction<ManagedPublication>();
  const active = useRef(false);
  useLayoutEffect(() => {
    active.current = true;
    return () => {
      active.current = false;
    };
  }, []);

  const busy = write.pending || reread.pending;
  const needsRead =
    !!write.result &&
    (write.result.ok ||
      (!!snapshot &&
        (write.result.reason === "conflict" || write.result.reason === "unavailable")));
  const unavailableAccess =
    accessFailure(write.result) ?? accessFailure(reread.result) ?? accessFailure(snapshot?.targets);

  async function save(publication: { id: string; tools: ToolBinding[] }) {
    const result = await write.send(async () => {
      const result = await writeGateway({
        data: snapshot
          ? {
              operation: "replace-publication",
              namespace,
              subject,
              publication,
              contentTag: snapshot.contentTag,
            }
          : { operation: "create-publication", namespace, subject, publication },
      });
      return result.ok ? { ok: true, value: publication.tools } : result;
    });
    if (active.current) return result;
  }

  async function read(publication: string) {
    const result = await reread.send(() =>
      getManagedPublication({ data: { namespace, subject, publication } }),
    );
    if (!active.current) return;
    if (result?.ok) {
      setSnapshot(result.value);
      write.reset();
    }
    return result;
  }

  return {
    snapshot,
    confirmedTools: write.result?.ok ? write.result.value : snapshot?.virtualServer.tools,
    busy,
    needsRead,
    unavailableAccess,
    write,
    reread,
    save,
    read,
  };
}

export function PublicationEditor(props: EditorProps) {
  const persistence = usePublicationPersistence(props);
  if (persistence.unavailableAccess) return <Problem reason={persistence.unavailableAccess} />;
  return <PublicationDraftEditor {...props} persistence={persistence} />;
}

function usePublicationDraftGuard(
  signOutGuardRef: EditorScope["signOutGuardRef"],
  dirty: boolean,
  namespace: string,
  publication: string | undefined,
  selectedAlias: string | undefined,
) {
  useLayoutEffect(() => {
    signOutGuardRef.current = dirty ? confirmDiscard : null;
    return () => {
      signOutGuardRef.current = null;
    };
  }, [dirty, signOutGuardRef]);

  useEffect(() => {
    function onPageShow(event: PageTransitionEvent) {
      if (!event.persisted || !signOutGuardRef.current) return;
      // A document restored from the back-forward cache already left this editor.
      signOutGuardRef.current = null;
      window.location.reload();
    }
    window.addEventListener("pageshow", onPageShow);
    return () => window.removeEventListener("pageshow", onPageShow);
  }, [signOutGuardRef]);

  const shouldBlockFn = useCallback(
    ({
      current,
      next,
    }: {
      current: { routeId: string; search: unknown };
      next: { routeId: string; search: unknown };
    }) => {
      const confirm = signOutGuardRef.current;
      if (!confirm) return false;
      function matches(location: { routeId: string; search: unknown }) {
        if (location.routeId !== "/gateway") return false;
        const search = gatewaySearch.parse(location.search);
        if (search.namespace !== namespace || search.area !== "publications") return false;
        return publication === undefined
          ? search.create === true
          : !search.create && search.publication === publication && search.tool === selectedAlias;
      }
      return matches(current) && !matches(next) && !confirm();
    },
    [namespace, publication, selectedAlias, signOutGuardRef],
  );
  const enableBeforeUnload = useCallback(() => signOutGuardRef.current !== null, [signOutGuardRef]);
  useBlocker({ shouldBlockFn, enableBeforeUnload });
}

type BindingFields = { alias: string; chosenKey: string | null };

function bindingFields(alias: string, binding?: ToolBinding): BindingFields {
  return { alias, chosenKey: binding?.revision ? targetKey(binding) : null };
}

function bindingChanges(draft: DraftBinding[], saved: ReadonlyMap<string, ToolBinding>) {
  let count = 0;
  for (const binding of draft) {
    if (binding.removed) continue;
    count++;
    const previous = saved.get(binding.alias);
    if (previous?.capabilityId !== binding.capabilityId || previous.revision !== binding.revision) {
      return true;
    }
  }
  return count !== saved.size;
}

function PublicationDraftEditor({
  namespace,
  selectedAlias,
  targets,
  onCreate,
  signOutGuardRef,
  persistence,
}: EditorProps & { persistence: ReturnType<typeof usePublicationPersistence> }) {
  const { snapshot, confirmedTools, busy, needsRead, write, reread } = persistence;
  const [draft, setDraft] = useState<DraftBinding[]>(snapshot?.virtualServer.tools ?? []);
  const [error, setError] = useState("");
  const [bindingError, setBindingError] = useState("");
  const [binding, setBinding] = useState(() =>
    bindingFields(
      selectedAlias ?? "",
      snapshot?.virtualServer.tools.find((row) => row.alias === selectedAlias),
    ),
  );
  const [bindingBase, setBindingBase] = useState(binding);
  const [id, setId] = useState("");
  const [notice, setNotice] = useState("");
  const heading = useRef<HTMLHeadingElement>(null);
  const bindingHeading = useRef<HTMLHeadingElement>(null);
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
  const { alias, chosenKey } = binding;
  const chosen = chosenKey ? byTarget.get(chosenKey) : undefined;
  const savedBindings = useMemo(
    () => new Map(confirmedTools?.map((row) => [row.alias, row])),
    [confirmedTools],
  );
  const bindingDirty = alias !== bindingBase.alias || chosenKey !== bindingBase.chosenKey;
  const dirty =
    bindingDirty ||
    (!snapshot && !write.result?.ok && id !== "") ||
    bindingChanges(draft, savedBindings);
  usePublicationDraftGuard(
    signOutGuardRef,
    dirty,
    namespace,
    snapshot?.virtualServer.id,
    selectedAlias,
  );

  function loadBinding(fields: BindingFields) {
    setBinding(fields);
    setBindingBase(fields);
    setBindingError("");
  }

  function editBinding(row: ToolBinding) {
    if (bindingDirty && !window.confirm("Discard unstaged changes to the binding fields?")) return;
    loadBinding(bindingFields(row.alias, row));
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
    const staged = parsed.data;
    loadBinding(bindingFields(staged.alias, staged));
    setNotice(`Staged ${staged.alias}.`);
    setDraft((previous) =>
      previous.some((item) => item.alias === staged.alias)
        ? previous.map((item) => (item.alias === staged.alias ? staged : item))
        : [...previous, staged],
    );
  }

  async function save(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (locked) return;
    const tools = draft.flatMap(({ removed, alias, capabilityId, revision }) =>
      removed ? [] : [{ alias, capabilityId, revision }],
    );
    const parsed = (snapshot ? replacementInput : publicationInput).safeParse({
      id: snapshot?.virtualServer.id ?? id.trim(),
      tools,
    });
    if (!parsed.success) {
      setError("Enter a valid publication ID and check each binding.");
      return;
    }
    if (
      bindingDirty &&
      !window.confirm("Save the staged bindings and discard the unstaged changes?")
    ) {
      return;
    }
    setError("");
    setNotice("");
    const result = await persistence.save(parsed.data);
    if (result?.ok) {
      if (bindingDirty) loadBinding(bindingBase);
      setNotice(
        snapshot
          ? "Publication replaced. Re-read its current configuration before editing again."
          : "Publication created.",
      );
      if (!snapshot) onCreate?.(parsed.data.id);
    } else if (
      snapshot &&
      result &&
      (result.reason === "conflict" || result.reason === "unavailable")
    ) {
      setNotice(
        result.reason === "conflict"
          ? "The publication changed. This draft was not saved."
          : "Could not confirm whether the replacement was saved.",
      );
    }
  }

  async function reload() {
    if (!snapshot || busy || (dirty && !confirmDiscard())) return;
    const result = await persistence.read(snapshot.virtualServer.id);
    if (result?.ok) {
      setDraft(result.value.virtualServer.tools);
      const selection =
        result.value.virtualServer.tools.find((row) => row.alias === bindingBase.alias) ??
        result.value.virtualServer.tools.find((row) => row.alias === selectedAlias);
      loadBinding(bindingFields(selection?.alias ?? selectedAlias ?? "", selection));
      setError("");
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
        <TextInput
          label="Alias"
          value={alias}
          onChange={(next) => setBinding((previous) => ({ ...previous, alias: next }))}
          isRequired
          isDisabled={locked}
        />
        {targetResult && !targetResult.ok ? (
          <Problem reason={targetResult.reason} />
        ) : choices.length ? (
          <Selector
            label="Binding target"
            hasClear
            options={choices}
            value={chosenKey}
            onChange={(next) => setBinding((previous) => ({ ...previous, chosenKey: next }))}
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
        {!snapshot && (
          <TextInput
            label="Publication ID"
            value={id}
            onChange={setId}
            isRequired
            isDisabled={locked}
          />
        )}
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
          <p>Re-reading loads the current complete configuration.</p>
          <section {...stylex.props(styles.row)}>
            <Button
              label="Re-read configuration"
              onClick={() => void reload()}
              isLoading={reread.pending}
              isDisabled={write.pending}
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
