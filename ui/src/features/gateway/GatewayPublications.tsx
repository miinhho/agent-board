import type { ManagedMcpTarget, ToolBinding } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Heading } from "@astryxdesign/core/Heading";
import { Selector } from "@astryxdesign/core/Selector";
import { TextInput } from "@astryxdesign/core/TextInput";
import * as stylex from "@stylexjs/stylex";
import { useBlocker, useRouter } from "@tanstack/react-router";
import { useEffect, useLayoutEffect, useMemo, useRef, useState } from "react";
import type { Dispatch, FormEvent, RefObject, SetStateAction } from "react";
import type { ApiResult } from "../../server/session.server";
import { ConfiguredGrantsLink, grantSourceHeading } from "./GatewayConfiguredGrants";
import { followedUpstreamBinding } from "./GatewayUpstreamUses";
import { getManagedPublication, writeGateway } from "./gateway.functions";
import { bindingInput, gatewaySearch, publicationInput, replacementInput } from "./gateway-input";
import type { GatewaySearch } from "./gateway-input";
import type {
  GatewayFailure,
  GatewayResult,
  GatewayView,
  ManagedPublication,
} from "./gateway-types";
import { GatewayLink, Problem, gatewayStyles as styles } from "./gateway-ui";

type Props = { namespace: string; retry: () => void };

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

type DraftBinding = ToolBinding & { removed?: boolean };

function targetKey({ capabilityId, revision }: Pick<ToolBinding, "capabilityId" | "revision">) {
  return `${capabilityId}/${revision}`;
}

function targetName({ target }: ManagedMcpTarget) {
  return target.kind === "command"
    ? `Command ${target.id} / ${target.revision}`
    : `MCP upstream ${target.upstreamId} / ${target.tool}`;
}

type PublicationSource = GatewayResult<
  { snapshot: ManagedPublication } | { targets: ManagedMcpTarget[] }
>;

type BindingFields = { alias: string; chosenKey: string | null };
type EditorState = {
  snapshot?: ManagedPublication;
  draft: DraftBinding[];
  binding: BindingFields;
  bindingBase: BindingFields;
  id: string;
  pending?: "save" | "read";
  writeResult?: GatewayResult<ToolBinding[]>;
  readResult?: GatewayResult<ManagedPublication>;
};
type EditorIdentity = { key: string; subject: string };
type EditorSession = { identity: EditorIdentity } & (
  | { state: EditorState; lost?: never }
  | { state?: never; lost: GatewayFailure }
);

function editorKey(search: GatewaySearch) {
  if (search.area === "publications" && search.namespace && (search.create || search.publication)) {
    return JSON.stringify([
      search.namespace,
      search.create ? undefined : search.publication,
      search.create ? undefined : search.tool,
    ]);
  }
}

function openEditor(source: Extract<PublicationSource, { ok: true }>, search: GatewaySearch) {
  const snapshot = "snapshot" in source.value ? source.value.snapshot : undefined;
  const draft = snapshot?.virtualServer.tools ?? [];
  const saved = draft.find((row) => row.alias === search.tool);
  const alias = saved ? saved.alias : followedUpstreamBinding(search) ? "" : (search.tool ?? "");
  const binding = bindingFields(alias, saved);
  return { snapshot, draft, binding, bindingBase: binding, id: "" };
}

async function request<T>(send: () => Promise<GatewayResult<T>>): Promise<GatewayResult<T>> {
  try {
    return await send();
  } catch {
    return { ok: false, reason: "unavailable" };
  }
}

function publicationSource(result: ApiResult<GatewayView>): PublicationSource | undefined {
  if (!result.ok) return result;
  switch (result.value.area) {
    case "publication": {
      const { snapshot } = result.value;
      if (!snapshot.ok) return snapshot;
      const lost = accessFailure(snapshot.value.targets);
      return lost ? { ok: false, reason: lost } : { ok: true, value: { snapshot: snapshot.value } };
    }
    case "create-publication": {
      const { targets } = result.value;
      return targets.ok ? { ok: true, value: { targets: targets.value } } : targets;
    }
    case "blocked":
      return result.value.access;
  }
}

function accessFailure(result: GatewayResult<unknown>) {
  if (result.ok) return;
  if (
    result.reason === "signed-out" ||
    result.reason === "denied" ||
    result.reason === "namespace-required"
  ) {
    return result.reason;
  }
}

export function usePublicationEditor({
  search,
  subject,
  result,
  retry,
  signOut,
  onCreate,
}: {
  search: GatewaySearch;
  subject?: string;
  result: ApiResult<GatewayView>;
  retry: () => void;
  signOut: { pending: boolean; quarantined: boolean; isBlocked: () => boolean };
  onCreate: (publication: string) => void;
}) {
  const key = editorKey(search);
  const source = publicationSource(result);
  const follow = followedUpstreamBinding(search);
  const [session, setSession] = useState<EditorSession | null>(null);
  let current = session;
  // An unavailable loader does not decide admission; keep state without rendering the editor.
  if (
    !key ||
    !source ||
    (!source.ok && source.reason !== "unavailable") ||
    session?.identity.key !== key ||
    (subject !== undefined && subject !== session?.identity.subject)
  ) {
    current =
      key && subject && source?.ok
        ? { identity: { key, subject }, state: openEditor(source, search) }
        : null;
  }
  if (current !== session) setSession(current);

  const state = current?.state;

  const { snapshot, binding, bindingBase, id, writeResult } = state ?? {};
  const savedTraceBinding =
    follow && snapshot?.virtualServer.tools.find((row) => row.alias === follow.focus.alias);
  const traceRemoved = !!follow && !!snapshot && !savedTraceBinding;
  const confirmedTools = writeResult?.ok ? writeResult.value : snapshot?.virtualServer.tools;
  const savedBindings = useMemo(
    () => new Map(confirmedTools?.map((row) => [row.alias, row])),
    [confirmedTools],
  );
  const bindingDirty =
    binding?.alias !== bindingBase?.alias || binding?.chosenKey !== bindingBase?.chosenKey;
  const dirty =
    !!state &&
    (bindingDirty ||
      (!snapshot && !writeResult?.ok && !!id) ||
      bindingChanges(state.draft, savedBindings));
  const admitted = !!source?.ok && !!state && !traceRemoved;
  const departure = usePublicationDeparture(key, dirty);
  const persistence = usePublicationPersistence({
    current,
    admitted: admitted && !signOut.quarantined,
    setSession,
    search,
    isLeaving: () => signOut.isBlocked() || departure.isLeaving(),
    onCreate,
  });

  const lost = current?.lost;
  const problem = lost ?? (source && !source.ok ? source.reason : undefined);
  const sourceMissing = problem === "not-found" && result.ok && result.value.access.ok;
  const editor =
    follow &&
    (sourceMissing || (!problem && source?.ok && traceRemoved)) &&
    !signOut.quarantined ? (
      <section {...stylex.props(styles.stack)}>
        <Heading level={2} id={grantSourceHeading} tabIndex={-1}>
          Saved binding no longer exists
        </Heading>
        <GatewayLink search={follow.returnSearch}>Return to uses for {follow.upstream}</GatewayLink>
        {!sourceMissing && (
          <GatewayLink
            search={{
              namespace: search.namespace,
              area: "publications",
              publication: search.publication,
            }}
          >
            Open publication
          </GatewayLink>
        )}
      </section>
    ) : problem ? (
      <Problem reason={problem} retry={problem === "unavailable" ? retry : undefined} />
    ) : signOut.quarantined ? (
      <output>Checking publication access…</output>
    ) : source?.ok && state && search.namespace ? (
      <>
        {follow && (
          <section aria-label="Upstream relationship" {...stylex.props(styles.stack)}>
            <GatewayLink search={follow.returnSearch}>
              Return to uses for {follow.upstream}
            </GatewayLink>
            {savedTraceBinding &&
              (savedTraceBinding.capabilityId !== follow.focus.capability ||
                savedTraceBinding.revision !== follow.focus.revision) && (
                <output>
                  This saved binding changed. It now points to {savedTraceBinding.capabilityId} /{" "}
                  {savedTraceBinding.revision || "Unversioned"}.
                </output>
              )}
          </section>
        )}
        <PublicationDraftEditor
          key={key}
          namespace={search.namespace}
          traceOrigin={search.traceOrigin}
          state={state}
          targets={"targets" in source.value ? source.value.targets : undefined}
          departurePending={signOut.pending || departure.pending}
          canEdit={persistence.canEdit}
          needsRead={persistence.needsRead}
          dirty={dirty}
          bindingDirty={bindingDirty}
          savedBindings={savedBindings}
          update={persistence.update}
          save={persistence.save}
          read={persistence.read}
        />
      </>
    ) : null;
  return {
    editor,
    confirmDiscard: departure.confirmDiscard,
  };
}

function usePublicationPersistence({
  current,
  admitted,
  setSession,
  search,
  isLeaving,
  onCreate,
}: {
  current: EditorSession | null;
  admitted: boolean;
  setSession: Dispatch<SetStateAction<EditorSession | null>>;
  search: GatewaySearch;
  isLeaving: () => boolean;
  onCreate: (publication: string) => void;
}) {
  const identity = current?.identity;
  const { snapshot, bindingBase, writeResult } = current?.state ?? {};
  const liveIdentityRef = useRef<EditorIdentity | undefined>(undefined);
  useLayoutEffect(() => {
    liveIdentityRef.current = admitted ? identity : undefined;
    return () => {
      liveIdentityRef.current = undefined;
    };
  }, [admitted, identity]);
  const pendingIdentityRef = useRef<EditorIdentity | undefined>(undefined);

  const needsRead =
    !!writeResult &&
    (writeResult.ok ||
      (!!snapshot && (writeResult.reason === "conflict" || writeResult.reason === "unavailable")));

  function update(patch: Partial<EditorState>) {
    setSession((previous) =>
      previous?.identity === identity && previous?.state
        ? { identity: previous.identity, state: { ...previous.state, ...patch } }
        : previous,
    );
  }

  function canEdit() {
    return (
      !!identity &&
      liveIdentityRef.current === identity &&
      pendingIdentityRef.current !== identity &&
      !isLeaving()
    );
  }

  function finish(result: GatewayResult<unknown>, patch: Partial<EditorState>) {
    if (pendingIdentityRef.current === identity) pendingIdentityRef.current = undefined;
    const lost = accessFailure(result);
    if (lost) {
      setSession((previous) =>
        identity && previous?.identity === identity ? { identity, lost } : previous,
      );
    } else {
      update({ ...patch, pending: undefined });
    }
  }

  async function save(publication: { id: string; tools: ToolBinding[] }) {
    if (!identity || !search.namespace || !canEdit() || needsRead) return;
    const namespace = search.namespace;
    pendingIdentityRef.current = identity;
    update({ pending: "save", writeResult: undefined, readResult: undefined });
    const result = await request(async () => {
      const result = await writeGateway({
        data: snapshot
          ? {
              operation: "replace-publication",
              namespace,
              subject: identity.subject,
              publication,
              contentTag: snapshot.contentTag,
            }
          : { operation: "create-publication", namespace, subject: identity.subject, publication },
      });
      return result.ok ? { ok: true, value: publication.tools } : result;
    });
    finish(result, {
      writeResult: result,
      ...(result.ok && bindingBase ? { binding: bindingBase } : {}),
    });
    if (!snapshot && result.ok && canEdit()) onCreate(publication.id);
  }

  async function read() {
    if (!identity || !search.namespace || !snapshot || !canEdit()) return;
    const namespace = search.namespace;
    const publication = snapshot.virtualServer.id;
    pendingIdentityRef.current = identity;
    update({ pending: "read", readResult: undefined });
    const result = await request(() =>
      getManagedPublication({ data: { namespace, subject: identity.subject, publication } }),
    );
    const failure = result.ok ? accessFailure(result.value.targets) : undefined;
    if (failure) {
      finish({ ok: false, reason: failure }, {});
      return;
    }
    if (result.ok) {
      const { value } = result;
      const nextDraft = value.virtualServer.tools;
      const selection =
        nextDraft.find((row) => row.alias === bindingBase?.alias) ??
        nextDraft.find((row) => row.alias === search.tool);
      const alias =
        selection?.alias ?? (followedUpstreamBinding(search) ? "" : (search.tool ?? ""));
      const fields = bindingFields(alias, selection);
      finish(result, {
        snapshot: value,
        draft: nextDraft,
        binding: fields,
        bindingBase: fields,
        writeResult: undefined,
        readResult: result,
      });
    } else {
      finish(result, { readResult: result });
    }
    return result;
  }

  return { update, canEdit, needsRead, save, read };
}

function usePublicationDeparture(key: string | undefined, dirty: boolean) {
  const router = useRouter();
  const dirtyRef = useRef(false);
  const navigatingRef = useRef(false);
  const [navigating, setNavigating] = useState(false);
  useLayoutEffect(() => {
    dirtyRef.current = dirty;
    return () => {
      dirtyRef.current = false;
    };
  }, [dirty]);
  useEffect(
    () =>
      router.subscribe("onResolved", () => {
        if (!navigatingRef.current) return;
        navigatingRef.current = false;
        setNavigating(false);
      }),
    [router],
  );
  useEffect(() => {
    if (!dirty) return;
    function onPageShow(event: PageTransitionEvent) {
      if (!event.persisted) return;
      // The document already left this editor; do not restore its draft from the browser cache.
      dirtyRef.current = false;
      window.location.reload();
    }
    window.addEventListener("pageshow", onPageShow);
    return () => window.removeEventListener("pageshow", onPageShow);
  }, [dirty]);

  useBlocker({
    disabled: key === undefined,
    enableBeforeUnload: () => dirtyRef.current,
    shouldBlockFn: ({ current, next }) => {
      if (
        current.routeId !== "/gateway" ||
        editorKey(gatewaySearch.parse(current.search)) !== key
      ) {
        return false;
      }
      if (next.routeId === "/gateway" && editorKey(gatewaySearch.parse(next.search)) === key) {
        return false;
      }
      if (dirtyRef.current && !confirmDiscard()) return true;
      navigatingRef.current = true;
      setNavigating(true);
      return false;
    },
  });

  return {
    pending: navigating,
    isLeaving: () => navigatingRef.current,
    confirmDiscard: () => !dirtyRef.current || confirmDiscard(),
  };
}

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

function persistenceNotice({ snapshot, writeResult, readResult }: EditorState) {
  if (writeResult?.ok) {
    return snapshot
      ? "Publication replaced. Re-read its current configuration before editing again."
      : "Publication created.";
  }
  if (snapshot && writeResult?.reason === "conflict") {
    return "The publication changed. This draft was not saved.";
  }
  if (snapshot && writeResult?.reason === "unavailable") {
    return "Could not confirm whether the replacement was saved.";
  }
  return readResult?.ok ? "Current complete configuration loaded." : "";
}

function PublicationWriteProblem({
  result,
  creating,
}: {
  result?: GatewayResult<ToolBinding[]>;
  creating: boolean;
}) {
  if (!result || result.ok) return null;
  if (!creating || result.reason !== "conflict") return <Problem reason={result.reason} />;
  return (
    <p role="alert" {...stylex.props(styles.error)}>
      That publication ID already exists. Open it from managed publications to edit it.
    </p>
  );
}

type TargetChoice = { value: string; label: string; description: string };

function PublicationBindingForm({
  headingRef,
  binding,
  choices,
  chosen,
  targetResult,
  locked,
  error,
  onChange,
  onStage,
}: {
  headingRef: RefObject<HTMLHeadingElement | null>;
  binding: BindingFields;
  choices: TargetChoice[];
  chosen?: ManagedMcpTarget;
  targetResult?: ApiResult<ManagedMcpTarget[]>;
  locked: boolean;
  error: string;
  onChange: (binding: BindingFields) => void;
  onStage: (event: FormEvent<HTMLFormElement>) => void;
}) {
  return (
    <form aria-label="Set a binding" onSubmit={onStage} {...stylex.props(styles.form)}>
      <h3 ref={headingRef} tabIndex={-1}>
        Set a binding
      </h3>
      <TextInput
        label="Alias"
        value={binding.alias}
        onChange={(alias) => onChange({ ...binding, alias })}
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
          value={binding.chosenKey}
          onChange={(chosenKey) => onChange({ ...binding, chosenKey })}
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
      {error && (
        <p role="alert" {...stylex.props(styles.error)}>
          {error}
        </p>
      )}
    </form>
  );
}

function usePublicationBindings({
  draft,
  binding,
  bindingDirty,
  targetResult,
  targets,
  canChangeDraft,
  update,
  setNotice,
}: {
  draft: DraftBinding[];
  binding: BindingFields;
  bindingDirty: boolean;
  targetResult?: ApiResult<ManagedMcpTarget[]>;
  targets?: ManagedMcpTarget[];
  canChangeDraft: () => boolean;
  update: (patch: Partial<EditorState>) => void;
  setNotice: (message: string) => void;
}) {
  const [bindingError, setBindingError] = useState("");
  const bindingHeading = useRef<HTMLHeadingElement>(null);
  const metadata = targets ?? (targetResult?.ok ? targetResult.value : undefined);
  const { byTarget, choices } = useMemo(() => {
    const byTarget = new Map<string, ManagedMcpTarget>();
    const choices: TargetChoice[] = [];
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

  function editBinding(row: ToolBinding) {
    if (!canChangeDraft()) return;
    if (bindingDirty && !window.confirm("Discard unstaged changes to the binding fields?")) return;
    const fields = bindingFields(row.alias, row);
    update({ binding: fields, bindingBase: fields });
    setBindingError("");
    bindingHeading.current?.focus();
  }

  function toggleRemoval({ alias, removed }: DraftBinding) {
    if (!canChangeDraft()) return;
    setNotice(removed ? `Keeping ${alias}.` : `${alias} will be removed when you save.`);
    update({
      draft: draft.map((row) => (row.alias === alias ? { ...row, removed: !removed } : row)),
    });
  }

  function stage(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canChangeDraft() || !chosen) return;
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
    const fields = bindingFields(staged.alias, staged);
    setBindingError("");
    setNotice(`Staged ${staged.alias}.`);
    update({
      binding: fields,
      bindingBase: fields,
      draft: draft.some((item) => item.alias === staged.alias)
        ? draft.map((item) => (item.alias === staged.alias ? staged : item))
        : [...draft, staged],
    });
  }

  return {
    bindingError,
    setBindingError,
    bindingHeading,
    byTarget,
    choices,
    chosen,
    editBinding,
    toggleRemoval,
    stage,
  };
}

function PublicationDraftEditor({
  namespace,
  traceOrigin,
  state,
  targets,
  departurePending,
  canEdit,
  needsRead,
  dirty,
  bindingDirty,
  savedBindings,
  update,
  save,
  read,
}: {
  namespace: string;
  traceOrigin?: GatewaySearch["traceOrigin"];
  state: EditorState;
  targets?: ManagedMcpTarget[];
  departurePending: boolean;
  canEdit: () => boolean;
  needsRead: boolean;
  dirty: boolean;
  bindingDirty: boolean;
  savedBindings: ReadonlyMap<string, ToolBinding>;
  update: (patch: Partial<EditorState>) => void;
  save: (publication: { id: string; tools: ToolBinding[] }) => Promise<void>;
  read: () => Promise<GatewayResult<ManagedPublication> | undefined>;
}) {
  const { snapshot, draft, binding, id, pending } = state;
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const heading = useRef<HTMLHeadingElement>(null);
  const locked = departurePending || !!pending || needsRead;
  const targetResult = snapshot?.targets;
  function canChangeDraft() {
    return !locked && canEdit();
  }

  const {
    bindingError,
    setBindingError,
    bindingHeading,
    byTarget,
    choices,
    chosen,
    editBinding,
    toggleRemoval,
    stage,
  } = usePublicationBindings({
    draft,
    binding,
    bindingDirty,
    targetResult,
    targets,
    canChangeDraft,
    update,
    setNotice,
  });

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    if (!canChangeDraft()) return;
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
    void save(parsed.data);
  }

  async function reload() {
    if (!snapshot || departurePending || pending || !canEdit() || (dirty && !confirmDiscard()))
      return;
    const result = await read();
    if (result?.ok) {
      setBindingError("");
      setError("");
      setNotice("");
      heading.current?.focus();
    }
  }

  return (
    <section {...stylex.props(styles.stack)}>
      <h2 ref={heading} id={grantSourceHeading} tabIndex={-1} {...stylex.props(styles.wrap)}>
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
        editingAlias={binding.alias}
        targets={byTarget}
        savedBindings={savedBindings}
        locked={locked}
        liveSearch={
          snapshot && !needsRead ? { namespace, publication: snapshot.virtualServer.id } : undefined
        }
        traceOrigin={traceOrigin}
        onEdit={editBinding}
        onToggleRemoval={toggleRemoval}
      />
      <PublicationBindingForm
        headingRef={bindingHeading}
        binding={binding}
        choices={choices}
        chosen={chosen}
        targetResult={targetResult}
        locked={locked}
        error={bindingError}
        onChange={(fields) => {
          if (canChangeDraft()) update({ binding: fields });
        }}
        onStage={stage}
      />
      <PublicationPersistenceControls
        state={state}
        locked={locked}
        needsRead={needsRead}
        departurePending={departurePending}
        notice={notice}
        error={error}
        onIdChange={(next) => {
          if (canChangeDraft()) update({ id: next });
        }}
        onSubmit={submit}
        onRead={() => void reload()}
      />
    </section>
  );
}

function PublicationPersistenceControls({
  state,
  locked,
  needsRead,
  departurePending,
  notice,
  error,
  onIdChange,
  onSubmit,
  onRead,
}: {
  state: EditorState;
  locked: boolean;
  needsRead: boolean;
  departurePending: boolean;
  notice: string;
  error: string;
  onIdChange: (id: string) => void;
  onSubmit: (event: FormEvent<HTMLFormElement>) => void;
  onRead: () => void;
}) {
  const { snapshot, id, pending, writeResult, readResult } = state;
  const targetResult = snapshot?.targets;
  return (
    <>
      <form onSubmit={onSubmit} {...stylex.props(styles.form)}>
        {!snapshot && (
          <TextInput
            label="Publication ID"
            value={id}
            onChange={onIdChange}
            isRequired
            isDisabled={locked}
          />
        )}
        <section {...stylex.props(styles.row)}>
          <Button
            label={snapshot ? "Replace publication" : "Create publication"}
            type="submit"
            variant="primary"
            isLoading={pending === "save"}
            isDisabled={locked}
          />
        </section>
        {error && (
          <p role="alert" {...stylex.props(styles.error)}>
            {error}
          </p>
        )}
        {!error && !needsRead && (
          <PublicationWriteProblem creating={!snapshot} result={writeResult} />
        )}
      </form>
      <output aria-live="polite">{notice || persistenceNotice(state)}</output>
      {snapshot && (needsRead || (targetResult && !targetResult.ok)) && (
        <section {...stylex.props(styles.stack)}>
          <p>Re-reading loads the current complete configuration.</p>
          <section {...stylex.props(styles.row)}>
            <Button
              label="Re-read configuration"
              onClick={onRead}
              isLoading={pending === "read"}
              isDisabled={departurePending || !!pending}
            />
          </section>
          {readResult && !readResult.ok && <Problem reason={readResult.reason} />}
        </section>
      )}
    </>
  );
}

function PublicationBindings({
  bindings,
  editingAlias,
  targets,
  savedBindings,
  locked,
  liveSearch,
  traceOrigin,
  onEdit,
  onToggleRemoval,
}: {
  bindings: DraftBinding[];
  editingAlias: string;
  targets: ReadonlyMap<string, ManagedMcpTarget>;
  savedBindings: ReadonlyMap<string, ToolBinding>;
  locked: boolean;
  liveSearch?: { namespace: string; publication: string };
  traceOrigin?: GatewaySearch["traceOrigin"];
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
              {canInspect && !locked && (
                <ConfiguredGrantsLink
                  namespace={liveSearch.namespace}
                  traceOrigin={traceOrigin}
                  source={{
                    kind: "binding",
                    publication: liveSearch.publication,
                    alias,
                    capability: capabilityId,
                    revision,
                  }}
                />
              )}
            </div>
          </li>
        );
      })}
    </ul>
  );
}
