import { Button } from "@astryxdesign/core/Button";
import {
  borderVars,
  colorVars,
  focusVars,
  radiusVars,
  spacingVars,
} from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Fragment, useEffect, useId, useRef, useState } from "react";
import type { InboxReceiptActions } from "./inbox-receipt";
import type { InboxWorkloadFailure } from "./inbox.server";
import { inboxStyles as styles } from "./inbox-ui";

type WorkloadPage =
  | { state: "idle" | "loading" }
  | { state: "failed"; reason: InboxWorkloadFailure }
  | { state: "loaded"; ids: string[]; next: string; continued: boolean };

type WorkloadSelection = {
  revision: number;
  pageToken?: string;
  page: WorkloadPage;
  choice: string;
};

const idle: WorkloadPage = { state: "idle" };

export function useWorkloadSelection(read: InboxReceiptActions["readWorkloads"], revision: number) {
  const [selection, setSelection] = useState<WorkloadSelection>({
    revision,
    page: idle,
    choice: "",
  });
  const active = useRef<AbortController>(undefined);
  useEffect(() => () => active.current?.abort(), []);

  function clear() {
    active.current?.abort();
    active.current = undefined;
    setSelection({ revision, page: idle, choice: "" });
  }

  async function load(pageToken?: string, retain = "") {
    if (!read) return;
    active.current?.abort();
    const current = new AbortController();
    active.current = current;
    setSelection({ revision, pageToken, page: { state: "loading" }, choice: "" });
    const result = await read(pageToken, current.signal);
    if (active.current !== current || current.signal.aborted) return;
    active.current = undefined;
    setSelection({
      revision,
      pageToken,
      choice: result.ok && retain && result.value.workloadIds.includes(retain) ? retain : "",
      page: result.ok
        ? {
            state: "loaded",
            ids: result.value.workloadIds,
            next: result.value.nextPageToken,
            continued: pageToken !== undefined,
          }
        : { state: "failed", reason: result.reason },
    });
  }

  function choose(id: string) {
    setSelection((current) =>
      current.revision === revision ? { ...current, choice: id } : current,
    );
  }

  function recheck() {
    // The session check confirms identity and namespace, not operator access.
    if (selection.revision !== revision) void load(selection.pageToken, selection.choice);
  }

  return {
    page: selection.revision === revision ? selection.page : idle,
    choice: selection.revision === revision ? selection.choice : "",
    choose,
    clear,
    load,
    recheck,
  };
}

const pickerStyles = stylex.create({
  select: {
    inlineSize: "100%",
    minInlineSize: 0,
    boxSizing: "border-box",
    color: colorVars["--color-text-primary"],
    backgroundColor: colorVars["--color-background-muted"],
    borderColor: colorVars["--color-border"],
    borderWidth: borderVars["--border-width"],
    borderStyle: "solid",
    borderRadius: radiusVars["--radius-element"],
    fontFamily: "inherit",
    fontSize: "inherit",
    padding: spacingVars["--spacing-2"],
    outlineColor: { default: null, ":focus-visible": focusVars["--focus-outline-color"] },
    outlineStyle: { default: null, ":focus-visible": focusVars["--focus-outline-style"] },
    outlineWidth: { default: null, ":focus-visible": focusVars["--focus-outline-width"] },
    outlineOffset: { default: null, ":focus-visible": focusVars["--focus-outline-offset"] },
  },
});

const problems: Record<InboxWorkloadFailure, string> = {
  "session-changed": "The Workbench session changed. Reopen Inbox to choose a workload.",
  "signed-out": "The Workbench session ended. Sign in again to choose a workload.",
  "namespace-required": "Choose a namespace to list workloads.",
  denied: "This account cannot choose workloads in this namespace.",
  unavailable: "The workload list is unavailable. Reload workloads to try again.",
  unsupported: "This Inbox does not support Access workload selection.",
  invalid: "This workload page expired. Start from the first page.",
  "not-found": "This workload page is no longer available. Start from the first page.",
  conflict: "The workload list changed. Start from the first page.",
};

function optionLabel(id: string, index: number) {
  const chars = Array.from(id);
  return chars.length > 28
    ? `${index + 1}. ${chars.slice(0, 14).join("")}…${chars.slice(-9).join("")}`
    : id;
}

function workloadProgress(page: WorkloadPage) {
  switch (page.state) {
    case "idle":
    case "failed":
      return "";
    case "loading":
      return "Loading workloads…";
    case "loaded": {
      const { length } = page.ids;
      if (length > 0) return `${length} ${length === 1 ? "workload" : "workloads"} on this page.`;
      return page.continued
        ? "No more workloads on this page."
        : "No workloads are available in this namespace.";
    }
  }
}

export function InboxWorkloadField({
  page,
  choice,
  choose,
  load,
  locked,
}: {
  page: WorkloadPage;
  choice: string;
  choose: (id: string) => void;
  load: (pageToken?: string) => Promise<void>;
  locked: boolean;
}) {
  const field = useId();
  const status = useId();
  const error = useId();
  const loaded = page.state === "loaded" ? page : undefined;
  const options = loaded?.ids.map((id, index) => ({ id, label: optionLabel(id, index) })) ?? [];
  const next = loaded?.next ?? "";

  return (
    <section {...stylex.props(styles.group)}>
      <label htmlFor={field}>Workload</label>
      <select
        id={field}
        required
        value={choice}
        disabled={locked}
        aria-describedby={page.state === "failed" ? error : status}
        onChange={(event) => choose(event.currentTarget.value)}
        {...stylex.props(pickerStyles.select)}
      >
        <option value="">Choose a workload</option>
        {options.map(({ id, label }) => (
          <option key={id} value={id}>
            {label}
          </option>
        ))}
      </select>
      {choice && (
        <p {...stylex.props(styles.note, styles.wrap)}>
          Selected workload: <code>{choice}</code>
        </p>
      )}
      <p {...stylex.props(styles.row)}>
        <Button type="button" label="First page" isDisabled={locked} onClick={() => void load()} />
        <Button
          type="button"
          label="Next page"
          isDisabled={locked}
          aria-disabled={locked || !next}
          onClick={() => {
            if (next) void load(next);
          }}
        />
        <Button
          type="button"
          label="Reload workloads"
          isDisabled={locked}
          onClick={() => void load()}
        />
      </p>
      <output id={status} {...stylex.props(styles.note)}>
        {workloadProgress(page)}
      </output>
      {page.state === "failed" && (
        <p id={error} role="alert">
          {problems[page.reason]}
        </p>
      )}
      {options.some(({ id, label }) => id !== label) && (
        <details>
          <summary {...stylex.props(styles.summary)}>Show full workload IDs on this page</summary>
          <dl {...stylex.props(styles.details)}>
            {options.map(({ id, label }) => (
              <Fragment key={id}>
                <dt {...stylex.props(styles.wrap)}>{label}</dt>
                <dd {...stylex.props(styles.value)}>
                  <code>{id}</code>
                </dd>
              </Fragment>
            ))}
          </dl>
        </details>
      )}
    </section>
  );
}
