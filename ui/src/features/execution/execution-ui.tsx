import type { Duration, Timestamp } from "@agent-board/sdk";
import { Button } from "@astryxdesign/core/Button";
import { Text } from "@astryxdesign/core/Text";
import { colorVars, focusVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import type { ApiFailure } from "../../server/session.server";
import type { ExecutionSearch } from "./execution-search";

export const executionStyles = stylex.create({
  stack: {
    display: "grid",
    gridTemplateColumns: "minmax(0, 1fr)",
    gap: spacingVars["--spacing-4"],
    alignContent: "start",
    minWidth: 0,
  },
  row: { display: "flex", flexWrap: "wrap", alignItems: "center", gap: spacingVars["--spacing-3"] },
  header: {
    display: "flex",
    flexWrap: "wrap",
    alignItems: "baseline",
    justifyContent: "space-between",
    gap: spacingVars["--spacing-3"],
  },
  form: { display: "grid", gap: spacingVars["--spacing-4"], maxWidth: "40rem" },
  fields: {
    border: 0,
    margin: 0,
    padding: 0,
    minInlineSize: 0,
    display: "grid",
    gap: spacingVars["--spacing-4"],
  },
  pair: {
    display: "grid",
    gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 14rem), 1fr))",
    gap: spacingVars["--spacing-4"],
  },
  facts: {
    display: "grid",
    gridTemplateColumns: "minmax(0, 12rem) minmax(0, 1fr)",
    gap: spacingVars["--spacing-2"],
    margin: 0,
    overflowWrap: "anywhere",
  },
  term: { color: colorVars["--color-text-secondary"] },
  value: { margin: 0, fontVariantNumeric: "tabular-nums" },
  code: {
    margin: 0,
    padding: spacingVars["--spacing-3"],
    backgroundColor: colorVars["--color-background-muted"],
    whiteSpace: "pre-wrap",
    overflowWrap: "anywhere",
    maxBlockSize: "20rem",
    overflow: "auto",
  },
  link: {
    color: colorVars["--color-text-accent"],
    textDecoration: "underline",
    overflowWrap: "anywhere",
    outlineColor: { default: null, ":focus-visible": focusVars["--focus-outline-color"] },
    outlineStyle: { default: null, ":focus-visible": focusVars["--focus-outline-style"] },
    outlineWidth: { default: null, ":focus-visible": focusVars["--focus-outline-width"] },
    outlineOffset: { default: null, ":focus-visible": focusVars["--focus-outline-offset"] },
  },
  error: { color: colorVars["--color-text-error"], margin: 0 },
  timestamp: { whiteSpace: "normal", fontVariantNumeric: "tabular-nums" },
});

export const failureMessages: Record<ApiFailure, string> = {
  "signed-out": "Your session is no longer valid. Sign out and sign in again.",
  unavailable: "The service did not return a result. Try again.",
  "namespace-required": "Choose a namespace first.",
  denied: "This account does not have permission for this request.",
  "not-found": "Not found for this account in the selected namespace.",
  invalid: "The service rejected this request. Check the values and try again.",
  conflict: "The request conflicts with the current resource. Refresh to see its latest state.",
};

export function Problem({ reason, retry }: { reason: ApiFailure; retry?: () => void }) {
  return (
    <section {...stylex.props(executionStyles.row)}>
      <p role="alert" {...stylex.props(executionStyles.error)}>
        {failureMessages[reason]}
      </p>
      {retry && <Button label="Try again" onClick={retry} />}
    </section>
  );
}

export function ExecutionLink({
  search,
  children,
  id,
  label,
}: {
  search: ExecutionSearch;
  children: ReactNode;
  id?: string;
  label?: string;
}) {
  return (
    <Link
      to="/"
      search={search}
      preload={false}
      id={id}
      aria-label={label}
      {...stylex.props(executionStyles.link)}
    >
      {children}
    </Link>
  );
}

export function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <>
      <dt {...stylex.props(executionStyles.term)}>{label}</dt>
      <dd {...stylex.props(executionStyles.value)}>{children}</dd>
    </>
  );
}

export function Time({ value, compact = false }: { value?: Timestamp; compact?: boolean }) {
  if (!value) return <Text type="supporting">Not recorded</Text>;
  const milliseconds = Number(value.seconds) * 1000 + Math.floor(value.nanos / 1e6);
  const iso = new Date(milliseconds).toISOString();
  const fraction = value.nanos ? `.${String(value.nanos).padStart(9, "0").replace(/0+$/, "")}` : "";
  const precise = `${iso.slice(0, 19)}${fraction}`;
  return (
    <time dateTime={`${precise}Z`} {...stylex.props(executionStyles.timestamp)}>
      {compact ? iso.slice(0, 23).replace("T", " ") : `${precise.replace("T", " ")} UTC`}
    </time>
  );
}

export function formatDuration(value?: Duration) {
  if (!value) return "Not recorded";
  const fraction = value.nanos ? `.${String(value.nanos).padStart(9, "0").replace(/0+$/, "")}` : "";
  return `${value.seconds}${fraction} s`;
}

export function runStateLabel(state: string) {
  return state === "deadline_exceeded"
    ? "Deadline exceeded"
    : state.charAt(0).toUpperCase() + state.slice(1);
}
