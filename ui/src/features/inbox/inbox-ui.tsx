import { Button } from "@astryxdesign/core/Button";
import { borderVars, colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import type { ApiFailure } from "../../server/session.server";
import type { InboxLocation } from "./inbox-input";

export const inboxStyles = stylex.create({
  page: { maxWidth: "78rem", marginInline: "auto", padding: spacingVars["--spacing-6"] },
  stack: { display: "grid", gap: spacingVars["--spacing-4"], minWidth: 0, alignContent: "start" },
  group: { display: "grid", gap: spacingVars["--spacing-2"], minWidth: 0 },
  separated: {
    paddingBlockStart: spacingVars["--spacing-4"],
    borderBlockStartWidth: borderVars["--border-width"],
    borderBlockStartStyle: "solid",
    borderBlockStartColor: colorVars["--color-border"],
  },
  toolbar: {
    display: "flex",
    flexWrap: "wrap",
    justifyContent: "space-between",
    alignItems: "center",
    gap: spacingVars["--spacing-3"],
  },
  row: { display: "flex", flexWrap: "wrap", gap: spacingVars["--spacing-3"], alignItems: "center" },
  link: { color: colorVars["--color-text-accent"], textDecoration: "underline" },
  note: { margin: 0, color: colorVars["--color-text-secondary"] },
  wrap: { overflowWrap: "anywhere" },
  table: { width: "100%", borderCollapse: "collapse" },
  cell: {
    padding: spacingVars["--spacing-2"],
    textAlign: "start",
    verticalAlign: "top",
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
    overflowWrap: "anywhere",
  },
  details: {
    display: "grid",
    gridTemplateColumns: "fit-content(40%) minmax(0, 1fr)",
    rowGap: spacingVars["--spacing-2"],
    columnGap: spacingVars["--spacing-4"],
    margin: 0,
  },
  value: { margin: 0, overflowWrap: "anywhere" },
  code: {
    margin: 0,
    padding: spacingVars["--spacing-3"],
    backgroundColor: colorVars["--color-background-muted"],
    whiteSpace: "pre-wrap",
    overflowWrap: "anywhere",
    maxBlockSize: "20rem",
    overflow: "auto",
  },
  form: { display: "grid", gap: spacingVars["--spacing-3"], maxWidth: "32rem" },
  summary: { cursor: "pointer", paddingBlock: spacingVars["--spacing-2"] },
});

const failures: Record<ApiFailure, string> = {
  "signed-out": "Sign in to continue.",
  "namespace-required": "Choose a namespace to open Inbox.",
  denied: "This account does not have permission for this Inbox request.",
  unavailable: "Inbox is unavailable. Try again.",
  "not-found": "This Inbox item was not found in the selected namespace.",
  invalid: "Inbox rejected the supplied values.",
  conflict: "This ID is already used for a different request.",
};

export function InboxProblem({ reason, retry }: { reason: ApiFailure; retry?: () => void }) {
  return (
    <section {...stylex.props(inboxStyles.row)}>
      <p role="alert">{failures[reason]}</p>
      {reason === "unavailable" && retry && <Button label="Try again" onClick={retry} />}
    </section>
  );
}

export function InboxLink({
  search,
  itemId,
  resetScroll,
  children,
}: {
  search: InboxLocation;
  itemId?: string;
  resetScroll?: boolean;
  children: ReactNode;
}) {
  return (
    <Link
      to="/inbox"
      search={search}
      preload={false}
      resetScroll={resetScroll}
      data-inbox-item={itemId}
      {...stylex.props(inboxStyles.link)}
    >
      {children}
    </Link>
  );
}
