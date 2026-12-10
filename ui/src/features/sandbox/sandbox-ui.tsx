import { borderVars, colorVars, spacingVars } from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import { Link } from "@tanstack/react-router";
import type { ReactNode } from "react";
import type { ApiFailure } from "../../server/session.server";
import type { SandboxSearch } from "./sandbox-input";

export const sandboxStyles = stylex.create({
  page: { maxWidth: "78rem", marginInline: "auto", padding: spacingVars["--spacing-6"] },
  detail: { maxWidth: "64rem" },
  stack: { display: "grid", gap: spacingVars["--spacing-4"], minWidth: 0 },
  group: { display: "grid", gap: spacingVars["--spacing-2"], minWidth: 0 },
  row: { display: "flex", flexWrap: "wrap", alignItems: "center", gap: spacingVars["--spacing-3"] },
  toolbar: { justifyContent: "space-between" },
  link: {
    color: colorVars["--color-text-accent"],
    textDecoration: "underline",
    overflowWrap: "anywhere",
  },
  note: { color: colorVars["--color-text-secondary"], margin: 0 },
  wrap: { overflowWrap: "anywhere" },
  table: { borderCollapse: "collapse", tableLayout: "fixed", width: "100%" },
  expiryColumn: { width: "38%" },
  cell: {
    padding: spacingVars["--spacing-2"],
    textAlign: "start",
    verticalAlign: "top",
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
    overflowWrap: "anywhere",
  },
  form: { maxWidth: "32rem" },
  disclosure: { cursor: "pointer", marginBlockEnd: spacingVars["--spacing-2"] },
  review: {
    borderBlockStartWidth: borderVars["--border-width"],
    borderBlockStartStyle: "solid",
    borderBlockStartColor: colorVars["--color-border"],
    paddingBlockStart: spacingVars["--spacing-4"],
  },
  marginless: { margin: 0 },
  references: { margin: 0, paddingInlineStart: spacingVars["--spacing-5"] },
  check: { display: "flex", alignItems: "baseline", gap: spacingVars["--spacing-2"] },
});

export const sandboxFailures: Record<ApiFailure, string> = {
  "signed-out": "Sign in to Agent Board to continue.",
  "namespace-required": "Choose a namespace to open Sandbox.",
  denied: "This account does not have permission for this request.",
  "not-found": "The requested sandbox was not found.",
  invalid: "The service rejected the supplied values.",
  conflict: "The service rejected this request because it conflicts with existing state.",
  unavailable: "The service is unavailable. Try again.",
};

export function SandboxLink({
  search,
  id,
  children,
}: {
  search: SandboxSearch;
  id?: string;
  children: ReactNode;
}) {
  return (
    <Link
      to="/sandbox"
      search={search}
      preload={false}
      id={id}
      {...stylex.props(sandboxStyles.link)}
    >
      {children}
    </Link>
  );
}
