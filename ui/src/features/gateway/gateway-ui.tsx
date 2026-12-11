import { Button } from "@astryxdesign/core/Button";
import {
  borderVars,
  colorVars,
  fontWeightVars,
  spacingVars,
} from "@astryxdesign/core/theme/tokens.stylex";
import * as stylex from "@stylexjs/stylex";
import type { HistoryState } from "@tanstack/history";
import { Link } from "@tanstack/react-router";
import { useRef, useState } from "react";
import type { ReactNode } from "react";
import type { GatewaySearch } from "./gateway-input";
import type { GatewayFailure, GatewayResult } from "./gateway-types";
import type { PayloadPreview } from "./payload-preview";

export const gatewayStyles = stylex.create({
  page: { maxWidth: "78rem", marginInline: "auto", padding: spacingVars["--spacing-6"] },
  stack: { display: "grid", gap: spacingVars["--spacing-4"], minWidth: 0, alignContent: "start" },
  row: { display: "flex", flexWrap: "wrap", gap: spacingVars["--spacing-3"], alignItems: "center" },
  toolbar: {
    display: "flex",
    flexWrap: "wrap",
    gap: spacingVars["--spacing-4"],
    justifyContent: "space-between",
    alignItems: "center",
  },
  nav: {
    paddingBlockEnd: spacingVars["--spacing-3"],
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
  },
  link: {
    color: colorVars["--color-text-accent"],
    textDecoration: "underline",
    overflowWrap: "anywhere",
  },
  selected: {
    color: colorVars["--color-text-primary"],
    fontWeight: fontWeightVars["--font-weight-semibold"],
  },
  wrap: { overflowWrap: "anywhere" },
  form: { display: "grid", gap: spacingVars["--spacing-4"], maxWidth: "40rem" },
  pair: {
    display: "grid",
    gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 14rem), 1fr))",
    gap: spacingVars["--spacing-3"],
  },
  invocation: {
    display: "grid",
    gridTemplateColumns: "repeat(auto-fit, minmax(min(100%, 22rem), 1fr))",
    gap: spacingVars["--spacing-5"],
    alignItems: "start",
  },
  result: {
    backgroundColor: colorVars["--color-background-muted"],
    padding: spacingVars["--spacing-4"],
  },
  list: { listStyle: "none", margin: 0, padding: 0 },
  item: {
    display: "grid",
    gap: spacingVars["--spacing-1"],
    paddingBlock: spacingVars["--spacing-3"],
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
    overflowWrap: "anywhere",
  },
  binding: {
    gridTemplateColumns: {
      default: "minmax(0, 1fr)",
      "@media (min-width: 48rem)": "minmax(0, 1fr) minmax(0, 2fr) minmax(0, 1.7fr)",
    },
    gap: spacingVars["--spacing-3"],
    alignItems: "start",
    paddingInline: spacingVars["--spacing-2"],
  },
  editingBinding: { backgroundColor: colorVars["--color-background-muted"] },
  tableRegion: { overflowX: "auto" },
  table: { borderCollapse: "collapse", width: "100%" },
  cell: {
    padding: spacingVars["--spacing-2"],
    textAlign: "start",
    verticalAlign: "top",
    borderBlockEndWidth: borderVars["--border-width"],
    borderBlockEndStyle: "solid",
    borderBlockEndColor: colorVars["--color-border"],
    overflowWrap: "anywhere",
  },
  code: {
    margin: 0,
    padding: spacingVars["--spacing-3"],
    backgroundColor: colorVars["--color-background-muted"],
    whiteSpace: "pre-wrap",
    overflowWrap: "anywhere",
    maxBlockSize: "20rem",
    overflow: "auto",
  },
  summary: { cursor: "pointer", paddingBlock: spacingVars["--spacing-2"] },
  note: { color: colorVars["--color-text-secondary"], margin: 0, overflowWrap: "anywhere" },
  error: { color: colorVars["--color-text-error"], margin: 0 },
});

const failures: Record<GatewayFailure, string> = {
  "signed-out": "Sign in to continue.",
  "namespace-required": "Choose a namespace first.",
  unavailable: "Gateway did not return a response.",
  denied: "This account does not have permission for this request.",
  "not-found": "Not found for this account in the selected namespace.",
  invalid: "Gateway rejected the supplied values.",
  conflict: "The request conflicts with the current configuration.",
  "stale-session": "The signed-in account changed. Review the command again before invoking it.",
  "route-unconfigured": "The console has no live MCP route configured for this publication.",
};

export function Problem({ reason, retry }: { reason: GatewayFailure; retry?: () => void }) {
  return (
    <section {...stylex.props(gatewayStyles.row)}>
      <p role="alert" {...stylex.props(gatewayStyles.error)}>
        {failures[reason]}
      </p>
      {retry && <Button label="Try again" onClick={retry} />}
    </section>
  );
}

export function GatewayLink({
  id,
  search,
  state,
  children,
  selected,
}: {
  id?: string;
  search: GatewaySearch;
  state?: HistoryState;
  children: ReactNode;
  selected?: boolean;
}) {
  return (
    <Link
      id={id}
      to="/gateway"
      search={search}
      state={state}
      preload={false}
      activeOptions={{ exact: true, explicitUndefined: true }}
      aria-current={selected ? "page" : undefined}
      {...stylex.props(gatewayStyles.link, selected && gatewayStyles.selected)}
    >
      {children}
    </Link>
  );
}

export function RawPreview({ label, preview }: { label: string; preview: PayloadPreview }) {
  return (
    <details>
      <summary {...stylex.props(gatewayStyles.summary)}>{label}</summary>
      {preview.truncated && <p {...stylex.props(gatewayStyles.note)}>Preview truncated.</p>}
      {/* oxlint-disable-next-line jsx-a11y/no-noninteractive-tabindex -- Scroll long previews by keyboard. */}
      <pre tabIndex={0} aria-label={label} {...stylex.props(gatewayStyles.code)}>
        {preview.text}
      </pre>
    </details>
  );
}

export function useGatewayAction<T>() {
  const busy = useRef(false);
  const [pending, setPending] = useState(false);
  const [result, setResult] = useState<GatewayResult<T>>();

  async function send(request: () => Promise<GatewayResult<T>>) {
    if (busy.current) return;
    busy.current = true;
    setPending(true);
    setResult(undefined);
    let next: GatewayResult<T>;
    try {
      next = await request();
    } catch {
      next = { ok: false, reason: "unavailable" };
    }
    busy.current = false;
    setResult(next);
    setPending(false);
    return next;
  }

  return { pending, result, send, reset: () => setResult(undefined) };
}
