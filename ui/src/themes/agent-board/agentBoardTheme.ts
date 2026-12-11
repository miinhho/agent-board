import { defineTheme } from "@astryxdesign/core/theme";
import { neutralTheme } from "@astryxdesign/theme-neutral/built";

const shellSurface = { backgroundColor: "var(--color-background-body)" };
const insetSurface = { backgroundColor: "var(--color-background-muted)" };
const fieldSurface = {
  ...insetSurface,
  ":focus-within": {
    boxShadow: "inset 0 0 0 var(--focus-outline-width) var(--color-accent)",
  },
};

export const agentBoardTheme = defineTheme({
  name: "agent-board",
  extends: neutralTheme,
  localTokens: {
    "--agent-board-text-metadata": ["#526079", "#AEBCD3"],
    "--agent-board-selected-hover": ["#D5DFFF", "#394776"],
  },
  tokens: {
    "--color-background-body": ["#E4EAF1", "#161C28"],
    "--color-background-surface": ["#F3F5F8", "#1D2634"],
    "--color-background-card": "var(--color-background-surface)",
    "--color-background-muted": ["#E9EEF4", "#192230"],
    "--color-background-popover": ["#FCFCFD", "#263143"],
    "--color-text-primary": ["#192338", "#EFF3FC"],
    "--color-text-secondary": ["#465469", "#C0CADB"],
    "--color-text-disabled": ["#7A879A", "#77849A"],
    "--color-text-accent": ["#344A98", "#B7C4FF"],
    "--color-icon-primary": "var(--color-text-primary)",
    "--color-icon-secondary": "var(--color-text-secondary)",
    "--color-icon-disabled": "var(--color-text-disabled)",
    "--color-icon-accent": "var(--color-accent)",
    "--color-accent": ["#3F55A8", "#AEBCFF"],
    "--color-on-accent": ["#FFFFFF", "#182347"],
    "--color-accent-muted": ["#DFE6FF", "#303B66"],
    "--color-border": ["#CAD3E0", "#3C495F"],
    "--color-border-control": ["#6C7890", "#8D9BBB"],
    "--color-overlay-hover": ["rgb(0 0 0 / 5%)", "rgb(255 255 255 / 5%)"],
    "--color-overlay-pressed": ["#00000010", "#FFFFFF10"],
    "--color-text-info": ["#205C77", "#A1D9EC"],
    "--color-info-muted": ["#DDEFF6", "#1E3C4C"],
    "--color-on-info-muted": "var(--color-text-info)",
    "--color-text-success": ["#246245", "#A5D9B6"],
    "--color-success-muted": ["#DDEFE4", "#243D33"],
    "--color-on-success-muted": "var(--color-text-success)",
    "--color-text-warning": ["#784D12", "#F3CE83"],
    "--color-warning-muted": ["#F8EDD7", "#49391F"],
    "--color-on-warning-muted": "var(--color-text-warning)",
    "--color-text-error": ["#9A394B", "#FFB5BD"],
    "--color-error-muted": ["#F7E4E8", "#492C39"],
    "--color-on-error-muted": "var(--color-text-error)",
  },
  components: {
    "app-shell-header": { base: shellSurface },
    "app-shell-sidenav": { base: shellSurface },
    // Keep the focused drawer onscreen until the modal restores its opener.
    "mobile-nav": { base: { transition: "none" } },
    "mobile-nav-drawer": {
      base: { ...shellSurface, transform: "none", transition: "none" },
    },
    "side-nav-item": {
      selected: {
        // Scope the paint to selected nav items; Astryx still paints Highlight in forced colors.
        "--color-neutral": "var(--color-accent-muted)",
        ":hover": { "--color-neutral": "var(--agent-board-selected-hover)" },
        position: "relative",
        "::before": {
          content: '""',
          position: "absolute",
          insetBlock: "25%",
          insetInlineStart: "var(--spacing-1)",
          borderInlineStart:
            "var(--focus-outline-width) solid var(--agent-board-nav-marker, var(--color-accent))",
          forcedColorAdjust: "none",
          pointerEvents: "none",
        },
      },
    },
    "text-input": { base: fieldSurface },
    selector: { "variant:input": fieldSurface },
    "table-header-cell": { base: insetSurface },
    text: {
      "type:supporting+color:secondary": { color: "var(--agent-board-text-metadata)" },
    },
  },
});
