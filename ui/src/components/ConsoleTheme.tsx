import "@astryxdesign/core/reset.css";
import "@astryxdesign/core/astryx.css";
import "../styles.css";
import { defineTheme, Theme } from "@astryxdesign/core/theme";
import type { ReactNode } from "react";
import { defaultThemeSlug, themes } from "../astryx-themes";

const consoleTheme = defineTheme({
  name: "agent-board",
  extends: themes[defaultThemeSlug],
  components: {
    // The modal accepts keyboard focus as soon as it opens.
    "mobile-nav-drawer": { base: { transition: "none" } },
  },
});

export function ConsoleTheme({ children }: { children: ReactNode }) {
  return <Theme theme={consoleTheme}>{children}</Theme>;
}
