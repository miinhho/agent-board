import "@astryxdesign/core/reset.css";
import "@astryxdesign/core/astryx.css";
import "../styles.css";
import { Theme } from "@astryxdesign/core/theme";
import type { ReactNode } from "react";
import { defaultThemeSlug, themes } from "../astryx-themes";

export function ConsoleTheme({ children }: { children: ReactNode }) {
  return <Theme theme={themes[defaultThemeSlug]}>{children}</Theme>;
}
