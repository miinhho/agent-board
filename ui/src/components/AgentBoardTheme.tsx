import "@astryxdesign/core/reset.css";
import "@astryxdesign/core/astryx.css";
import "@astryxdesign/theme-neutral/fonts.css";
import "../styles.css";
import { Theme } from "@astryxdesign/core/theme";
import type { ReactNode } from "react";
import type { AppearanceMode } from "../appearance";
import { defaultThemeSlug, themes } from "../astryx-themes";
import { AppearanceContext } from "./appearance-context";

export function AgentBoardTheme({
  mode,
  onModeChange,
  children,
}: {
  mode: AppearanceMode;
  onModeChange: (mode: AppearanceMode) => void;
  children: ReactNode;
}) {
  return (
    <AppearanceContext value={{ mode, onModeChange }}>
      <Theme theme={themes[defaultThemeSlug]} mode={mode}>
        {children}
      </Theme>
    </AppearanceContext>
  );
}
