import {
  DropdownMenu,
  DropdownMenuRadioGroup,
  DropdownMenuRadioItem,
  IconButton,
} from "@astryxdesign/core";
import { useContext } from "react";
import { parseAppearance, type AppearanceMode } from "../appearance";
import { AppearanceContext } from "./appearance-context";

const labels = {
  system: "System",
  light: "Light",
  dark: "Dark",
} satisfies Record<AppearanceMode, string>;

const appearanceIcon = (
  <svg aria-hidden="true" width="1em" height="1em" viewBox="0 0 24 24" fill="none">
    <circle cx="12" cy="12" r="9" stroke="currentColor" strokeWidth="2" />
    <path d="M12 3a9 9 0 0 0 0 18Z" fill="currentColor" />
  </svg>
);

export function AppearanceControl() {
  const appearance = useContext(AppearanceContext);
  if (!appearance) throw new Error("AppearanceControl requires AgentBoardTheme");
  const { mode, onModeChange } = appearance;

  return (
    <DropdownMenu
      alignment="end"
      renderTrigger={(props) => (
        <IconButton
          {...props}
          label="Appearance"
          icon={appearanceIcon}
          tooltip={`Appearance: ${labels[mode]}`}
          variant="ghost"
        />
      )}
    >
      <DropdownMenuRadioGroup
        label="Appearance"
        value={mode}
        onChange={(value) => onModeChange(parseAppearance(value))}
      >
        <DropdownMenuRadioItem value="system" label={labels.system} />
        <DropdownMenuRadioItem value="light" label={labels.light} />
        <DropdownMenuRadioItem value="dark" label={labels.dark} />
      </DropdownMenuRadioGroup>
    </DropdownMenu>
  );
}
