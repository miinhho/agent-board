export const appearanceCookie = "agent_board_appearance";

export type AppearanceMode = "system" | "light" | "dark";

export function parseAppearance(value: unknown): AppearanceMode {
  return value === "light" || value === "dark" ? value : "system";
}
