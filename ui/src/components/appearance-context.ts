import { createContext } from "react";
import type { AppearanceMode } from "../appearance";

export const AppearanceContext = createContext<{
  mode: AppearanceMode;
  onModeChange: (mode: AppearanceMode) => void;
} | null>(null);
