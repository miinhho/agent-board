import { definePreview } from "@storybook/react-vite";
import addonA11y from "@storybook/addon-a11y";
import { useGlobals } from "storybook/preview-api";
import { parseAppearance } from "../src/appearance";
import { AgentBoardTheme } from "../src/components/AgentBoardTheme";

export const narrowViewport = { viewport: { value: "mobile1", isRotated: false } };

export default definePreview({
  addons: [addonA11y()],
  globalTypes: {
    appearance: {
      name: "Appearance",
      toolbar: {
        icon: "mirror",
        items: [
          { value: "system", title: "System" },
          { value: "light", title: "Light" },
          { value: "dark", title: "Dark" },
        ],
        dynamicTitle: true,
      },
    },
  },
  initialGlobals: { appearance: "system" },
  decorators: [
    (Story) => {
      const [{ appearance }, updateGlobals] = useGlobals();
      return (
        <AgentBoardTheme
          mode={parseAppearance(appearance)}
          onModeChange={(mode) => updateGlobals({ appearance: mode })}
        >
          <Story />
        </AgentBoardTheme>
      );
    },
  ],
  parameters: {
    a11y: { test: "error" },
    controls: {
      matchers: {
        color: /(background|color)$/i,
        date: /Date$/i,
      },
    },
  },
});
