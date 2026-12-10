import { definePreview } from "@storybook/react-vite";
import addonA11y from "@storybook/addon-a11y";
import { ConsoleTheme } from "../src/components/ConsoleTheme";

export const narrowViewport = { viewport: { value: "mobile1", isRotated: false } };

export default definePreview({
  addons: [addonA11y()],
  decorators: [
    (Story) => (
      <ConsoleTheme>
        <Story />
      </ConsoleTheme>
    ),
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
