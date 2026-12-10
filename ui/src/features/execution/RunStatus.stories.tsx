import { expect } from "storybook/test";
import preview from "../../../.storybook/preview";
import { RunStatus } from "./RunStatus";

const meta = preview.meta({ title: "Execution/Run status", component: RunStatus });

export const StopUnconfirmed = meta.story({
  args: { state: "Canceled", commandStop: "unconfirmed" },
  play: async ({ canvas }) => {
    await expect(canvas.getByText("Canceled", { exact: true })).toBeVisible();
    await expect(canvas.getByText("Remote command stop", { exact: true })).toBeVisible();
    await expect(canvas.getByText("Unconfirmed", { exact: true })).toBeVisible();
  },
});

export const StopConfirmed = meta.story({ args: { state: "Canceled", commandStop: "confirmed" } });

export const StopConfirmationPending = meta.story({
  args: { state: "Deadline exceeded", commandStop: "pending" },
});

export const Waiting = meta.story({
  args: { state: "Waiting" },
  play: async ({ canvas }) => {
    await expect(canvas.getByText("Waiting", { exact: true })).toBeVisible();
    await expect(
      canvas.queryByText("Remote command stop", { exact: true }),
    ).not.toBeInTheDocument();
  },
});
