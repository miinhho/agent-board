import { fn } from "storybook/test";
import preview, { narrowViewport } from "../../../.storybook/preview";
import { StoryRoute } from "../story-fixtures";
import { SandboxInventory } from "./SandboxInventory";

const meta = preview.meta({
  title: "Sandbox/Inventory",
  component: SandboxInventory,
  decorators: [
    (Story) => (
      <StoryRoute path="/sandbox">
        <Story />
      </StoryRoute>
    ),
  ],
  args: { search: { namespace: "release-ops" }, open: fn(), refresh: fn() },
});

const recordedExpiresAt = { seconds: 1_797_003_600n, nanos: 0 };

export const Default = meta.story({
  args: {
    result: {
      ok: true,
      value: {
        workspaces: [
          {
            id: "release-audit-01",
            image: "registry.example/release/audit-worker:2026.12",
            recordedExpiresAt,
          },
          { id: "report-publisher-02", image: "registry.example/release/report-worker:2026.12" },
        ],
        nextAfterWorkspaceId: "",
      },
    },
  },
});

export const NarrowWithLongIdentifiers = meta.story({
  globals: narrowViewport,
  args: {
    result: {
      ok: true,
      value: {
        workspaces: [
          {
            id: "release-artifact-attestation-regional-reconciliation-eu-central-2026-12-11-0184",
            image:
              "registry.example/release/compliance/artifact-attestation-reconciliation-worker:2026.12.11",
            recordedExpiresAt,
          },
        ],
        nextAfterWorkspaceId: "",
      },
    },
  },
});

export const Denied = meta.story({ args: { result: { ok: false, reason: "denied" } } });

export const Unavailable = meta.story({ args: { result: { ok: false, reason: "unavailable" } } });
