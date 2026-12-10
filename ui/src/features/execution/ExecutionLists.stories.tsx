import type { RunSummaryPage, TaskPage } from "@agent-board/sdk";
import { fn } from "storybook/test";
import preview, { narrowViewport } from "../../../.storybook/preview";
import { StoryRoute } from "../story-fixtures";
import { ExecutionLists } from "./ExecutionLists";

const createdAt = { seconds: 1_797_000_000n, nanos: 0 };
const verifyTask: TaskPage["tasks"][number] = {
  id: "verify-release-artifacts",
  executable: "verify-artifacts",
  workspaceId: "release-audit-01",
  workspaceIdOmitted: false,
  scheduleKind: "manual",
  createdAt,
};
const waitingRun: RunSummaryPage["runs"][number] = {
  id: "run-verify-0184",
  taskId: verifyTask.id,
  state: "waiting",
  createdAt,
  commandStop: "",
  hasCheckpoint: true,
  waitKey: "release.artifacts.ready",
  waitKeyOmitted: false,
};

const meta = preview.meta({
  title: "Execution/Task and Run lists",
  component: ExecutionLists,
  decorators: [
    (Story) => (
      <StoryRoute path="/">
        <Story />
      </StoryRoute>
    ),
  ],
  args: {
    search: { namespace: "release-ops" },
    onSearch: fn(),
    refresh: fn(),
    tasks: {
      ok: true,
      value: {
        tasks: [
          verifyTask,
          {
            ...verifyTask,
            id: "publish-audit-report",
            executable: "publish-report",
            scheduleKind: "event",
          },
        ],
        nextPageToken: "",
      },
    },
    runs: {
      ok: true,
      value: {
        runs: [
          waitingRun,
          { ...waitingRun, id: "run-verify-0183", state: "succeeded", exitCode: 0, waitKey: "" },
        ],
        parents: [verifyTask],
        nextPageToken: "",
      },
    },
  },
});

export const Default = meta.story({});

const longTaskId = "verify-release-artifact-attestations-across-regional-promotion-targets";

export const NarrowWithLongIdentifiers = meta.story({
  globals: narrowViewport,
  args: {
    tasks: {
      ok: true,
      value: {
        tasks: [{ ...verifyTask, id: longTaskId, workspaceId: "", workspaceIdOmitted: true }],
        nextPageToken: "",
      },
    },
    runs: {
      ok: true,
      value: {
        runs: [
          {
            ...waitingRun,
            id: "run-verify-release-artifact-attestations-2026-12-11-0184",
            taskId: longTaskId,
          },
        ],
        parents: [{ ...verifyTask, id: longTaskId }],
        nextPageToken: "",
      },
    },
  },
});

export const RunsDenied = meta.story({
  args: { runs: { ok: false, reason: "denied" } },
});
