import { RpcError, RpcStatus, type TaskListItem } from "@agent-board/sdk";
import { expect, test, vi } from "vitest";
import { searchTaskPage } from "./task-discovery";

const task: TaskListItem = {
  id: "older-task",
  executable: "verify-report",
  workspaceId: "audit",
  workspaceIdOmitted: false,
  scheduleKind: "manual",
};
const signal = new AbortController().signal;

test("empty scan batches advance until results or genuine exhaustion", async () => {
  const load = vi
    .fn()
    .mockResolvedValueOnce({ tasks: [], nextPageToken: "next-scan" })
    .mockResolvedValueOnce({ tasks: [task], nextPageToken: "next-page" });
  await expect(searchTaskPage("page-start", load, signal)).resolves.toEqual({
    tasks: [task],
    nextPageToken: "next-page",
  });
  expect(load.mock.calls.map(([token]) => token)).toEqual(["page-start", "next-scan"]);
  const empty = vi
    .fn()
    .mockResolvedValueOnce({ tasks: [], nextPageToken: "next-scan" })
    .mockResolvedValueOnce({ tasks: [], nextPageToken: "" });
  await expect(searchTaskPage(undefined, empty, signal)).resolves.toEqual({
    tasks: [],
    nextPageToken: "",
  });
});

test("a shared deadline preserves the last completed continuation or the original start", async () => {
  vi.useFakeTimers();
  try {
    const timeout = new RpcError(RpcStatus.DEADLINE_EXCEEDED, "deadline");
    const load = vi.fn(async (token: string | undefined, deadline: number) => {
      if (token === "after-scan" || token === "original") {
        vi.setSystemTime(deadline);
        throw timeout;
      }
      vi.setSystemTime(deadline - 100);
      return { tasks: [], nextPageToken: "after-scan" };
    });
    await expect(searchTaskPage("page-start", load, signal)).resolves.toEqual({
      resumeToken: "after-scan",
    });
    expect(load.mock.calls[0][1]).toBe(load.mock.calls[1][1]);
    await expect(searchTaskPage("original", load, signal)).resolves.toEqual({
      resumeToken: "original",
    });
  } finally {
    vi.useRealTimers();
  }
});

test("bounds quick batches and does not report failed data access as empty", async () => {
  const load = vi.fn(async (token: string | undefined) => ({
    tasks: [],
    nextPageToken: `${Number(token ?? 0) + 1}`,
  }));
  await expect(searchTaskPage(undefined, load, signal)).resolves.toEqual({ resumeToken: "8" });
  const denied = new RpcError(RpcStatus.PERMISSION_DENIED, "denied");
  const fail = vi
    .fn()
    .mockResolvedValueOnce({ tasks: [], nextPageToken: "retry" })
    .mockRejectedValueOnce(denied);
  await expect(searchTaskPage(undefined, fail, signal)).rejects.toBe(denied);
});
