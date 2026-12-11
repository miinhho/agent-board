import type { AgentBoard, Attempt, RunSummary, RunSummaryPage, Task } from "@agent-board/sdk";
import { AttemptReason } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import type { ApiResult } from "../../server/session.server";
import { rpcResult, withScopedApi } from "../../server/session.server";
import type { ExecutionSearch } from "./execution-search";
import type { StartRequest } from "./start-intents";
import { type TaskDiscoveryPage, searchTaskPage } from "./task-discovery";
import { toTaskSpec } from "./task-spec";
import type { TaskDefinition } from "./task-spec";

const pageSize = 12;
const checkpointLimit = 16 * 1024;

export type AttemptView = Omit<Attempt, "reason"> & { reason: string | null };

const attemptReasons: Partial<Record<AttemptReason, string>> = {
  [AttemptReason.ATTEMPT_REASON_NONZERO_EXIT]: "Nonzero exit",
  [AttemptReason.ATTEMPT_REASON_RUNNER_ERROR]: "Runner error",
  [AttemptReason.ATTEMPT_REASON_INVALID_WAIT]: "Invalid wait request",
  [AttemptReason.ATTEMPT_REASON_LEASE_EXPIRED]: "Attempt lease expired",
  [AttemptReason.ATTEMPT_REASON_RUN_DEADLINE]: "Run deadline exceeded",
  [AttemptReason.ATTEMPT_REASON_CANCELED]: "Run canceled",
  [AttemptReason.ATTEMPT_REASON_ADMISSION_DENIED]: "Launch admission denied before submission",
  [AttemptReason.ATTEMPT_REASON_ADMISSION_UNAVAILABLE]:
    "Launch admission unavailable before submission",
};

function attemptView({ reason, ...attempt }: Attempt): AttemptView {
  return {
    ...attempt,
    reason:
      attemptReasons[reason] ??
      (["failed", "expired", "canceled"].includes(attempt.state) ? "Reason not recorded" : null),
  };
}

export type ExecutionView =
  | {
      mode: "lists";
      tasks: ApiResult<TaskDiscoveryPage> | null;
      runs: ApiResult<RunSummaryPage>;
      taskName?: string;
    }
  | { mode: "create" }
  | { mode: "task"; task: ApiResult<Task> }
  | {
      mode: "run";
      run: ApiResult<RunSummary>;
      attempts: ApiResult<AttemptView[]>;
      taskName?: string;
    };

export type CheckpointPreview = {
  bytes: number;
  text: string;
  encoding: "UTF-8" | "hex";
  truncated: boolean;
};

function scoped<T>(
  namespace: string | undefined,
  action: (execution: AgentBoard["execution"], signal: AbortSignal) => Promise<T>,
  expectedSubject?: string,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "execution", address: process.env.AGENT_BOARD_EXECUTION_ADDRESS || undefined },
    (execution) => action(execution, signal),
    expectedSubject,
  );
}

export const loadExecution = createServerOnlyFn((search: ExecutionSearch) =>
  scoped(search.namespace, async ({ tasks, runs }, signal): Promise<ExecutionView> => {
    if (search.create) return { mode: "create" };
    if (search.run) {
      const runId = search.run;
      const [run, attempts] = await Promise.all([
        rpcResult(() => runs.summary(runId, { signal })),
        rpcResult(async () => (await runs.listAttempts(runId, { signal })).map(attemptView)),
      ]);
      const task = run.ok ? await rpcResult(() => tasks.get(run.value.taskId, { signal })) : null;
      return {
        mode: "run",
        run,
        attempts,
        taskName: task?.ok ? task.value.spec.argv[0] : undefined,
      };
    }
    if (search.task) {
      const taskId = search.task;
      return { mode: "task", task: await rpcResult(() => tasks.get(taskId, { signal })) };
    }
    const runPage = rpcResult(() =>
      runs.listSummaries({ taskId: search.runTask, pageToken: search.runPage, pageSize, signal }),
    );
    if (search.runTask) {
      const taskId = search.runTask;
      const [task, runResults] = await Promise.all([
        rpcResult(() => tasks.get(taskId, { signal })),
        runPage,
      ]);
      return {
        mode: "lists",
        tasks: null,
        runs: runResults,
        taskName: task.ok ? task.value.spec.argv[0] : undefined,
      };
    }
    const [taskPage, runResults] = await Promise.all([
      rpcResult(() =>
        search.workspace || search.executable
          ? searchTaskPage(
              search.taskResume ?? search.taskPage,
              (pageToken, deadline) =>
                tasks.search({
                  workspaceId: search.workspace,
                  executableQuery: search.executable,
                  pageToken,
                  pageSize,
                  signal,
                  deadline,
                }),
              signal,
            )
          : tasks.list({ pageToken: search.taskPage, pageSize, signal }),
      ),
      runPage,
    ]);
    return { mode: "lists", tasks: taskPage, runs: runResults };
  }),
);

export const createTask = createServerOnlyFn(
  async (namespace: string, operationId: string, definition: TaskDefinition) => {
    const { result } = await scoped(namespace, async ({ tasks }, signal) => {
      const { id } = await tasks.create(operationId, toTaskSpec(definition), { signal });
      return { id };
    });
    return result;
  },
);

export const startRun = createServerOnlyFn(
  async ({ subject, namespace, taskId, operationId, input }: StartRequest) => {
    const { result } = await scoped(
      namespace,
      async ({ runs }, signal) => {
        const summary = await runs.startSummary(
          taskId,
          operationId,
          input ? Buffer.from(input) : undefined,
          { signal },
        );
        return { id: summary.id };
      },
      subject,
    );
    return result;
  },
);

export const cancelRun = createServerOnlyFn(async (namespace: string, runId: string) => {
  const { result } = await scoped(namespace, ({ runs }, signal) =>
    runs.cancelSummary(runId, { signal }),
  );
  return result;
});

export const readCheckpoint = createServerOnlyFn(async (namespace: string, runId: string) => {
  const { result } = await scoped(
    namespace,
    async ({ runs }, signal): Promise<CheckpointPreview> => {
      let preview: Buffer | undefined;
      let bytes = 0;
      let truncated = false;
      for await (const chunk of runs.read(runId, "checkpoint", { signal })) {
        if (chunk.length === 0) continue;
        const length = Math.min(chunk.length, checkpointLimit - bytes);
        if (length > 0) {
          preview ??= Buffer.allocUnsafe(checkpointLimit);
          chunk.copy(preview, bytes, 0, length);
          bytes += length;
        }
        if (length < chunk.length) {
          truncated = true;
          break;
        }
      }
      if (!preview) return { bytes: 0, text: "", encoding: "UTF-8", truncated: false };
      const prefix = preview.subarray(0, bytes);
      // With a truncated prefix, ignore a trailing partial code point instead of misclassifying UTF-8 as binary.
      try {
        const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(prefix, {
          stream: truncated,
        });
        return { bytes, text, encoding: "UTF-8", truncated };
      } catch {
        return { bytes, text: prefix.toString("hex"), encoding: "hex", truncated };
      }
    },
  );
  return result;
});
