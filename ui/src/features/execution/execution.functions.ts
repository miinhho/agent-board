import { createServerFn } from "@tanstack/react-start";
import { z } from "zod";
import { privateResponse } from "../../server/private-response";
import { executionSearch, namespaceId, resourceId } from "./execution-search";
import { cancelRun, createTask, loadExecution, readCheckpoint, startRun } from "./execution.server";
import { taskDefinition } from "./task-spec";

const runScope = z.object({ namespace: namespaceId, runId: resourceId });
const operation = z.object({ namespace: namespaceId, operationId: z.uuid() });
export const maxRunInputBytes = 65_536;

export const getExecution = createServerFn({ method: "GET" })
  .middleware([privateResponse])
  .validator(executionSearch)
  .handler(({ data }) => loadExecution(data));

export const submitTask = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(operation.extend({ definition: taskDefinition }))
  .handler(({ data }) => createTask(data.namespace, data.operationId, data.definition));

export const submitRun = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(
    operation.extend({
      taskId: resourceId,
      input: z
        .string()
        .max(maxRunInputBytes)
        .refine((input) => new TextEncoder().encode(input).length <= maxRunInputBytes)
        .optional(),
    }),
  )
  .handler(({ data }) => startRun(data.namespace, data.taskId, data.operationId, data.input));

export const requestRunCancel = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(runScope)
  .handler(({ data }) => cancelRun(data.namespace, data.runId));

// POST keeps this explicitly requested payload out of fetch/preload caches and URL parameters.
export const getCheckpointPreview = createServerFn({ method: "POST" })
  .middleware([privateResponse])
  .validator(runScope)
  .handler(({ data }) => readCheckpoint(data.namespace, data.runId));
