import { z } from "zod";

export const resourceId = z.string().min(1).max(4096);
export const namespaceId = z.string().min(1).max(63);
const cursor = z.string().min(1).max(4096);

export const executionSearch = z.object({
  namespace: namespaceId.optional().catch(undefined),
  workspace: resourceId.optional().catch(undefined),
  executable: z.string().trim().min(1).max(512).optional().catch(undefined),
  runTask: resourceId.optional().catch(undefined),
  taskPage: cursor.optional().catch(undefined),
  taskResume: cursor.optional().catch(undefined),
  runPage: cursor.optional().catch(undefined),
  task: resourceId.optional().catch(undefined),
  run: resourceId.optional().catch(undefined),
  create: z.literal(true).optional().catch(undefined),
});

export type ExecutionSearch = z.infer<typeof executionSearch>;
