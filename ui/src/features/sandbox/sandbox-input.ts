import { z } from "zod";
import { namespaceId, resourceId } from "../execution/execution-search";

export const workspaceId = z
  .string()
  .min(1)
  .max(255)
  .refine((value) => !value.includes("\0") && new TextEncoder().encode(value).length <= 255);

export const sandboxSearch = z.object({
  namespace: namespaceId.optional().catch(undefined),
  after: workspaceId.optional().catch(undefined),
  workspace: workspaceId.optional().catch(undefined),
  create: z.literal(true).optional().catch(undefined),
});

export type SandboxSearch = z.infer<typeof sandboxSearch>;

const maxImageLength = 4096;
const maxDurationSeconds = 9_223_372_036;

export const createValues = z.object({
  image: z
    .string()
    .max(maxImageLength)
    .refine((value) => !value.includes("\0")),
  ttlSeconds: z.number().int().min(60).max(maxDurationSeconds).optional(),
});

export const createAttempt = createValues.extend({
  namespace: namespaceId,
  subject: resourceId,
  operationId: z.uuid(),
});

export type CreateAttempt = z.infer<typeof createAttempt>;

export const inspectRequest = z.object({
  namespace: namespaceId,
  subject: resourceId,
  workspace: workspaceId,
});

export type InspectRequest = z.infer<typeof inspectRequest>;

export const deleteRequest = inspectRequest.extend({
  review: z.string().regex(/^[a-f0-9]{64}$/),
});

export type DeleteRequest = z.infer<typeof deleteRequest>;
