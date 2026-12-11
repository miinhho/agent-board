import { z } from "zod";

const kind = z.enum(["user", "workload"]);
const subject = z.string().min(1).max(256);
const namespace = z.string().min(1).max(63);

const principal = z.object({ kind, subject });

const searchSchema = z
  .object({
    kind: kind.optional(),
    subject: subject.optional(),
    afterKind: kind.optional(),
    afterSubject: subject.optional(),
    afterNamespace: namespace.optional(),
    afterCredential: z.string().min(1).max(128).optional(),
  })
  .refine(
    ({ kind, subject, afterKind, afterSubject }) =>
      Boolean(kind) === Boolean(subject) && Boolean(afterKind) === Boolean(afterSubject),
  );

export type AssignmentRole = "member" | "operator";
export type AccessSearch = z.infer<typeof searchSchema>;
export type PrincipalKey = z.infer<typeof principal>;

export function accessSearch(input: unknown): AccessSearch {
  return searchSchema.parse(input);
}

const action = z.object({
  actor: z.object({
    subject,
    authorityId: z.string().min(1).max(128),
    generation: z.string().min(1).max(128),
  }),
  principal,
  requestId: z.uuid(),
});

const assignment = action.extend({
  operation: z.enum(["set-member", "remove-membership"]),
  namespace,
});
const revoke = action.extend({
  operation: z.literal("revoke-credential"),
  credentialId: z.string().min(1).max(128),
});
const issue = action.extend({ operation: z.literal("issue-credential") });

export const receiptIntent = z.discriminatedUnion("operation", [assignment, revoke, issue]);
export const changeIntent = z.discriminatedUnion("operation", [
  assignment,
  revoke,
  issue.extend({
    label: z.string().min(1).max(128),
    expiresAt: z.iso.datetime().optional(),
  }),
]);

export type ReceiptIntent = z.infer<typeof receiptIntent>;
export type ChangeIntent = z.infer<typeof changeIntent>;
