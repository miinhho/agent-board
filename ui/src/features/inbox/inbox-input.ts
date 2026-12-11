import { z } from "zod";

const namespace = z.string().min(1).max(63);
const identity = z.string().min(1).max(1024);
const subscriptionId = identity.refine((value) => new TextEncoder().encode(value).length <= 1024);
const searchId = identity.optional().catch(undefined);
const exactText = z.string().min(1).optional().catch(undefined);
export const deliveryOutcomes = ["pending", "acked", "rejected"] as const;

const deliveryCursor = z
  .string()
  .regex(/^[0-9a-f]{32}$/)
  .optional()
  .catch("");
const sessionGeneration = z.string().length(22);

export const inboxSearch = z.object({
  namespace: namespace.optional().catch(undefined),
  subscriptionId: subscriptionId.optional().catch(undefined),
  deliveryId: searchId,
  afterSubscriptionId: subscriptionId.optional().catch(""),
  afterDeliveryId: deliveryCursor,
  filterSubscriptionId: subscriptionId.optional().catch(undefined),
  topic: exactText,
  messageId: exactText,
  state: z.enum(deliveryOutcomes).optional().catch(undefined),
  publicationId: searchId,
  afterPublicationDeliveryId: deliveryCursor,
});

export type InboxSearch = z.infer<typeof inboxSearch>;

const queryHandle = z.string().min(1).max(36).optional().catch("");
export const inboxLocation = inboxSearch.omit({ publicationId: true }).extend({
  subscriptionQuery: queryHandle,
  deliveryQuery: queryHandle,
  publicationQuery: queryHandle,
});
export type InboxLocation = z.infer<typeof inboxLocation>;

const inboxQueryIssue = z.enum(["invalid-cursor", "query-expired"]);
export type InboxQueryIssue = z.infer<typeof inboxQueryIssue>;
export const inboxRead = inboxSearch.extend({
  issue: inboxQueryIssue.optional(),
  generation: sessionGeneration.optional(),
});
export type InboxRead = z.infer<typeof inboxRead>;

export function hasInvalidInboxCursor(search: InboxSearch) {
  // An empty string is the rejected-input marker. Absence means no cursor.
  if (search.publicationId) return search.afterPublicationDeliveryId === "";
  return search.subscriptionId
    ? !search.deliveryId && search.afterDeliveryId === ""
    : search.afterSubscriptionId === "";
}

export const maxPublishTextLength = 65_536;

export const inboxChange = z.discriminatedUnion("action", [
  z.object({
    action: z.literal("register"),
    namespace,
    topic: identity,
    subscriptionId,
    workloadId: identity,
  }),
  z.object({
    action: z.literal("publish"),
    namespace,
    topic: identity,
    messageId: identity,
    payload: z.string().max(maxPublishTextLength),
  }),
]);

export type InboxChange = z.infer<typeof inboxChange>;

const inboxBinding = z.string().length(22);
export const inboxWorkloadRequest = z.object({
  namespace,
  subject: identity,
  generation: sessionGeneration,
  binding: inboxBinding,
  pageToken: z.string().min(1).max(1024).optional(),
});
export type InboxWorkloadRequest = z.infer<typeof inboxWorkloadRequest>;

export const inboxWrite = z.object({
  change: inboxChange,
  generation: sessionGeneration,
  subject: identity.optional(),
  binding: inboxBinding.optional(),
});
export type InboxWrite = z.infer<typeof inboxWrite>;
