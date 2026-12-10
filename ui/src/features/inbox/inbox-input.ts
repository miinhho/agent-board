import { z } from "zod";

const namespace = z.string().min(1).max(63);
const identity = z.string().min(1).max(1024);
const subscriptionId = identity.refine((value) => new TextEncoder().encode(value).length <= 1024);
const searchId = identity.optional().catch(undefined);
const exactText = z.string().min(1).optional().catch(undefined);
export const deliveryOutcomes = ["pending", "acked", "rejected"] as const;

export const inboxSearch = z.object({
  namespace: namespace.optional().catch(undefined),
  subscriptionId: subscriptionId.optional().catch(undefined),
  deliveryId: searchId,
  afterSubscriptionId: subscriptionId.optional().catch(""),
  afterDeliveryId: z
    .string()
    .regex(/^[0-9a-f]{32}$/)
    .optional()
    .catch(""),
  filterSubscriptionId: subscriptionId.optional().catch(undefined),
  topic: exactText,
  messageId: exactText,
  state: z.enum(deliveryOutcomes).optional().catch(undefined),
});

export type InboxSearch = z.infer<typeof inboxSearch>;

const queryHandle = z.string().min(1).max(36).optional().catch("");
export const inboxLocation = inboxSearch.extend({
  subscriptionQuery: queryHandle,
  deliveryQuery: queryHandle,
});
export type InboxLocation = z.infer<typeof inboxLocation>;

const inboxQueryIssue = z.enum(["invalid-cursor", "query-expired"]);
export type InboxQueryIssue = z.infer<typeof inboxQueryIssue>;
export const inboxRead = inboxSearch.extend({
  issue: inboxQueryIssue.optional(),
  generation: z.string().length(22).optional(),
});
export type InboxRead = z.infer<typeof inboxRead>;

export function hasInvalidInboxCursor(search: InboxSearch) {
  // An empty string is the rejected-input marker. Absence means no cursor.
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
