import { z } from "zod";

const namespace = z.string().min(1).max(63);
const identity = z.string().min(1).max(1024);
const subscriptionId = identity.refine((value) => new TextEncoder().encode(value).length <= 1024);
const searchId = identity.optional().catch(undefined);

export const inboxSearch = z.object({
  namespace: namespace.optional().catch(undefined),
  subscriptionId: subscriptionId.optional().catch(undefined),
  deliveryId: searchId,
  afterSubscriptionId: subscriptionId.optional().catch(undefined),
  afterDeliveryId: searchId,
});

export type InboxSearch = z.infer<typeof inboxSearch>;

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
