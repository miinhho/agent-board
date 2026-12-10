import { RpcError, RpcStatus } from "@agent-board/sdk";
import type { AgentBoard, inbox } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { withScopedApi, withScopedUser } from "../../server/session.server";
import type { ApiResult } from "../../server/session.server";
import { hasInvalidInboxCursor } from "./inbox-input";
import type { InboxChange, InboxQueryIssue, InboxRead, InboxSearch } from "./inbox-input";

export type DeliveryDetail = {
  delivery: inbox.DeliverySummary;
  preview: { encoding: "UTF-8" | "Hex"; text: string; bytes: number };
  payloadTruncated: boolean;
  rejectionReason: string;
  rejectionReasonOmitted: boolean;
};

export type InboxPage =
  | ({ view: "subscriptions" } & inbox.ListSubscriptionsResponse)
  | ({ view: "deliveries" } & inbox.ListDeliveriesResponse)
  | ({ view: "detail" } & DeliveryDetail);

export type InboxResult = ApiResult<InboxPage> | { ok: false; reason: InboxQueryIssue };

function scoped<T>(
  namespace: string | undefined,
  action: (client: AgentBoard["inbox"], signal: AbortSignal) => Promise<T>,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "inbox", address: process.env.AGENT_BOARD_INBOX_ADDRESS || undefined },
    (api) => action(api.inbox, signal),
  );
}

function formatPreview(payload: Buffer): DeliveryDetail["preview"] {
  try {
    const text = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true }).decode(payload);
    // Preserve binary bytes even if they happen to decode as UTF-8 control characters.
    // oxlint-disable-next-line no-control-regex -- Detect bytes that would render as invisible controls.
    if (!/[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]/u.test(text)) {
      return { encoding: "UTF-8", text, bytes: payload.byteLength };
    }
  } catch {
    // A truncated prefix can also end in the middle of a UTF-8 sequence.
  }
  return { encoding: "Hex", text: payload.toString("hex"), bytes: payload.byteLength };
}

export const loadInbox = createServerOnlyFn(async (search: InboxRead) => {
  const issue = search.issue ?? (hasInvalidInboxCursor(search) ? "invalid-cursor" : undefined);
  if (issue) {
    return withScopedUser<never, InboxQueryIssue>(search.namespace, async () => ({
      ok: false,
      reason: issue,
    }));
  }
  const { session, result } = await scoped(search.namespace, async (client, signal) => {
    try {
      return await inspectInbox(search, client, signal);
    } catch (error) {
      if (
        error instanceof RpcError &&
        error.code === RpcStatus.INVALID_ARGUMENT &&
        error.details === "invalid inbox cursor"
      ) {
        return "invalid-cursor" as const;
      }
      throw error;
    }
  });
  const inspection: InboxResult = !result.ok
    ? result
    : result.value === "invalid-cursor"
      ? { ok: false, reason: result.value }
      : { ok: true, value: result.value };
  return { session, result: inspection };
});

async function inspectInbox(
  search: InboxSearch,
  client: AgentBoard["inbox"],
  signal: AbortSignal,
): Promise<InboxPage> {
  const {
    subscriptionId,
    deliveryId,
    afterSubscriptionId,
    afterDeliveryId,
    filterSubscriptionId,
    topic,
    messageId,
    state,
  } = search;
  if (!subscriptionId) {
    const options = { afterSubscriptionId, signal };
    const page =
      filterSubscriptionId || topic
        ? await client.searchSubscriptions({
            ...options,
            subscriptionId: filterSubscriptionId,
            topic,
          })
        : await client.listSubscriptions(options);
    return { view: "subscriptions", ...page };
  }
  if (!deliveryId) {
    const options = { afterDeliveryId, signal };
    const page =
      messageId || state
        ? await client.searchDeliveries(subscriptionId, { ...options, messageId, state })
        : await client.listDeliveries(subscriptionId, options);
    return { view: "deliveries", ...page };
  }
  const { delivery, payloadPreview, payloadTruncated, rejectionReason, rejectionReasonOmitted } =
    await client.getDelivery(subscriptionId, deliveryId, { signal });
  if (!delivery) throw new RpcError(RpcStatus.DATA_LOSS, "Missing Inbox delivery");
  return {
    view: "detail",
    delivery,
    preview: formatPreview(payloadPreview),
    payloadTruncated,
    rejectionReason,
    rejectionReasonOmitted,
  };
}

export const applyInboxChange = createServerOnlyFn(async (change: InboxChange) => {
  const { result } = await scoped(change.namespace, async (client, signal) => {
    if (change.action === "register") {
      await client.registerSubscription(change.topic, change.subscriptionId, change.workloadId, {
        signal,
      });
    } else {
      await client.publish(change.topic, change.messageId, Buffer.from(change.payload, "utf8"), {
        signal,
      });
    }
    return null;
  });
  return result;
});
