import { RpcError, RpcStatus } from "@agent-board/sdk";
import type { AgentBoard, PublicationDeliveryPage, inbox } from "@agent-board/sdk";
import { createServerOnlyFn } from "@tanstack/react-start";
import { getRequest } from "@tanstack/react-start/server";
import { withScopedApi, withScopedSession } from "../../server/session.server";
import type { ApiFailure, ApiResult, ScopedSession } from "../../server/session.server";
import { hasInvalidInboxCursor } from "./inbox-input";
import type {
  InboxQueryIssue,
  InboxRead,
  InboxSearch,
  InboxWorkloadRequest,
  InboxWrite,
} from "./inbox-input";
import type { InboxWriteReceipt } from "./inbox-receipt";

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
  | ({ view: "publication"; messageId: string } & PublicationDeliveryPage)
  | ({ view: "detail" } & DeliveryDetail);

export type InboxResult = ApiResult<InboxPage> | { ok: false; reason: InboxQueryIssue };

function scoped<T>(
  namespace: string | undefined,
  action: (client: AgentBoard["inbox"], signal: AbortSignal, session: ScopedSession) => Promise<T>,
) {
  const signal = getRequest().signal;
  return withScopedApi(
    namespace,
    { role: "inbox", address: process.env.AGENT_BOARD_INBOX_ADDRESS || undefined },
    (client, session) => action(client, signal, session),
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

export const verifyInboxScope = createServerOnlyFn((namespace: string | undefined) =>
  withScopedSession<null, never>(namespace, async () => ({ ok: true, value: null })),
);

export const loadInbox = createServerOnlyFn(async (search: InboxRead) => {
  const issue = search.issue ?? (hasInvalidInboxCursor(search) ? "invalid-cursor" : undefined);
  if (issue) {
    return withScopedSession<never, InboxQueryIssue>(search.namespace, async () => ({
      ok: false,
      reason: issue,
    }));
  }
  const { session, result } = await scoped(
    search.namespace,
    async (client, signal, { generation }) => {
      if (search.generation !== undefined && search.generation !== generation) {
        return "query-expired" as const;
      }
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
    },
  );
  const inspection: InboxResult = !result.ok
    ? result
    : typeof result.value === "string"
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
    publicationId,
    afterPublicationDeliveryId,
  } = search;
  if (publicationId) {
    const page = await client.listPublicationDeliveries(publicationId, {
      afterDeliveryId: afterPublicationDeliveryId,
      signal,
    });
    if (!deliveryId) return { view: "publication", messageId: publicationId, ...page };
    if (
      !page.deliveries.some(
        (row) => row.deliveryId === deliveryId && row.subscriptionId === subscriptionId,
      )
    ) {
      throw new RpcError(RpcStatus.NOT_FOUND, "Delivery not found in this publication page");
    }
  }
  if (!subscriptionId) {
    const options = { afterSubscriptionId, signal };
    const page =
      filterSubscriptionId || topic || afterSubscriptionId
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
      messageId || state || afterDeliveryId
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

export type InboxWorkloadFailure = ApiFailure | "session-changed" | "unsupported";
type WorkloadPage = { workloadIds: string[]; nextPageToken: string };
export type InboxWorkloadResult = ApiResult<WorkloadPage, InboxWorkloadFailure>;

export const listInboxWorkloads = createServerOnlyFn(
  async (request: InboxWorkloadRequest): Promise<InboxWorkloadResult> => {
    const { result } = await scoped<InboxWorkloadResult>(
      request.namespace,
      async (client, signal, current) => {
        if (
          current.generation !== request.generation ||
          current.subject !== request.subject ||
          current.inboxBinding !== request.binding
        )
          return { ok: false, reason: "session-changed" };
        try {
          const value = await client.listSubscriptionWorkloads({
            pageToken: request.pageToken,
            pageSize: 50,
            signal,
          });
          return { ok: true, value };
        } catch (error) {
          if (error instanceof RpcError && error.code === RpcStatus.UNIMPLEMENTED) {
            return { ok: false, reason: "unsupported" };
          }
          throw error;
        }
      },
    );
    return result.ok ? result.value : result;
  },
);

export const applyInboxChange = createServerOnlyFn(
  async ({ change, generation, subject, binding }: InboxWrite) => {
    const { result } = await scoped<InboxWriteReceipt>(
      change.namespace,
      async (client, signal, current) => {
        if (
          generation !== current.generation ||
          binding !== current.inboxBinding ||
          (binding !== undefined && subject !== current.subject)
        )
          throw new RpcError(RpcStatus.PERMISSION_DENIED, "Inbox session changed");
        if (change.action === "register") {
          const receipt = await client.registerSubscriptionWithReceipt(
            change.topic,
            change.subscriptionId,
            change.workloadId,
            { signal },
          );
          return { action: "register", subscriptionId: receipt.subscriptionId };
        }
        const receipt = await client.publishWithReceipt(
          change.topic,
          change.messageId,
          Buffer.from(change.payload, "utf8"),
          { signal },
        );
        return { action: "publish", messageId: receipt.messageId };
      },
    );
    return result;
  },
);
