import type { inbox } from "@agent-board/sdk";

export function deliveryLabel(item: inbox.DeliverySummary) {
  return item.messageIdOmitted ? `Delivery ${item.deliveryId}` : item.messageId;
}

export function publisher(item: inbox.DeliverySummary) {
  return item.publisherSubjectIdOmitted
    ? `${item.publisherKind}: publisher ID omitted (too long)`
    : `${item.publisherKind}: ${item.publisherSubjectId}`;
}
