import { defaultParseSearch, defaultStringifySearch } from "@tanstack/react-router";
import { hasInvalidInboxCursor } from "./inbox-input";
import type { InboxLocation, InboxRead, InboxSearch } from "./inbox-input";

const literalKeys = {
  namespace: true,
  subscriptionId: true,
  deliveryId: true,
  afterSubscriptionId: true,
  afterDeliveryId: true,
  filterSubscriptionId: true,
  topic: true,
  messageId: true,
  state: true,
  subscriptionQuery: true,
  deliveryQuery: true,
};

// The router's default codec treats JSON-looking query strings as JSON values.
export function parseConsoleSearch(search: string): Record<string, unknown> {
  const params = new URLSearchParams(search);
  const literal: Record<string, string | string[]> = {};
  for (const key in literalKeys) {
    const values = params.getAll(key);
    if (values.length) {
      literal[key] = values.length === 1 ? values[0] : values;
      params.delete(key);
    }
  }
  return Object.assign(defaultParseSearch(params.toString()), literal);
}

export function stringifyConsoleSearch(search: Record<string, unknown>): string {
  const defaults: Record<string, unknown> = Object.create(null);
  const literal = new URLSearchParams();
  for (const [key, value] of Object.entries(search)) {
    if (Object.hasOwn(literalKeys, key) && typeof value === "string") {
      literal.set(key, value);
    } else if (Object.hasOwn(literalKeys, key) && Array.isArray(value)) {
      for (const item of value) literal.append(key, String(item));
    } else {
      defaults[key] = value;
    }
  }
  const prefix = defaultStringifySearch(defaults);
  const suffix = literal.toString();
  return suffix ? `${prefix}${prefix ? "&" : "?"}${suffix}` : prefix;
}

// Node counts both the request target and the headers in its 16 KiB budget.
// Reserve the rest of an 8 KiB target for two 1 KiB IDs (up to 6 KiB encoded),
// the namespace and delivery keys, and leave room for HTTP headers.
const inlineFilterBytes = 768;
function fitsInline(filters: Record<string, string | undefined>) {
  const params = new URLSearchParams();
  for (const [key, value] of Object.entries(filters)) {
    if (value !== undefined) {
      if (value.length > inlineFilterBytes) return false;
      params.set(key, value);
    }
  }
  return params.toString().length <= inlineFilterBytes;
}

type SubscriptionFilters = Pick<InboxSearch, "filterSubscriptionId" | "topic">;
type SubscriptionQuery = SubscriptionFilters & { namespace?: string };
type DeliveryQuery = { namespace?: string; subscriptionId?: string; messageId?: string };
// Only the browser document writes these maps. History contains the handles, not the filters.
const subscriptionQueries = new Map<string, SubscriptionQuery>();
const deliveryQueries = new Map<string, DeliveryQuery>();

export function compactInboxLocation(search: InboxLocation): InboxLocation {
  if (typeof document === "undefined") return search;
  const { namespace, filterSubscriptionId, topic, subscriptionId, messageId } = search;
  let compact = search;
  if (
    (filterSubscriptionId || topic) &&
    (search.subscriptionQuery !== undefined || !fitsInline({ filterSubscriptionId, topic }))
  ) {
    const subscriptionQuery = search.subscriptionQuery ?? crypto.randomUUID();
    if (search.subscriptionQuery === undefined) {
      subscriptionQueries.set(subscriptionQuery, { namespace, filterSubscriptionId, topic });
    }
    compact = { ...compact, filterSubscriptionId: undefined, topic: undefined, subscriptionQuery };
  }
  if (messageId && (search.deliveryQuery !== undefined || !fitsInline({ messageId }))) {
    const deliveryQuery = search.deliveryQuery ?? crypto.randomUUID();
    if (search.deliveryQuery === undefined) {
      deliveryQueries.set(deliveryQuery, { namespace, subscriptionId, messageId });
    }
    compact = { ...compact, messageId: undefined, deliveryQuery };
  }
  return compact;
}

export function restoreInboxSearch(location: InboxLocation): InboxSearch | undefined {
  if (location.subscriptionQuery === undefined && location.deliveryQuery === undefined) {
    return location;
  }
  const { subscriptionQuery, deliveryQuery, ...search } = location;
  if (subscriptionQuery !== undefined) {
    const saved = subscriptionQueries.get(subscriptionQuery);
    if (!saved || saved.namespace !== search.namespace) return;
    search.filterSubscriptionId = saved.filterSubscriptionId;
    search.topic = saved.topic;
  }
  if (deliveryQuery !== undefined) {
    const saved = deliveryQueries.get(deliveryQuery);
    if (
      !saved ||
      saved.namespace !== search.namespace ||
      saved.subscriptionId !== search.subscriptionId
    ) {
      return;
    }
    search.messageId = saved.messageId;
  }
  return search;
}

export function inboxReadRequest(location: InboxLocation): InboxRead {
  const search = restoreInboxSearch(location);
  const { namespace } = location;
  if (!search) return { namespace, issue: "query-expired" };
  if (hasInvalidInboxCursor(search)) return { namespace, issue: "invalid-cursor" };
  const { subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId } = search;
  if (!subscriptionId) {
    return {
      namespace,
      afterSubscriptionId,
      filterSubscriptionId: search.filterSubscriptionId,
      topic: search.topic,
    };
  }
  if (deliveryId) return { namespace, subscriptionId, deliveryId };
  return {
    namespace,
    subscriptionId,
    afterDeliveryId,
    messageId: search.messageId,
    state: search.state,
  };
}

const escapes = { "\\": "\\\\", "\n": "\\n", "\r": "\\r" } as const;
export function showInboxFilter(value: string | undefined) {
  return (
    value?.replace(/[\\\n\r]/g, (character) => escapes[character as keyof typeof escapes]) ?? ""
  );
}

export function readInboxFilter(value: string) {
  return value.replace(/\\[\\nr]/g, (escape) =>
    escape === "\\n" ? "\n" : escape === "\\r" ? "\r" : "\\",
  );
}
