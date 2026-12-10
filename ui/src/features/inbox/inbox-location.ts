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
  publicationQuery: true,
  afterPublicationDeliveryId: true,
};

// The router's default codec treats JSON-looking query strings as JSON values.
export function parseConsoleSearch(search: string): Record<string, unknown> {
  const parsed: Record<string, unknown> = defaultParseSearch(search);
  const params = new URLSearchParams(search);
  for (const key in literalKeys) {
    if (!Object.hasOwn(parsed, key)) continue;
    const values = params.getAll(key);
    const value = values[0];
    parsed[key] =
      values.length !== 1
        ? values
        : key === "namespace" && value.startsWith('"') && value.endsWith('"')
          ? value.slice(1, -1)
          : value;
  }
  return parsed;
}

export function stringifyConsoleSearch(search: Record<string, unknown>): string {
  const encoded = defaultStringifySearch(search);
  if (!encoded) return encoded;
  const result = new URLSearchParams();
  for (const [key, encodedValue] of new URLSearchParams(encoded)) {
    const value = search[key];
    if (!Object.hasOwn(literalKeys, key)) {
      result.append(key, encodedValue);
    } else if (typeof value === "string") {
      result.append(key, value);
    } else if (Array.isArray(value) && value.length > 0) {
      for (const item of value) result.append(key, String(item));
    } else {
      result.append(key, encodedValue);
    }
  }
  return `?${result}`;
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

type QueryScope = { namespace?: string; generation: string };
type InboxQuery = QueryScope &
  (
    | { kind: "subscriptions"; filterSubscriptionId?: string; topic?: string }
    | { kind: "deliveries"; subscriptionId?: string; messageId: string }
    | { kind: "publication"; messageId: string; origin: InboxLocation }
  );

const maxRetainedEntries = 32;
const maxRetainedBytes = 8 * 1024 * 1024;
const queries = new Map<string, { query: InboxQuery; bytes: number }>();
let retainedBytes = 0;

export function clearInboxQueries() {
  queries.clear();
  retainedBytes = 0;
}

function liveQuery(location: InboxLocation, generation: string, kind: InboxQuery["kind"]) {
  const handle =
    kind === "subscriptions"
      ? location.subscriptionQuery
      : kind === "deliveries"
        ? location.deliveryQuery
        : location.publicationQuery;
  if (handle === undefined) return;
  const entry = queries.get(handle);
  const query = entry?.query;
  if (
    query?.kind === kind &&
    query.namespace === location.namespace &&
    query.generation === generation &&
    (query.kind !== "deliveries" || query.subscriptionId === location.subscriptionId)
  ) {
    return entry;
  }
}

function rememberQuery(query: InboxQuery, destination: InboxLocation) {
  const handle = crypto.randomUUID();
  const filterUnits =
    query.kind === "subscriptions"
      ? (query.filterSubscriptionId?.length ?? 0) + (query.topic?.length ?? 0)
      : query.kind === "deliveries"
        ? (query.subscriptionId?.length ?? 0) + query.messageId.length
        : query.messageId.length + stringifyConsoleSearch(query.origin).length;
  // Budget for two bytes per JavaScript code unit, including scope and handle.
  const bytes =
    2 * (filterUnits + query.generation.length + (query.namespace?.length ?? 0) + handle.length);
  // Keep the handles needed to return to this location before evicting older history.
  const subscriptions =
    query.kind !== "subscriptions"
      ? liveQuery(destination, query.generation, "subscriptions")
      : undefined;
  const deliveries =
    query.kind !== "deliveries"
      ? liveQuery(destination, query.generation, "deliveries")
      : undefined;
  const keptBytes = (subscriptions?.bytes ?? 0) + (deliveries?.bytes ?? 0);
  if (bytes + keptBytes > maxRetainedBytes) return handle;
  for (const [oldest, entry] of queries) {
    if (queries.size < maxRetainedEntries && retainedBytes + bytes <= maxRetainedBytes) break;
    if (entry === subscriptions || entry === deliveries) continue;
    queries.delete(oldest);
    retainedBytes -= entry.bytes;
  }
  queries.set(handle, { query, bytes });
  retainedBytes += bytes;
  return handle;
}

export function hasOpaqueInboxQuery({
  subscriptionQuery,
  deliveryQuery,
  publicationQuery,
}: InboxLocation) {
  return (
    subscriptionQuery !== undefined || deliveryQuery !== undefined || publicationQuery !== undefined
  );
}

export function publicationOrigin(location: InboxLocation, generation: string) {
  const saved = liveQuery(location, generation, "publication")?.query;
  return saved?.kind === "publication" ? saved.origin : undefined;
}

export function publicationInboxLocation(
  location: InboxLocation,
  generation: string,
  messageId: string,
): InboxLocation {
  const { namespace } = location;
  const origin =
    location.publicationQuery === undefined
      ? compactInboxLocation(location, generation)
      : (publicationOrigin(location, generation) ?? { namespace });
  const publicationQuery = rememberQuery(
    { kind: "publication", namespace, generation, messageId, origin },
    origin,
  );
  return { namespace, publicationQuery };
}

export function compactInboxLocation(search: InboxLocation, generation: string): InboxLocation {
  const { namespace, filterSubscriptionId, topic, subscriptionId, messageId } = search;
  let compact = search;
  if (
    (filterSubscriptionId || topic) &&
    (search.subscriptionQuery !== undefined || !fitsInline({ filterSubscriptionId, topic }))
  ) {
    const subscriptionQuery =
      search.subscriptionQuery ??
      rememberQuery(
        { kind: "subscriptions", namespace, generation, filterSubscriptionId, topic },
        compact,
      );
    compact = { ...compact, filterSubscriptionId: undefined, topic: undefined, subscriptionQuery };
  }
  if (messageId && (search.deliveryQuery !== undefined || !fitsInline({ messageId }))) {
    const deliveryQuery =
      search.deliveryQuery ??
      rememberQuery(
        { kind: "deliveries", namespace, generation, subscriptionId, messageId },
        compact,
      );
    compact = { ...compact, messageId: undefined, deliveryQuery };
  }
  return compact;
}

export function restoreInboxSearch(
  location: InboxLocation,
  generation?: string,
): InboxSearch | undefined {
  if (!hasOpaqueInboxQuery(location)) return location;
  if (!generation) return;
  const { subscriptionQuery, deliveryQuery, publicationQuery, ...rest } = location;
  const search: InboxSearch = rest;
  if (publicationQuery !== undefined) {
    const saved = liveQuery(location, generation, "publication")?.query;
    if (saved?.kind !== "publication") return;
    search.publicationId = saved.messageId;
  }
  if (subscriptionQuery !== undefined) {
    const saved = liveQuery(location, generation, "subscriptions")?.query;
    if (saved?.kind !== "subscriptions") return;
    search.filterSubscriptionId = saved.filterSubscriptionId;
    search.topic = saved.topic;
  }
  if (deliveryQuery !== undefined) {
    const saved = liveQuery(location, generation, "deliveries")?.query;
    if (saved?.kind !== "deliveries") return;
    search.messageId = saved.messageId;
  }
  return search;
}

export function inboxReadRequest(location: InboxLocation, generation?: string): InboxRead {
  const search = restoreInboxSearch(location, generation);
  const { namespace } = location;
  if (!search) return { namespace, issue: "query-expired" };
  if (hasInvalidInboxCursor(search)) return { namespace, issue: "invalid-cursor" };
  const scope = { namespace, generation: hasOpaqueInboxQuery(location) ? generation : undefined };
  const { subscriptionId, deliveryId, afterSubscriptionId, afterDeliveryId } = search;
  if (search.publicationId) {
    return {
      ...scope,
      publicationId: search.publicationId,
      afterPublicationDeliveryId: search.afterPublicationDeliveryId,
      ...(deliveryId ? { subscriptionId, deliveryId } : {}),
    };
  }
  if (!subscriptionId) {
    return {
      ...scope,
      afterSubscriptionId,
      filterSubscriptionId: search.filterSubscriptionId,
      topic: search.topic,
    };
  }
  if (deliveryId) return { ...scope, subscriptionId, deliveryId };
  return {
    ...scope,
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
