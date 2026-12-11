import { afterEach, describe, expect, it } from "vitest";
import { inboxLocation } from "./inbox-input";
import {
  clearInboxQueries,
  compactInboxLocation,
  inboxReadRequest,
  parseConsoleSearch,
  publicationInboxLocation,
  publicationOrigin,
  readInboxFilter,
  showInboxFilter,
  stringifyConsoleSearch,
} from "./inbox-location";

function readRequest(search: string) {
  return inboxReadRequest(inboxLocation.parse(parseConsoleSearch(search)));
}

describe("Inbox exact filter locations", () => {
  it("preserves the literal form of external URL values and generated links", () => {
    const query = "?namespace=123&subscriptionId=true&messageId=1.0&filterSubscriptionId=001";
    const parsed = parseConsoleSearch(query);
    expect(parsed).toEqual({
      namespace: "123",
      subscriptionId: "true",
      messageId: "1.0",
      filterSubscriptionId: "001",
    });
    expect(new URLSearchParams(stringifyConsoleSearch(parsed)).get("messageId")).toBe("1.0");
    expect(readRequest(query)).toMatchObject({
      namespace: "123",
      subscriptionId: "true",
      messageId: "1.0",
    });
    expect(readRequest("?namespace=ops&topic=true&afterSubscriptionId=123")).toMatchObject({
      topic: "true",
      afterSubscriptionId: "123",
    });
  });

  it.each(["123", "true", "false", "null", "1e6"])(
    "accepts classic quoted namespace %s without unquoting exact filters or reordering keys",
    (namespace) => {
      const query = `?namespace=%22${namespace}%22&topic=%22true%22&subscriptionId=%22123%22`;
      expect(stringifyConsoleSearch(parseConsoleSearch(query))).toBe(
        `?namespace=${namespace}&topic=%22true%22&subscriptionId=%22123%22`,
      );
    },
  );

  it("preserves shared deep-link parameter order around literal filters", () => {
    const sandbox = "?namespace=ops&workspace=WORKSPACE";
    expect(stringifyConsoleSearch(parseConsoleSearch(sandbox))).toBe(sandbox);
    const inbox = "?namespace=ops&topic=1.0&afterSubscriptionId=first&afterSubscriptionId=second";
    expect(stringifyConsoleSearch(parseConsoleSearch(inbox))).toBe(inbox);
    expect(readRequest(inbox)).toEqual({ namespace: "ops", issue: "invalid-cursor" });
  });

  it.each(["123", "", "a".repeat(2_048), "x&afterDeliveryId=y"])(
    "rejects a malformed delivery cursor without sending it",
    (cursor) => {
      expect(readRequest(`?namespace=ops&subscriptionId=sub&afterDeliveryId=${cursor}`)).toEqual({
        namespace: "ops",
        issue: "invalid-cursor",
      });
    },
  );

  it("rejects subscription cursors by UTF-8 bytes, not UTF-16 length", () => {
    const value = "💾".repeat(256);
    const search = new URLSearchParams({ namespace: "ops", afterSubscriptionId: value });
    expect(readRequest(search.toString())).toMatchObject({ afterSubscriptionId: value });
    search.set("afterSubscriptionId", `${value}x`);
    expect(readRequest(search.toString())).toEqual({ namespace: "ops", issue: "invalid-cursor" });
  });

  it("does not turn a missing document query into an unfiltered read", () => {
    expect(readRequest("?namespace=ops&subscriptionId=sub&deliveryQuery=missing")).toEqual({
      namespace: "ops",
      issue: "query-expired",
    });
  });
});

describe("Document-only Inbox queries", () => {
  const scope = { namespace: "ops" };
  const generation = "owner-session";
  const expired = { ...scope, issue: "query-expired" };

  afterEach(clearInboxQueries);

  it("requires the verified generation and expires a cleared handle even for its original owner", () => {
    const topic = "x".repeat(1_024);
    const location = compactInboxLocation({ ...scope, topic }, generation);
    expect(inboxReadRequest(location, generation)).toMatchObject({ ...scope, topic, generation });
    expect(inboxReadRequest(location)).toEqual(expired);
    expect(inboxReadRequest(location, "replacement-session")).toEqual(expired);
    clearInboxQueries();
    expect(inboxReadRequest(location, generation)).toEqual(expired);
  });

  it("only restores publication identity and return location in the original namespace and session", () => {
    const topic = "a".repeat(900);
    const source = compactInboxLocation(
      { ...scope, topic, afterSubscriptionId: "anchor" },
      generation,
    );
    const publicationId = "배송".repeat(500);
    const location = publicationInboxLocation(source, generation, publicationId);
    const cursor = "a".repeat(32);
    const page = { ...location, afterPublicationDeliveryId: cursor };
    expect(stringifyConsoleSearch(page)).not.toContain(encodeURIComponent(publicationId));
    expect(inboxReadRequest(page, generation)).toEqual({
      ...scope,
      publicationId,
      afterPublicationDeliveryId: cursor,
      generation,
    });
    expect(publicationOrigin(page, generation)).toEqual(source);
    expect(inboxReadRequest(source, generation)).toMatchObject({
      topic,
      afterSubscriptionId: "anchor",
    });
    expect(inboxReadRequest({ ...page, afterPublicationDeliveryId: "" }, generation)).toEqual({
      ...scope,
      issue: "invalid-cursor",
    });
    expect(inboxReadRequest(page)).toEqual(expired);
    expect(publicationOrigin(page, "replacement-session")).toBeUndefined();
    expect(inboxReadRequest(page, "replacement-session")).toEqual(expired);
    expect(inboxReadRequest({ ...page, namespace: "other" }, generation)).toEqual({
      namespace: "other",
      issue: "query-expired",
    });
    clearInboxQueries();
    expect(inboxReadRequest(page, generation)).toEqual(expired);
  });

  it("shares the retained entry limit between subscriptions and deliveries", () => {
    const topic = "x".repeat(1_024);
    const oldest = compactInboxLocation({ ...scope, topic }, generation);
    const delivery = { ...scope, subscriptionId: "sub", messageId: topic };
    for (let i = 0; i < 31; i++) compactInboxLocation(delivery, generation);
    expect(inboxReadRequest(oldest, generation)).toMatchObject({ topic });
    const newest = compactInboxLocation(delivery, generation);
    expect(inboxReadRequest(oldest, generation)).toEqual(expired);
    expect(inboxReadRequest(newest, generation)).toMatchObject(delivery);
  });

  it("keeps the live subscription source while evicting obsolete delivery searches", () => {
    const topic = "x".repeat(1_024);
    const source = compactInboxLocation({ ...scope, topic }, generation);
    const delivery = { ...source, subscriptionId: "sub" };
    const oldest = compactInboxLocation({ ...delivery, messageId: `old-${topic}` }, generation);
    for (let i = 0; i < 30; i++)
      compactInboxLocation({ ...delivery, messageId: `${i}-${topic}` }, generation);
    const messageId = `new-${topic}`;
    const newest = compactInboxLocation({ ...delivery, messageId }, generation);
    expect(inboxReadRequest(oldest, generation)).toEqual(expired);
    expect(inboxReadRequest(newest, generation)).toMatchObject({ messageId });
    expect(inboxReadRequest(source, generation)).toMatchObject({ topic });
  });

  it("evicts retained text before the combined byte budget is exceeded", () => {
    const topic = "한".repeat(2 * 1024 * 1024 + 1);
    const oldest = compactInboxLocation({ ...scope, topic }, generation);
    expect(inboxReadRequest(oldest, generation).topic).toBe(topic);
    const delivery = { ...scope, subscriptionId: "sub", messageId: topic };
    const newest = compactInboxLocation(delivery, generation);
    expect(inboxReadRequest(oldest, generation)).toEqual(expired);
    expect(inboxReadRequest(newest, generation).messageId).toBe(topic);
  });

  it("expires a destination that cannot fit with its source without evicting live searches", () => {
    const topic = "한".repeat(2 * 1024 * 1024 + 1);
    const source = compactInboxLocation({ ...scope, topic }, generation);
    const delivery = { ...source, subscriptionId: "sub" };
    const messageId = "x".repeat(1_500_000);
    const oldest = compactInboxLocation({ ...delivery, messageId }, generation);
    const newest = compactInboxLocation({ ...delivery, messageId: `${messageId}2` }, generation);
    expect(inboxReadRequest(oldest, generation)).toEqual(expired);
    expect(inboxReadRequest(newest, generation).messageId).toBe(`${messageId}2`);

    const tooLarge = compactInboxLocation({ ...delivery, messageId: topic }, generation);
    expect(inboxReadRequest(tooLarge, generation)).toEqual(expired);
    expect(inboxReadRequest(newest, generation).messageId).toBe(`${messageId}2`);
    expect(inboxReadRequest(source, generation).topic).toBe(topic);
  });
});

describe("Inbox filter entry", () => {
  it("keeps CR, LF and literal backslashes distinct in the form and URL", () => {
    const value = "prefix\r\nline\\n\\r\\";
    const notation = String.raw`prefix\r\nline\\n\\r\\`;
    expect(showInboxFilter(value)).toBe(notation);
    expect(readInboxFilter(notation)).toBe(value);
    const query = stringifyConsoleSearch({
      namespace: "ops",
      subscriptionId: "sub",
      messageId: value,
    });
    expect(readRequest(query)).toMatchObject({ messageId: value });
  });
});
