import {
  button,
  consolePath,
  expect,
  guest,
  heading,
  link,
  owner,
  signIn,
  test,
  text,
  unique,
} from "./console";

test("Inbox: inspect a guest delivery without consuming the workload lease", async ({
  page,
  guestPage,
  consoleURL,
  operator,
  workload,
}) => {
  const topic = unique("events");
  const subscription = unique("subscription");
  const message = unique("message");
  const payload = `Payload for ${message}`;
  await signIn(page, consoleURL);
  await link(page, "Inbox").click();
  const subscriptions = page.getByRole("region", { name: "Subscriptions", exact: true });
  await text(subscriptions, "Assign a subscription").click();
  const register = subscriptions.getByRole("form", { name: "Register subscription" });
  await register.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await register.getByRole("textbox", { name: /^Subscription ID/ }).fill(subscription);
  await register.getByRole("textbox", { name: /^Workload ID/ }).fill("sdk-worker");
  await button(register, "Register subscription").click();
  await link(register, "Open saved subscription").press("Enter");
  const subscriptionLink = link(subscriptions, subscription);
  await expect(subscriptionLink).toBeVisible();

  const earlierMessage = unique("earlier");
  await operator.inbox.publish(topic, earlierMessage, Buffer.from("Earlier delivery"));
  const earlierLease = await workload.inbox.claim(subscription);
  if (!earlierLease) throw new Error("No earlier delivery to use as the page cursor");
  await earlierLease.ack();
  const afterDeliveryId = earlierLease.deliveryId;

  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(consolePath(consoleURL, "/inbox"));
  await expect(
    guestPage.getByRole("alert").filter({ hasText: /inspection requires operator access/i }),
  ).toBeVisible();
  const publishing = guestPage.getByRole("region", { name: "Publishing", exact: true });
  await text(publishing, "Compose a message").click();
  const publish = publishing.getByRole("form", { name: "Publish message" });
  await publish.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await publish.getByRole("textbox", { name: /^Message ID/ }).fill(message);
  await publish.getByRole("textbox", { name: /^Payload/ }).fill(payload);
  const deniedVerification = guestPage.waitForResponse(
    (response) =>
      response.url().includes("/_serverFn/") &&
      Boolean(response.request().postData()?.includes('"publicationId"')),
  );
  await button(publish, "Publish message").click();
  await expect(text(guestPage, `Publication accepted: ${message}.`)).toBeVisible();
  expect(await (await deniedVerification).text()).toContain("denied");
  await expect(link(publish, "Inspect observed deliveries")).toHaveCount(0);

  const { deliveries } = await operator.inbox.listDeliveries(subscription, { afterDeliveryId });
  expect(deliveries).toMatchObject([
    { messageId: message, publisherSubjectId: guest, state: "pending" },
  ]);
  const [{ deliveryId }] = deliveries;
  await subscriptionLink.press("Enter");
  const deliveriesRegion = page.getByRole("region", { name: "Deliveries", exact: true });
  const messageLink = link(deliveriesRegion, message);
  const readOnly = "Read-only inspection. Viewing does not claim or acknowledge a delivery.";
  await expect(deliveriesRegion).toBeFocused();
  await expect(text(deliveriesRegion, readOnly)).toBeVisible();
  await expect(link(deliveriesRegion, earlierMessage)).toBeVisible();
  await page.goto(
    consolePath(consoleURL, "/inbox", {
      filterSubscriptionId: subscription,
      subscriptionId: subscription,
      afterDeliveryId,
    }),
  );
  await expect(link(deliveriesRegion, earlierMessage)).not.toBeVisible();
  await messageLink.press("Enter");
  await expect(heading(page, message)).toBeVisible();
  await page.reload();
  await expect(heading(page, message)).toBeVisible();
  await expect(text(page, readOnly)).toBeVisible();
  const properties = page.getByRole("region", { name: "Message properties", exact: true });
  await expect(properties.getByRole("definition").filter({ hasText: deliveryId })).toBeVisible();
  await expect(text(properties, `user: ${guest}`)).toBeVisible();
  await expect(text(properties, "pending")).toBeVisible();
  await expect(text(page.getByRole("region", { name: "Payload preview" }), payload)).toBeVisible();

  await link(page, "Back to deliveries").press("Enter");
  await expect(messageLink).toBeFocused();
  await expect(page).toHaveURL((url) => {
    return (
      url.searchParams.get("subscriptionId") === subscription &&
      url.searchParams.get("afterDeliveryId") === afterDeliveryId &&
      !url.searchParams.has("deliveryId")
    );
  });
  await link(page, "Back to subscriptions").press("Enter");
  await expect(subscriptionLink).toBeFocused();
  await subscriptionLink.press("Enter");
  await messageLink.press("Enter");
  await expect(heading(page, message)).toBeVisible();

  const lease = await workload.inbox.claim(subscription);
  if (!lease) throw new Error("The inspected delivery was no longer claimable");
  expect(lease.deliveryId).toBe(deliveryId);
  await lease.ack();
  await page.reload();
  await expect(text(page, "acked").and(page.getByRole("definition"))).toBeVisible();
});

test("Inbox: search beyond the first page and return to the exact source", async ({
  page,
  guestPage,
  consoleURL,
  operator,
  workload,
}) => {
  const group = unique("group");
  const topic = unique("single-topic");
  const subscription = `${group}-target`;
  const message = unique("target-message");
  const rejected = `${message}-predecessor`;
  const rejectionReason = "Fixture rejected this predecessor";
  for (let i = 0; i < 51; i++) {
    const id = `${group}-${String(i).padStart(2, "0")}`;
    await operator.inbox.registerSubscription(group, id, "sdk-worker");
  }
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  const { subscriptions: firstSubscriptions } = await operator.inbox.listSubscriptions();
  expect(firstSubscriptions.some((item) => item.subscriptionId === subscription)).toBe(false);

  for (let i = 0; i < 49; i++) {
    await operator.inbox.publish(topic, `${message}-${i}`, Buffer.from("Earlier delivery"));
  }
  await operator.inbox.publish(topic, rejected, Buffer.from("Rejected later by the workload"));
  await operator.inbox.publish(topic, message, Buffer.from("Off-page payload"));
  const firstDeliveries = await operator.inbox.listDeliveries(subscription);
  expect(firstDeliveries.deliveries.some((item) => item.messageId === message)).toBe(false);
  const {
    deliveries: [target],
  } = await operator.inbox.listDeliveries(subscription, {
    afterDeliveryId: firstDeliveries.nextAfterDeliveryId,
  });
  expect(target).toMatchObject({ messageId: message, state: "pending" });

  await signIn(page, consoleURL);
  await link(page, "Inbox").click();
  const subscriptions = page.getByRole("region", { name: "Subscriptions", exact: true });
  const subscriptionFilters = subscriptions.getByRole("form", { name: "Filter subscriptions" });
  const topicFilter = subscriptionFilters.getByRole("textbox", { name: "Topic", exact: true });
  const idFilter = subscriptionFilters.getByRole("textbox", {
    name: "Subscription ID",
    exact: true,
  });
  await topicFilter.fill(group);
  await topicFilter.press("Enter");
  await expect(page).toHaveURL((url) => url.searchParams.get("topic") === group);
  await link(subscriptions, "Next subscriptions page").click();
  const subscriptionPage = page.url();
  expect(new URL(subscriptionPage).searchParams.get("afterSubscriptionId")).toBe(`${group}-49`);
  const offPageGroupMember = link(subscriptions, `${group}-50`);
  await offPageGroupMember.press("Enter");
  await link(page, "Back to subscriptions").press("Enter");
  await expect(page).toHaveURL(subscriptionPage);
  await expect(offPageGroupMember).toBeFocused();

  await topicFilter.fill(`${topic}-nonmatching`);
  await idFilter.fill(subscription);
  await button(subscriptionFilters, "Search subscriptions").click();
  await expect(text(subscriptions, "No subscriptions match these filters.")).toBeVisible();
  await expect(page).toHaveURL(
    (url) =>
      url.searchParams.get("filterSubscriptionId") === subscription &&
      !url.searchParams.has("afterSubscriptionId"),
  );
  await topicFilter.fill("");
  await button(subscriptionFilters, "Search subscriptions").click();
  await link(subscriptions, subscription).press("Enter");

  const deliveries = page.getByRole("region", { name: "Deliveries", exact: true });
  const deliveryFilters = deliveries.getByRole("form", { name: "Filter deliveries" });
  const outcome = deliveryFilters.getByRole("combobox", { name: "Stored outcome", exact: true });
  const messageFilter = deliveryFilters.getByRole("textbox", { name: "Message ID", exact: true });
  await outcome.click();
  await page.getByRole("option", { name: "pending", exact: true }).click();
  await expect(outcome).toHaveText("pending");
  await button(deliveryFilters, "Search deliveries").click();
  await expect(page).toHaveURL((url) => url.searchParams.get("state") === "pending");
  await expect(link(deliveries, message)).not.toBeVisible();
  await link(deliveries, "Next deliveries page").click();
  const secondPage = page.url();
  expect(new URL(secondPage).searchParams.get("afterDeliveryId")).toBe(
    firstDeliveries.nextAfterDeliveryId,
  );
  const messageLink = link(deliveries, message);
  await messageLink.press("Enter");
  await expect(heading(page, message)).toBeVisible();
  await page.reload();
  await expect(
    text(page.getByRole("region", { name: "Payload preview" }), "Off-page payload"),
  ).toBeVisible();
  await link(page, "Back to deliveries").press("Enter");
  await expect(page).toHaveURL(secondPage);
  await expect(messageLink).toBeFocused();

  await messageFilter.fill(message);
  await button(deliveryFilters, "Search deliveries").click();
  await expect(messageLink).toBeVisible();
  await expect(page).toHaveURL(
    (url) =>
      url.searchParams.get("messageId") === message &&
      url.searchParams.get("state") === "pending" &&
      !url.searchParams.has("afterDeliveryId"),
  );
  const exactPage = page.url();
  const invalidPage = new URL(exactPage);
  invalidPage.searchParams.set("afterDeliveryId", "0".repeat(32));
  await page.goto(invalidPage.href);
  await expect(text(deliveries, "This Inbox page cursor is invalid.")).toBeVisible();
  await link(deliveries, "Reset to first page").press("Enter");
  const expected = new URL(exactPage);
  expected.searchParams.sort();
  await expect(page).toHaveURL((url) => {
    const actual = new URL(url);
    actual.searchParams.sort();
    return actual.href === expected.href;
  });
  await expect(messageLink).toBeVisible();

  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(exactPage);
  await expect(
    text(guestPage, "Inbox inspection requires operator access in this namespace."),
  ).toBeVisible();
  await expect(link(guestPage, message)).not.toBeVisible();

  for (const predecessor of firstDeliveries.deliveries) {
    const lease = await workload.inbox.claim(subscription);
    expect(lease?.deliveryId).toBe(predecessor.deliveryId);
    if (!lease) throw new Error("Missing predecessor");
    if (predecessor.messageId === rejected) await lease.reject(rejectionReason);
    else await lease.ack();
  }
  const lease = await workload.inbox.claim(subscription);
  expect(lease?.deliveryId).toBe(target.deliveryId);
  if (!lease) throw new Error("The original inspected delivery was no longer claimable");
  await lease.ack();

  await messageFilter.fill("");
  await outcome.press("Enter");
  const rejectedOption = page.getByRole("option", { name: "rejected", exact: true });
  await expect(rejectedOption).toBeVisible();
  await outcome.press("End");
  const rejectedOptionId = await rejectedOption.getAttribute("id");
  if (!rejectedOptionId) throw new Error("The rejected option has no accessible ID");
  await expect(outcome).toHaveAttribute("aria-activedescendant", rejectedOptionId);
  await outcome.press("Enter");
  await expect(outcome).toHaveText("rejected");
  await expect(outcome).toBeFocused();
  await button(deliveryFilters, "Search deliveries").click();
  await expect(page).toHaveURL((url) => url.searchParams.get("state") === "rejected");
  await expect(link(deliveries, rejected)).toBeVisible();
  await expect(messageLink).not.toBeVisible();
  await link(deliveries, rejected).press("Enter");
  const properties = page.getByRole("region", { name: "Message properties", exact: true });
  await expect(text(properties, "rejected")).toBeVisible();
  await expect(text(properties, rejectionReason)).toBeVisible();
});

test("Inbox: a deep second-page return keeps the focused delivery in view", async ({
  page,
  consoleURL,
  operator,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  const topic = `${unique("delivery-return")}${"x".repeat(900)}`;
  const subscription = unique("delivery-return-subscription");
  const prefix = unique("warehouse-notification");
  const message = (index: number) => `${prefix}-event-${String(index).padStart(2, "0")}`;
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  for (let i = 0; i <= 60; i++) {
    await operator.inbox.publish(topic, message(i), Buffer.from(`Warehouse event ${i}`));
  }

  await signIn(page, consoleURL);
  await button(page, "Open console navigation").click();
  await link(page, "Inbox").click();
  const topicFilter = page.getByRole("textbox", { name: "Topic", exact: true });
  await topicFilter.fill(topic);
  await topicFilter.press("Enter");
  await expect(page).toHaveURL((url) => url.searchParams.has("subscriptionQuery"));
  const sourceHandle = new URL(page.url()).searchParams.get("subscriptionQuery");
  const subscriptionLink = link(page, subscription);
  await expect(subscriptionLink).toHaveAttribute(
    "href",
    new RegExp(`[?&]subscriptionQuery=${sourceHandle}(?:&|$)`),
  );
  await subscriptionLink.press("Enter");

  const filters = page.getByRole("form", { name: "Filter deliveries" });
  await filters.getByRole("combobox", { name: "Stored outcome" }).click();
  await page.getByRole("option", { name: "pending", exact: true }).click();
  await button(filters, "Search deliveries").click();
  const next = link(page, "Next deliveries page");
  await expect(next).toHaveAttribute("href", /[?&]state=pending(?:&|$)/);
  await next.click();
  const firstOnPage = link(page, message(50));
  await expect(firstOnPage).toBeVisible();
  const secondPage = page.url();
  expect(new URL(secondPage).searchParams.get("afterDeliveryId")).toMatch(/^[0-9a-f]{32}$/);
  expect(new URL(secondPage).searchParams.get("subscriptionQuery")).toBe(sourceHandle);
  expect(new URL(secondPage).searchParams.get("state")).toBe("pending");
  const rows = page.getByRole("table", { name: "Inbox deliveries" }).getByRole("link");
  const order = Array.from({ length: 11 }, (_, i) => message(i + 50));
  await expect(rows).toHaveText(order);
  const selected = link(page, message(58));
  await expect(selected).not.toBeInViewport();

  for (const method of ["keyboard", "pointer"] as const) {
    if (method === "keyboard") await selected.press("Enter");
    else await selected.click();
    await expect(heading(page, message(58))).toBeVisible();
    const back = link(page, "Back to deliveries");
    if (method === "keyboard") await back.press("Enter");
    else await back.click();
    await expect(page).toHaveURL(secondPage);
    await expect(rows).toHaveText(order);
    await expect(selected).toBeFocused();
    await expect(selected).toBeInViewport({ ratio: 0.5 });
  }
  await page.keyboard.press("Tab");
  await expect(link(page, message(59))).toBeFocused();

  await selected.scrollIntoViewIfNeeded();
  const scrollBeforeDetail = await page.evaluate(() => scrollY);
  expect(scrollBeforeDetail).toBeGreaterThan(0);
  await selected.press("Enter");
  await expect(heading(page, message(58))).toBeVisible();
  await page.goBack();
  await expect(page).toHaveURL(secondPage);
  await expect(rows).toHaveText(order);
  await expect.poll(() => page.evaluate(() => scrollY)).toBe(scrollBeforeDetail);
});

test("Inbox: literal URLs and escaped filters return distinct deliveries", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = "true";
  const subscription = "123";
  const decoySubscription = unique("literal-search-decoy");
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  await operator.inbox.registerSubscription("false", decoySubscription, "sdk-worker");
  const messages = ["123", "true", "1.0", "1", "batch42", "batch\n42", "batch\r42", "batch\\n42"];
  for (const [index, messageId] of messages.entries()) {
    await operator.inbox.publish(topic, messageId, Buffer.from(`Exact search fixture ${index}`));
  }
  const { deliveries: seeded } = await operator.inbox.listDeliveries(subscription);

  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/inbox", { topic }));
  const subscriptionTable = page.getByRole("table", { name: "Inbox subscriptions" });
  await expect(link(subscriptionTable, subscription)).toBeVisible();
  await expect(subscriptionTable.getByRole("row")).toHaveCount(2);
  await expect(link(subscriptionTable, decoySubscription)).toHaveCount(0);
  await link(subscriptionTable, subscription).press("Enter");
  await expect(page).toHaveURL(
    (url) =>
      url.searchParams.get("subscriptionId") === "123" && url.searchParams.get("topic") === "true",
  );

  const table = page.getByRole("table", { name: "Inbox deliveries" });
  const filters = page.getByRole("form", { name: "Filter deliveries" });
  const input = filters.getByRole("textbox", { name: "Message ID", exact: true });
  await expect(input).toHaveAccessibleDescription(/line break.*carriage return.*backslash/);
  await expect(table.getByRole("row")).toHaveCount(messages.length + 1);

  for (const [index, messageId, notation] of [
    [0, "123"],
    [1, "true"],
    [2, "1.0"],
    [5, "batch\n42", String.raw`batch\n42`],
    [6, "batch\r42", String.raw`batch\r42`],
    [7, "batch\\n42", String.raw`batch\\n42`],
  ] as const) {
    if (notation) {
      await input.fill(notation);
      await input.press("Enter");
    } else {
      await page.goto(
        consolePath(consoleURL, "/inbox", { subscriptionId: subscription, messageId }),
      );
    }
    await expect(page).toHaveURL((url) => url.searchParams.get("messageId") === messageId);
    const expected = seeded.find((delivery) => delivery.messageId === messageId);
    if (!expected) throw new Error(`Missing fixture delivery ${index}`);
    const match = table
      .getByRole("link")
      .and(table.locator(`[href*="deliveryId=${expected.deliveryId}"]`));
    await expect(match).toBeVisible();
    await expect(table.getByRole("row")).toHaveCount(2);
    const searchedURL = page.url();
    await match.press("Enter");
    await expect(page).toHaveURL(
      (url) => url.searchParams.get("deliveryId") === expected.deliveryId,
    );
    await expect(
      text(page.getByRole("region", { name: "Payload preview" }), `Exact search fixture ${index}`),
    ).toBeVisible();
    await link(page, "Back to deliveries").press("Enter");
    await expect(page).toHaveURL(searchedURL);
    await expect(match).toBeFocused();
    await expect(input).toHaveValue(notation ?? messageId);
  }

  const forwardedCursors: string[] = [];
  page.on("request", (request) => {
    if (
      request.url().includes("/_serverFn/") &&
      (request.url().includes("afterDeliveryId") || request.postData()?.includes("afterDeliveryId"))
    ) {
      forwardedCursors.push(request.method());
    }
  });
  for (const afterDeliveryId of ["123", "7".repeat(3_200)]) {
    forwardedCursors.length = 0;
    const response = await page.goto(
      consolePath(consoleURL, "/inbox", {
        subscriptionId: subscription,
        messageId: "1.0",
        afterDeliveryId,
      }),
    );
    expect(response?.status()).toBe(200);
    await expect(text(page, "This Inbox page cursor is invalid.")).toBeVisible();
    expect(forwardedCursors).toEqual([]);
    await expect(table).toHaveCount(0);
    await link(page, "Reset to first page").press("Enter");
    await expect(page).toHaveURL(
      (url) =>
        url.searchParams.get("messageId") === "1.0" && !url.searchParams.has("afterDeliveryId"),
    );
    await expect(table.getByRole("link")).toHaveText("1.0");
  }
});

test("Inbox: oversized filters use POST and keep their exact source under eviction", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = `${unique("long-topic")}${"&".repeat(6_000)}`;
  const subscription = unique("long-filter-subscription");
  const messageId = `${unique("long-message")}${"m".repeat(20 * 1024)}`;
  const decoy = unique("long-filter-decoy");
  const earlierSearches = Array.from({ length: 32 }, (_, i) => `cycling-${i}-${"c".repeat(800)}`);
  const payload = "The delivery with the long exact message ID";
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  await operator.inbox.publish(topic, decoy, Buffer.from("Decoy delivery"));
  await operator.inbox.publish(topic, messageId, Buffer.from(payload));
  for (const earlier of earlierSearches) {
    await operator.inbox.publish(topic, earlier, Buffer.from("Earlier search"));
  }
  const {
    deliveries: [target],
  } = await operator.inbox.searchDeliveries(subscription, { messageId });
  expect(target).toMatchObject({ messageIdOmitted: true });

  await signIn(page, consoleURL);
  await link(page, "Inbox").click();
  const subscriptionFilters = page.getByRole("form", { name: "Filter subscriptions" });
  const topicInput = subscriptionFilters.getByRole("textbox", { name: "Topic", exact: true });
  await topicInput.fill(topic);
  await topicInput.press("Enter");
  const subscriptionLink = link(page, subscription);
  await expect(
    page.getByRole("table", { name: "Inbox subscriptions" }).getByRole("row"),
  ).toHaveCount(2);
  await expect(page).toHaveURL(
    (url) => url.searchParams.has("subscriptionQuery") && !url.searchParams.has("topic"),
  );
  const subscriptionsURL = page.url();
  const sourceHandle = new URL(subscriptionsURL).searchParams.get("subscriptionQuery");
  await expect(subscriptionLink).toHaveAttribute(
    "href",
    new RegExp(`[?&]subscriptionQuery=${sourceHandle}(?:&|$)`),
  );

  await subscriptionLink.press("Enter");
  const deliveryFilters = page.getByRole("form", { name: "Filter deliveries" });
  const messageInput = deliveryFilters.getByRole("textbox", { name: "Message ID", exact: true });
  const table = page.getByRole("table", { name: "Inbox deliveries" });
  await expect(link(table, decoy)).toBeVisible();
  // Cross the shared cache's 32-entry limit without leaving this subscription source.
  for (const earlier of earlierSearches) {
    await messageInput.fill(earlier);
    await messageInput.press("Enter");
    await expect(table.getByRole("row")).toHaveCount(2);
    await expect(link(table, earlier)).toBeVisible();
  }
  await messageInput.fill(messageId);
  const [request] = await Promise.all([
    page.waitForRequest((candidate) => candidate.postData()?.includes(messageId) === true),
    messageInput.press("Enter"),
  ]);
  expect(request.method()).toBe("POST");
  expect(request.postData()).toContain(messageId);
  expect(new URL(request.url()).search).toBe("");
  await expect(page).toHaveURL(
    (url) =>
      url.searchParams.get("subscriptionQuery") === sourceHandle &&
      url.searchParams.has("deliveryQuery") &&
      !url.searchParams.has("messageId") &&
      url.pathname.length + url.search.length < 512,
  );
  const deliveriesURL = page.url();
  const match = link(table, `Delivery ${target.deliveryId}`);
  await expect(table.getByRole("row")).toHaveCount(2);
  await match.press("Enter");
  await expect(text(page.getByRole("region", { name: "Payload preview" }), payload)).toBeVisible();
  await link(page, "Back to deliveries").press("Enter");
  await expect(page).toHaveURL(deliveriesURL);
  await expect(match).toBeFocused();
  await expect(messageInput).toHaveValue(messageId);
  await link(page, "Back to subscriptions").press("Enter");
  await expect(page).toHaveURL(subscriptionsURL);
  await expect(subscriptionLink).toBeFocused();
  await expect(topicInput).toHaveValue(topic);

  await page.goBack();
  await expect(page).toHaveURL(deliveriesURL);
  await expect(match).toBeVisible();
  await page.reload();
  await expect(page.getByRole("alert")).toHaveText(
    "This Inbox search has expired. Enter the filters again.",
  );
  await expect(table).toHaveCount(0);
  await expect(messageInput).toHaveValue("");
  await messageInput.fill(messageId);
  await messageInput.press("Enter");
  await expect(match).toBeVisible();
  await expect(link(table, decoy)).toHaveCount(0);
});

test("Inbox: reset an unknown unfiltered cursor for both lists", async ({
  page,
  consoleURL,
  operator,
}) => {
  const subscriptionId = unique("unfiltered-cursor");
  const messageId = unique("unfiltered-message");
  await operator.inbox.registerSubscription(subscriptionId, subscriptionId, "sdk-worker");
  await operator.inbox.publish(subscriptionId, messageId, Buffer.from("Unfiltered first page"));
  await signIn(page, consoleURL);

  await page.goto(
    consolePath(consoleURL, "/inbox", { afterSubscriptionId: unique("unknown-subscription") }),
  );
  await expect(page.getByRole("alert")).toHaveText("This Inbox page cursor is invalid.");
  await link(page, "Reset to first page").press("Enter");
  await expect(page).toHaveURL((url) => !url.searchParams.has("afterSubscriptionId"));
  await expect(page.getByRole("table", { name: "Inbox subscriptions" })).toBeVisible();

  await page.goto(
    consolePath(consoleURL, "/inbox", { subscriptionId, afterDeliveryId: "0".repeat(32) }),
  );
  await expect(page.getByRole("alert")).toHaveText("This Inbox page cursor is invalid.");
  await link(page, "Reset to first page").press("Enter");
  await expect(page).toHaveURL(
    (url) =>
      url.searchParams.get("subscriptionId") === subscriptionId &&
      !url.searchParams.has("afterDeliveryId"),
  );
  await expect(link(page, messageId)).toBeVisible();
});

for (const subject of [guest, owner]) {
  test(`Inbox: opaque history expires in the same document after signing in as ${subject}`, async ({
    page,
    context,
    consoleURL,
    operator,
  }) => {
    const topic = `${unique("previous-session")}${"x".repeat(1_024)}`;
    const subscription = unique("previous-session-subscription");
    await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
    await signIn(page, consoleURL);
    await link(page, "Inbox").click();

    const documentStart = await page.evaluate(() => performance.timeOrigin);
    const topicInput = page.getByRole("textbox", { name: "Topic", exact: true });
    await topicInput.fill(topic);
    await topicInput.press("Enter");
    await expect(link(page, subscription)).toBeVisible();
    await expect(page).toHaveURL(
      (url) => url.searchParams.has("subscriptionQuery") && !url.searchParams.has("topic"),
    );
    const opaqueURL = page.url();
    await link(page, "Execution").click();
    await expect(page).toHaveURL((url) => url.pathname === "/");

    // Replace the shared cookie without clearing the original tab's document storage.
    const replacement = await context.newPage();
    await replacement.goto(consolePath(consoleURL, "/"));
    await expect(text(replacement.getByRole("banner"), owner)).toBeVisible();
    await button(replacement, "Sign out").click();
    await expect(heading(replacement, "Sign in to Agent Board")).toBeVisible();
    await signIn(replacement, consoleURL, subject);

    const leakedRequests: string[] = [];
    page.on("request", (request) => {
      if (request.postData()?.includes(topic) || request.url().includes(topic)) {
        leakedRequests.push(request.url());
      }
    });
    await page.goBack();
    await expect(page).toHaveURL(opaqueURL);
    await expect(text(page.getByRole("banner"), subject)).toBeVisible();
    await expect(page.getByRole("alert")).toHaveText(
      "This Inbox search has expired. Enter the filters again.",
    );
    await expect(topicInput).toHaveValue("");
    await expect(link(page, subscription)).toHaveCount(0);
    expect(await page.evaluate(() => performance.timeOrigin)).toBe(documentStart);
    expect(leakedRequests).toEqual([]);
  });
}

test("Inbox: rejects an opaque POST if the session changes after verification", async ({
  page,
  context,
  consoleURL,
  operator,
}) => {
  const topic = `${unique("opaque-in-flight")}${"x".repeat(1_024)}`;
  const subscription = unique("opaque-in-flight-subscription");
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  await signIn(page, consoleURL);
  await link(page, "Inbox").click();
  const topicInput = page.getByRole("textbox", { name: "Topic", exact: true });
  const replacement = await context.newPage();
  await replacement.goto(consolePath(consoleURL, "/"));
  await expect(text(replacement.getByRole("banner"), owner)).toBeVisible();

  await page.route("**/_serverFn/**", async (route) => {
    const request = route.request();
    const data = request.postData();
    if (!data?.includes(topic)) return route.fallback();
    await button(replacement, "Sign out").click();
    await expect(heading(replacement, "Sign in to Agent Board")).toBeVisible();
    await signIn(replacement, consoleURL);

    // Send the already-built request to the live server with the replacement cookie.
    const headers = request.headers();
    delete headers.cookie;
    const response = await context.request.post(request.url(), { data, headers });
    await route.fulfill({ response });
  });
  await topicInput.fill(topic);
  await topicInput.press("Enter");
  await expect(page.getByRole("alert")).toHaveText(
    "This Inbox search has expired. Enter the filters again.",
  );
  await expect(text(page.getByRole("banner"), owner)).toBeVisible();
  await expect(topicInput).toHaveValue("");
  await expect(link(page, subscription)).toHaveCount(0);
});

test("Inbox: a read outage is not an empty search or denial", async ({
  page,
  inboxUnavailableURL,
}) => {
  await signIn(page, inboxUnavailableURL);
  await page.goto(consolePath(inboxUnavailableURL, "/inbox", { topic: unique("outage") }));
  await expect(text(page.getByRole("banner"), owner)).toBeVisible();
  const subscriptions = page.getByRole("region", { name: "Subscriptions", exact: true });
  await expect(subscriptions.getByRole("alert")).toHaveText("Inbox is unavailable. Try again.");
  await expect(button(subscriptions, "Try again")).toBeVisible();
  await expect(text(subscriptions, "No subscriptions match these filters.")).not.toBeVisible();
  await expect(
    text(subscriptions, "Inbox inspection requires operator access in this namespace."),
  ).not.toBeVisible();
});
