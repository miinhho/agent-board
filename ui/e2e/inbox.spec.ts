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
  await button(publish, "Publish message").click();
  await expect(text(guestPage, `Published message ${message}.`)).toBeVisible();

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
    consolePath(consoleURL, "/inbox", { subscriptionId: subscription, afterDeliveryId }),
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
  const idFilter = subscriptionFilters.getByRole("textbox", { name: "Subscription ID", exact: true });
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
  invalidPage.searchParams.set("afterDeliveryId", "not-a-delivery-cursor");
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
  await outcome.click();
  await page.getByRole("option", { name: "rejected", exact: true }).click();
  await button(deliveryFilters, "Search deliveries").click();
  await expect(link(deliveries, rejected)).toBeVisible();
  await expect(messageLink).not.toBeVisible();
  await link(deliveries, rejected).press("Enter");
  const properties = page.getByRole("region", { name: "Message properties", exact: true });
  await expect(text(properties, "rejected")).toBeVisible();
  await expect(text(properties, rejectionReason)).toBeVisible();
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
