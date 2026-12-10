import {
  button,
  consolePath,
  expect,
  guest,
  heading,
  link,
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
