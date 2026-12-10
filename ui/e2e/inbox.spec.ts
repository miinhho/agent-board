import { button, consolePath, expect, guest, link, signIn, test, text, unique } from "./console";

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
  await text(page, "Assign a subscription").click();
  const register = page.getByRole("form", { name: "Register subscription" });
  await register.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await register.getByRole("textbox", { name: /^Subscription ID/ }).fill(subscription);
  await register.getByRole("textbox", { name: /^Workload ID/ }).fill("sdk-worker");
  await button(register, "Register subscription").click();
  await expect(link(page, subscription)).toBeVisible();

  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(consolePath(consoleURL, "/inbox"));
  await expect(
    guestPage.getByRole("alert").filter({ hasText: /inspection requires operator access/i }),
  ).toBeVisible();
  await text(guestPage, "Compose a message").click();
  const publish = guestPage.getByRole("form", { name: "Publish message" });
  await publish.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await publish.getByRole("textbox", { name: /^Message ID/ }).fill(message);
  await publish.getByRole("textbox", { name: /^Payload/ }).fill(payload);
  await button(publish, "Publish message").click();
  await expect(text(guestPage, `Published message ${message}.`)).toBeVisible();

  const { deliveries } = await operator.inbox.listDeliveries(subscription);
  expect(deliveries).toMatchObject([
    { messageId: message, publisherSubjectId: guest, state: "pending" },
  ]);
  const [{ deliveryId }] = deliveries;
  await link(page, subscription).click();
  await link(page, deliveryId).click();
  await page.reload();
  await expect(page.getByRole("definition").filter({ hasText: deliveryId })).toBeVisible();
  await expect(text(page, `user: ${guest}`)).toBeVisible();
  await expect(text(page, payload)).toBeVisible();

  const lease = await workload.inbox.claim(subscription);
  if (!lease) throw new Error("The inspected delivery was no longer claimable");
  expect(lease.deliveryId).toBe(deliveryId);
  await lease.ack();
  await page.reload();
  await expect(text(page, "acked").and(page.getByRole("definition"))).toBeVisible();
});
