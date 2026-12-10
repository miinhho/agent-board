import type { Page, Request } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  foreignNamespace,
  heading,
  link,
  signIn,
  test,
  text,
  unique,
} from "./console";

const serverFunctions = "**/_serverFn/**";

function requestBody(request: Request, messageId: string) {
  const body = request.method() === "POST" ? request.postData() : null;
  return body?.includes(JSON.stringify(messageId)) ? body : null;
}

async function compose(page: Page, topic: string, messageId: string, payload: string) {
  const publishing = page.getByRole("region", { name: "Publishing", exact: true });
  await text(publishing, "Compose a message").click();
  const form = publishing.getByRole("form", { name: "Publish message" });
  await form.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await form.getByRole("textbox", { name: /^Message ID/ }).fill(messageId);
  await form.getByRole("textbox", { name: /^Payload/ }).fill(payload);
  return form;
}

test("Inbox receipt: opens the saved subscription beyond the current page", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = unique("receipt-topic");
  const subscriptionId = unique("off-page-receipt");
  for (let i = 0; i < 50; i++) {
    await operator.inbox.registerSubscription(topic, `${topic}-${i}`, "sdk-worker");
  }
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/inbox", { topic }));
  const region = page.getByRole("region", { name: "Subscriptions", exact: true });
  const table = region.getByRole("table", { name: "Inbox subscriptions" });
  await expect(table.getByRole("row")).toHaveCount(51);
  await text(region, "Assign a subscription").press("Enter");
  const form = region.getByRole("form", { name: "Register subscription" });
  await form.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await form.getByRole("textbox", { name: /^Subscription ID/ }).fill(subscriptionId);
  await form.getByRole("textbox", { name: /^Workload ID/ }).fill("sdk-worker");
  await button(form, "Register subscription").press("Enter");
  await expect(text(form, `Registered subscription ${subscriptionId}.`)).toBeVisible();
  await expect(link(region, "Next subscriptions page")).toBeVisible();
  await expect(link(table, subscriptionId)).toHaveCount(0);
  await link(form, "Open saved subscription").press("Enter");
  await expect(table.getByRole("row")).toHaveCount(2);
  await expect(table.getByRole("row", { name: new RegExp(subscriptionId) })).toContainText(
    "sdk-worker",
  );
  await expect(link(table, subscriptionId)).toBeVisible();
  await link(table, subscriptionId).press("Enter");
  await expect(heading(page, "Deliveries")).toBeVisible();
  await link(page, "Back to subscriptions").press("Enter");
  await expect(link(table, subscriptionId)).toBeFocused();
});

test("Inbox receipt: replays a dropped publication exactly and retries only verification", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = unique("receipt-publish");
  const messageId = `${unique("accepted")}배송`;
  const payload = "Payload from the deliberately dropped publication reply";
  const subscriptions = [unique("original-recipient"), unique("original-recipient")];
  for (const id of subscriptions)
    await operator.inbox.registerSubscription(topic, id, "sdk-worker");

  await signIn(page, consoleURL);
  const source = consolePath(consoleURL, "/inbox", { topic });
  await page.goto(source);
  const form = await compose(page, topic, messageId, payload);
  const writes: string[] = [];
  let committedResponse: string | undefined;
  let verificationReads = 0;
  let substituteDelivery: { from: string; to: string } | undefined;
  await page.route(serverFunctions, async (route) => {
    const body = requestBody(route.request(), messageId);
    if (!body) return route.continue();
    if (body.includes('"action"') && body.includes('"publish"')) {
      writes.push(body);
      if (writes.length === 1) {
        const response = await route.fetch();
        committedResponse = await response.text();
        return route.abort("failed");
      }
    } else if (body.includes('"publicationId"')) {
      verificationReads++;
      if (verificationReads === 1) return route.abort("failed");
      if (substituteDelivery && body.includes('"deliveryId"')) {
        const { from, to } = substituteDelivery;
        substituteDelivery = undefined;
        return route.continue({ postData: body.replace(JSON.stringify(from), JSON.stringify(to)) });
      }
    }
    return route.continue();
  });
  await button(form, "Publish message").press("Enter");
  await expect(button(form, "Retry same publication")).toBeEnabled();
  await expect(form.getByRole("textbox", { name: /^Message ID/ })).toBeDisabled();
  await expect(link(form, "Inspect observed deliveries")).toHaveCount(0);
  expect(committedResponse).toContain(messageId);
  expect(committedResponse).not.toContain(payload);
  expect(committedResponse).not.toContain(topic);
  expect(verificationReads).toBe(0);
  const accepted = await operator.inbox.listPublicationDeliveries(messageId);
  expect(accepted.deliveries.map((row) => row.subscriptionId).sort()).toEqual(
    [...subscriptions].sort(),
  );
  await operator.inbox.registerSubscription(topic, unique("late-recipient"), "sdk-worker");

  await button(form, "Retry same publication").press("Enter");
  await expect(text(form, `Publication accepted: ${messageId}.`)).toBeVisible();
  await expect(text(form, "Could not verify observed deliveries.")).toBeVisible();
  await expect(link(form, "Inspect observed deliveries")).toHaveCount(0);
  expect(writes).toEqual([writes[0], writes[0]]);
  expect(verificationReads).toBe(1);
  await button(form, "Retry delivery verification").press("Enter");
  const inspect = link(form, "Inspect observed deliveries");
  await expect(inspect).toBeVisible();
  expect(writes).toHaveLength(2);
  expect(verificationReads).toBe(2);
  await expect(text(form, `Publication accepted: ${messageId}.`)).toBeVisible();
  await page.setViewportSize({ width: 390, height: 844 });
  await inspect.press("Enter");
  const region = page.getByRole("region", { name: "Observed deliveries", exact: true });
  const deliveries = region.getByRole("table", { name: "Publication deliveries" });
  await expect(region).toBeFocused();
  await expect(deliveries.getByRole("row")).toHaveCount(3);
  await expect(deliveries.getByRole("link")).toHaveText(
    accepted.deliveries.map((row) => row.deliveryId),
  );
  const first = accepted.deliveries[0];
  await link(deliveries, first.deliveryId).press("Enter");
  await expect(page.getByRole("region", { name: messageId, exact: true })).toBeFocused();
  await expect(heading(page, messageId)).toBeVisible();
  await expect(text(page.getByRole("region", { name: "Payload preview" }), payload)).toBeVisible();
  await link(page, "Back to publication deliveries").press("Enter");
  await expect(link(deliveries, first.deliveryId)).toBeVisible();
  const otherMessage = unique("different-publication");
  await operator.inbox.publish(topic, otherMessage, Buffer.from("Unrelated payload"));
  const {
    deliveries: [otherDelivery],
  } = await operator.inbox.searchDeliveries(first.subscriptionId, { messageId: otherMessage });
  if (!otherDelivery) throw new Error("Missing the other publication's delivery");
  substituteDelivery = { from: first.deliveryId, to: otherDelivery.deliveryId };
  await link(deliveries, first.deliveryId).press("Enter");
  await expect(
    text(page, "This Inbox item was not found in the selected namespace."),
  ).toBeVisible();
  await expect(page.getByRole("region", { name: "Payload preview" })).toHaveCount(0);
  await link(page, "Back to publication deliveries").press("Enter");
  await expect(link(deliveries, first.deliveryId)).toBeVisible();
  await link(region, "Back to Inbox").press("Enter");
  await expect(page).toHaveURL(source);
  await expect(text(form, `Publication accepted: ${messageId}.`)).toBeVisible();
  expect(writes).toHaveLength(2);

  await page.setViewportSize({ width: 1280, height: 900 });
  await page.getByRole("combobox", { name: "Namespace", exact: true }).click();
  await page.getByRole("option", { name: foreignNamespace, exact: true }).click();
  await expect(page).toHaveURL((url) => url.searchParams.get("namespace") === foreignNamespace);
  await expect(text(page, `Publication accepted: ${messageId}.`)).toHaveCount(0);
});

test("Inbox receipt: zero recipients stay distinct from an unknown publication", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = unique("empty-topic");
  const messageId = unique("known-empty");
  const unknown = unique("unknown-publication");
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/inbox"));
  const form = await compose(page, topic, messageId, "");
  let writes = 0;
  let reads = 0;
  await page.route(serverFunctions, async (route) => {
    const body = requestBody(route.request(), messageId);
    if (body?.includes('"publicationId"')) {
      // Exercise the real Inbox NotFound mapping without replacing the server response.
      if (++reads === 1) {
        return route.continue({
          postData: body.replace(JSON.stringify(messageId), JSON.stringify(unknown)),
        });
      }
    } else if (body?.includes('"action"') && body.includes('"publish"')) {
      writes++;
    }
    return route.continue();
  });
  await button(form, "Publish message").press("Enter");
  await expect(text(form, `Publication accepted: ${messageId}.`)).toBeVisible();
  await expect(text(form, "Publication not found by delivery verification.")).toBeVisible();
  await expect(link(form, "Inspect observed deliveries")).toHaveCount(0);
  await operator.inbox.registerSubscription(topic, unique("late-empty-recipient"), "sdk-worker");
  await button(form, "Retry delivery verification").press("Enter");
  await expect(text(form, "No recipients for this publication.")).toBeVisible();
  await expect(text(form, `Publication accepted: ${messageId}.`)).toBeVisible();
  await expect(link(form, "Inspect observed deliveries")).toHaveCount(0);
  expect(writes).toBe(1);
  expect(reads).toBe(2);
});
