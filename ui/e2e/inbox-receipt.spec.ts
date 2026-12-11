import type { Page, Request } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  expectAccount,
  guest,
  heading,
  link,
  signIn,
  signOut,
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
  await text(publishing, "Compose a message").press("Enter");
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
  const topic = `${unique("receipt-publish")}${"x".repeat(800)}`;
  const messageId = `${unique("accepted")}배송`;
  const payload = "Payload from the deliberately dropped publication reply";
  const subscriptions = [unique("original-recipient"), unique("original-recipient")];
  for (const id of subscriptions)
    await operator.inbox.registerSubscription(topic, id, "sdk-worker");

  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/inbox"));
  const topicFilter = page
    .getByRole("form", { name: "Filter subscriptions" })
    .getByRole("textbox", { name: "Topic", exact: true });
  const writes: string[] = [];
  let committedResponse: string | undefined;
  let verificationReads = 0;
  let substituteDelivery: { from: string; to: string } | undefined;
  let releaseFilter!: () => void;
  const filterGate = new Promise<void>((resolve) => {
    releaseFilter = resolve;
  });
  let holdFilter = true;
  let filterReceived!: () => void;
  const filterRequested = new Promise<void>((resolve) => {
    filterReceived = resolve;
  });
  await page.route(serverFunctions, async (route) => {
    const request = route.request();
    if (
      holdFilter &&
      request.postData()?.includes(JSON.stringify(topic)) &&
      !requestBody(request, messageId)
    ) {
      holdFilter = false;
      filterReceived();
      await filterGate;
    }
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
  await topicFilter.fill(topic);
  await topicFilter.press("Enter");
  await expect(page).toHaveURL((url) => url.searchParams.has("subscriptionQuery"));
  const source = page.url();
  const form = await compose(page, topic, messageId, payload)
    .then(async (form) => {
      await filterRequested;
      await expect(form.getByRole("textbox", { name: /^Payload/ })).toBeFocused();
      return form;
    })
    .finally(releaseFilter);
  await expect(
    link(page.getByRole("table", { name: "Inbox subscriptions" }), subscriptions[0]),
  ).toHaveAttribute("href", /[?&]subscriptionQuery=/);
  await expect(form.getByRole("textbox", { name: /^Payload/ })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(button(form, "Publish message")).toBeFocused();
  await page.keyboard.press("Enter");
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

  const receipt = form.locator("output").filter({ hasText: `Publication accepted: ${messageId}.` });
  const verifyAgain = button(form, "Retry delivery verification");
  await button(form, "Retry same publication").press("Enter");
  await expect(text(form, "Could not verify observed deliveries.")).toBeVisible();
  await expect(receipt).toBeFocused();
  const measureReceipt = () =>
    receipt.evaluate((element) => {
      const { outlineWidth, outlineOffset, outlineStyle } = getComputedStyle(element);
      const { top, right, bottom, left } = element.getBoundingClientRect();
      const ring = Math.max(0, parseFloat(outlineWidth) + parseFloat(outlineOffset));
      return {
        top,
        right,
        bottom,
        left,
        ring,
        viewport: { width: innerWidth, height: innerHeight },
        focusedRing: element.matches(":focus-visible") && outlineStyle !== "none" && ring > 0,
        viewportContainsRing:
          top >= ring && bottom + ring <= innerHeight && left >= ring && right + ring <= innerWidth,
      };
    });
  await expect
    .poll(measureReceipt)
    .toMatchObject({ focusedRing: true, viewportContainsRing: true });
  await test.info().attach("accepted receipt focus bounds", {
    body: JSON.stringify(await measureReceipt()),
    contentType: "application/json",
  });
  await expect(link(form, "Inspect observed deliveries")).toHaveCount(0);
  expect(writes).toEqual([writes[0], writes[0]]);
  expect(verificationReads).toBe(1);
  await page.keyboard.press("Tab");
  await expect(verifyAgain).toBeFocused();
  await page.keyboard.press("Enter");
  const inspect = link(form, "Inspect observed deliveries");
  await expect(inspect).toBeVisible();
  expect(writes).toHaveLength(2);
  expect(verificationReads).toBe(2);
  await expect(receipt).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(inspect).toBeFocused();
  await expect(inspect).toBeInViewport({ ratio: 0.9 });
  await page.keyboard.press("Enter");
  const region = page.getByRole("region", { name: "Observed deliveries", exact: true });
  const deliveries = region.getByRole("table", { name: "Publication deliveries" });
  await expect(region).toBeFocused();
  await expect(deliveries.getByRole("row")).toHaveCount(3);
  await expect(deliveries.getByRole("link")).toHaveText(
    accepted.deliveries.map((row) => row.deliveryId),
  );
  await expect(
    deliveries.getByRole("columnheader", { name: "Subscription", exact: true }),
  ).toHaveCount(0);
  for (const { deliveryId, subscriptionId } of accepted.deliveries) {
    const row = deliveries.getByRole("row").filter({ has: link(page, deliveryId) });
    await expect(text(row, `Subscription: ${subscriptionId}`)).toBeVisible();
  }
  const outcomes = deliveries.getByRole("cell", { name: "pending", exact: true });
  await expect(outcomes).toHaveCount(accepted.deliveries.length);
  for (const outcome of [
    deliveries.getByRole("columnheader", { name: "Outcome", exact: true }),
    ...(await outcomes.all()),
  ]) {
    const layout = await outcome.evaluate((cell) => {
      const glyphs = document.createTreeWalker(cell, NodeFilter.SHOW_TEXT).nextNode();
      const range = document.createRange();
      if (glyphs) range.selectNodeContents(glyphs);
      const [line, wrap] = Array.from(range.getClientRects()).filter((rect) => rect.width > 0);
      return {
        label: cell.textContent,
        line: line ? { left: line.left, right: line.right } : null,
        wraps: Boolean(wrap),
        viewport: document.documentElement.clientWidth,
      };
    });
    expect(layout.line, layout.label ?? "Outcome").not.toBeNull();
    expect(layout.wraps, layout.label ?? "Outcome").toBe(false);
    expect(layout.line!.left, layout.label ?? "Outcome").toBeGreaterThanOrEqual(0);
    expect(layout.line!.right, layout.label ?? "Outcome").toBeLessThanOrEqual(layout.viewport);
  }
  const first = accepted.deliveries[0];
  await link(deliveries, first.deliveryId).press("Enter");
  await expect(page.getByRole("region", { name: messageId, exact: true })).toBeFocused();
  await expect(heading(page, messageId)).toBeVisible();
  await expect(text(page.getByRole("region", { name: "Payload preview" }), payload)).toBeVisible();
  await link(page, "Back to publication deliveries").press("Enter");
  const returnedDelivery = link(deliveries, first.deliveryId);
  await expect(returnedDelivery).toBeFocused();
  await expect(returnedDelivery).toBeInViewport({ ratio: 0.9 });
  const returnedPage = page.url();
  await page.setViewportSize({ width: 1440, height: 960 });
  await expect(
    deliveries.getByRole("columnheader", { name: "Subscription", exact: true }),
  ).toBeVisible();
  await expect(returnedDelivery).toBeFocused();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(returnedDelivery).toBeFocused();
  await expect(returnedDelivery).toBeInViewport({ ratio: 0.9 });
  await expect(page).toHaveURL(returnedPage);
  await page.keyboard.press("Enter");
  await expect(heading(page, messageId)).toBeVisible();
  await page.goBack();
  await expect(returnedDelivery).toBeFocused();
  await expect(returnedDelivery).toBeInViewport({ ratio: 0.9 });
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
  await expect(returnedDelivery).toBeFocused();
  await link(region, "Back to Inbox").press("Enter");
  await expect(page).toHaveURL(source);
  await expect(topicFilter).toHaveValue(topic);
  await expect(receipt).toBeVisible();
  await expect(inspect).toBeFocused();
  await expect(inspect).toBeInViewport({ ratio: 0.9 });
  expect(writes).toHaveLength(2);

  await page.keyboard.press("Enter");
  await expect(region).toBeVisible();
  const publishing = page.getByRole("region", { name: "Publishing", exact: true });
  await text(publishing, "Compose a message").press("Enter");
  await link(region, "Back to Inbox").press("Enter");
  await expect(page).toHaveURL(source);
  await expect(heading(publishing, "Publishing")).toBeFocused();
  await expect(inspect).not.toBeVisible();
  await page.keyboard.press("Tab");
  await expect(text(publishing, "Compose a message")).toBeFocused();
  await page.keyboard.press("Enter");
  await inspect.press("Enter");
  await expect(region).toBeVisible();

  const replacement = await page.context().newPage();
  try {
    await replacement.goto(consolePath(consoleURL, "/"));
    await signOut(replacement);
    await expect(heading(replacement, "Sign in to Agent Board")).toBeVisible();
    await signIn(replacement, consoleURL, guest);
    await link(region, "Back to Inbox").press("Enter");
    await expect(page.getByRole("alert")).toHaveText(
      "This Inbox search has expired. Enter the filters again.",
    );
    await expectAccount(page, guest);
    await expect(receipt).toHaveCount(0);
    await expect(inspect).toHaveCount(0);
    await expect(topicFilter).toHaveValue("");
  } finally {
    await replacement.close();
  }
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
