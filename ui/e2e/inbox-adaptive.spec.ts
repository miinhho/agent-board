import type { Locator, Page } from "@playwright/test";
import { button, expect, heading, link, signIn, test, text, unique } from "./console";

async function expectNoPageOverflow(page: Page) {
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth - document.documentElement.clientWidth,
    ),
  ).toBe(0);
}

function scrollAfterLayout(page: Page) {
  return page.evaluate(async () => {
    await new Promise(requestAnimationFrame);
    await new Promise(requestAnimationFrame);
    return scrollY;
  });
}

function focusClearance(control: Locator) {
  return control.evaluate((node) => {
    const { top, bottom } = node.getBoundingClientRect();
    const { outlineStyle, outlineWidth, outlineOffset } = getComputedStyle(node);
    const ring =
      outlineStyle === "none"
        ? 0
        : Math.max(0, parseFloat(outlineWidth) + parseFloat(outlineOffset));
    const bannerBottom = document.querySelector('[role="banner"]')!.getBoundingClientRect().bottom;
    return {
      top: top - ring - bannerBottom,
      bottom: document.documentElement.clientHeight - bottom - ring,
    };
  });
}

test("Inbox: page and inspect 55 deliveries across work area widths", async ({
  page,
  consoleURL,
  operator,
}, testInfo) => {
  const topic = `${unique("warehouse-events")}${"x".repeat(900)}`;
  const subscription = unique("warehouse-updates");
  const message = (index: number) => `warehouse-arrival-event-${String(index).padStart(2, "0")}`;
  const longPayload = `Warehouse arrival ${"manifest-reference-".repeat(90)} Complete`;
  await operator.inbox.registerSubscription(topic, subscription, "sdk-worker");
  for (let i = 0; i < 55; i++) {
    await operator.inbox.publish(
      topic,
      message(i),
      Buffer.from(i === 53 ? longPayload : message(i)),
    );
  }
  const first = await operator.inbox.listDeliveries(subscription);
  expect(first.deliveries).toHaveLength(50);
  const second = await operator.inbox.listDeliveries(subscription, {
    afterDeliveryId: first.nextAfterDeliveryId,
  });
  expect(second.deliveries).toHaveLength(5);
  const selectedDelivery = second.deliveries[3];
  expect(selectedDelivery).toMatchObject({ messageId: message(53), state: "pending" });

  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page, consoleURL);
  await button(page, "Open console navigation").click();
  await link(page, "Inbox").click();
  const topicFilter = page.getByRole("textbox", { name: "Topic", exact: true });
  await topicFilter.fill(topic);
  await topicFilter.press("Enter");
  const subscriptionLink = link(page, subscription);
  await expect(subscriptionLink).toHaveAttribute("href", /[?&]subscriptionQuery=[\w-]+/);
  await subscriptionLink.press("Enter");

  const deliveries = page.getByRole("region", { name: "Deliveries", exact: true });
  const filters = deliveries.getByRole("form", { name: "Filter deliveries" });
  await filters.getByRole("combobox", { name: "Stored outcome" }).click();
  await page.getByRole("option", { name: "pending", exact: true }).click();
  await button(filters, "Search deliveries").click();
  const next = link(deliveries, "Next deliveries page");
  await expect(next).toHaveAttribute("href", /[?&]state=pending(?:&|$)/);
  await expect(next).toBeInViewport();
  await expect(deliveries).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(link(deliveries, "Back to subscriptions")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(button(deliveries, "Refresh inspection")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(next).toBeFocused();
  await page.keyboard.press("Enter");

  const results = heading(deliveries, "5 deliveries on this page");
  await expect(results).toBeFocused();
  await expect(results).toBeInViewport();
  await page.keyboard.press("Tab");
  await expect(link(deliveries, message(50))).toBeFocused();
  const secondPage = page.url();
  expect(Object.fromEntries(new URL(secondPage).searchParams)).toMatchObject({
    subscriptionId: subscription,
    afterDeliveryId: first.nextAfterDeliveryId,
    state: "pending",
    subscriptionQuery: expect.stringMatching(/^[\w-]+$/),
  });
  const table = page.getByRole("table", { name: "Inbox deliveries" });
  const order = second.deliveries.map((delivery) => delivery.messageId);
  await expect(table.getByRole("link")).toHaveText(order);
  const row = table.getByRole("row").filter({ has: link(page, message(53)) });
  const selected = link(row, message(53));
  const outcome = text(row, "pending");
  const narrowPublisher = text(row, "Publisher: user: sdk-consumer");
  const widePublisher = row.getByRole("cell", { name: "user: sdk-consumer", exact: true });
  const identity = text(row, `Delivery ID: ${selectedDelivery.deliveryId}`);
  await expect(identity).toBeVisible();
  const messageBox = (await selected.boundingBox())!;
  expect((await identity.boundingBox())!.y).toBeGreaterThanOrEqual(
    messageBox.y + messageBox.height,
  );
  await expect(table.getByRole("columnheader", { name: "State" })).toBeVisible();
  await expect(narrowPublisher).toBeVisible();
  await expect(widePublisher).toBeHidden();
  await expectNoPageOverflow(page);

  await selected.click();
  await expect(heading(page, message(53))).toBeVisible();
  const payload = text(page.getByRole("region", { name: "Payload preview" }), longPayload);
  await expect(payload).toBeVisible();
  expect(await payload.evaluate((node) => node.scrollWidth - node.clientWidth)).toBe(0);
  await link(page, "Back to deliveries").click();
  await expect(page).toHaveURL(secondPage);
  await expect(selected).toBeFocused();
  await expect(selected).toBeInViewport({ ratio: 0.5 });
  await expect(table.getByRole("link")).toHaveText(order);

  await testInfo.attach("inbox-second-page-390", {
    body: await page.screenshot(),
    contentType: "image/png",
  });
  await page.setViewportSize({ width: 1440, height: 960 });
  await expect(narrowPublisher).toBeHidden();
  await expect(widePublisher).toBeVisible();
  await expect(selected).toBeFocused();
  await expect(page).toHaveURL(secondPage);
  await expect(table.getByRole("link")).toHaveText(order);
  await expectNoPageOverflow(page);
  expect((await outcome.boundingBox())!.x).toBeGreaterThan((await widePublisher.boundingBox())!.x);
  await testInfo.attach("inbox-second-page-1440", {
    body: await page.screenshot(),
    contentType: "image/png",
  });
  await selected.press("Enter");
  await expect(heading(page, message(53))).toBeVisible();
  await link(page, "Back to deliveries").press("Enter");
  await expect(page).toHaveURL(secondPage);
  await expect(selected).toBeFocused();
  await expect(selected).toBeInViewport({ ratio: 1 });
  expect(await selected.evaluate((node) => node.matches(":focus-visible"))).toBe(true);
  const wideScroll = await page.evaluate(() => scrollY);
  await page.setViewportSize({ width: 1440, height: 970 });
  expect(await scrollAfterLayout(page)).toBe(wideScroll);

  await page.setViewportSize({ width: 850, height: 850 });
  await expect(narrowPublisher).toBeVisible();
  await expect(selected).toBeFocused();
  await expect(selected).toBeInViewport({ ratio: 1 });
  await expect.poll(async () => (await focusClearance(selected)).bottom).toBeGreaterThanOrEqual(0);
  const bottomClearance = (await focusClearance(selected)).bottom;
  await expect(page).toHaveURL(secondPage);
  await expect(table.getByRole("link")).toHaveText(order);
  await expectNoPageOverflow(page);
  await page.keyboard.press("Tab");
  await expect(link(table, message(54))).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(selected).toBeFocused();

  // Model 200% desktop layout zoom with the corresponding CSS viewport and pixel density.
  const cdp = await page.context().newCDPSession(page);
  await cdp.send("Emulation.setDeviceMetricsOverride", {
    width: 640,
    height: 480,
    deviceScaleFactor: 2,
    mobile: false,
  });
  await expect(narrowPublisher).toBeVisible();
  await expect(selected).toBeFocused();
  await expect(selected).toBeInViewport({ ratio: 1 });
  await expect(page).toHaveURL(secondPage);
  await expect(table.getByRole("link")).toHaveText(order);
  await expectNoPageOverflow(page);
  expect(
    await outcome.evaluate((node) => {
      const range = document.createRange();
      range.selectNodeContents(node);
      return range.getClientRects().length;
    }),
  ).toBe(1);

  for (let i = 0; i < 3; i++) await page.keyboard.press("Shift+Tab");
  const firstOnPage = link(table, message(50));
  await expect(firstOnPage).toBeFocused();
  const beforeStickyEdge = await focusClearance(firstOnPage);
  await page.mouse.wheel(0, Math.ceil(beforeStickyEdge.top + 2));
  await expect.poll(async () => (await focusClearance(firstOnPage)).top).toBeLessThan(0);
  await cdp.send("Emulation.setDeviceMetricsOverride", {
    width: 640,
    height: 470,
    deviceScaleFactor: 2,
    mobile: false,
  });
  await expect.poll(async () => (await focusClearance(firstOnPage)).top).toBeGreaterThanOrEqual(0);
  await expect(firstOnPage).toBeFocused();
  await expect(page).toHaveURL(secondPage);
  await expect(table.getByRole("link")).toHaveText(order);
  await testInfo.attach("resize-focus-clearance", {
    body: JSON.stringify({
      bottomClearance,
      stickyClearance: (await focusClearance(firstOnPage)).top,
    }),
    contentType: "application/json",
  });

  await text(page, "Compose a message").click();
  const draft = page
    .getByRole("region", { name: "Publishing" })
    .getByRole("textbox", { name: "Payload (UTF-8)", exact: true });
  await draft.fill("unsubmitted publication");
  await page.mouse.wheel(0, -10_000);
  await expect.poll(() => page.evaluate(() => scrollY)).toBe(0);
  await expect(draft).not.toBeInViewport();
  await page.setViewportSize({ width: 680, height: 550 });
  expect(await scrollAfterLayout(page)).toBe(0);
  await expect(draft).toBeFocused();
  await expect(draft).toHaveValue("unsubmitted publication");
  await expect(draft).not.toBeInViewport();
  await expect(page).toHaveURL(secondPage);
});
