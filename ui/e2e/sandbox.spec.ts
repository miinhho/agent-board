import type { Page } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  fixtureImage,
  fixtureValue,
  link,
  providerWitness,
  signIn,
  test,
  text,
  unique,
} from "./console";

const sandboxFixture = {
  type: "fixture limit",
  description:
    "The provider is a loopback OpenSandbox-compatible fixture; no real container is allocated or stopped.",
};

function sandboxDetails(page: Page) {
  return page.getByRole("region", { name: "Sandbox details", exact: true });
}

function reviewReferences(page: Page) {
  return page.getByRole("checkbox", { name: "I reviewed the Task references above." });
}

async function expectReviewFocusInViewport(page: Page) {
  const checkbox = reviewReferences(page);
  await expect(checkbox).toBeFocused();
  await expect(checkbox).toBeInViewport({ ratio: 1 });
  await expect
    .poll(() =>
      checkbox.evaluate((element) => {
        const { outlineStyle, outlineWidth, outlineOffset } = getComputedStyle(element);
        if (!element.matches(":focus-visible") || outlineStyle === "none") return false;
        const outset = Number.parseFloat(outlineWidth) + Number.parseFloat(outlineOffset);
        const { top, bottom } = element.getBoundingClientRect();
        const banner = document.querySelector('[role="banner"]')?.getBoundingClientRect();
        return top - outset >= Math.max(0, banner?.bottom ?? 0) && bottom + outset <= innerHeight;
      }),
    )
    .toBe(true);
}

async function allocations(): Promise<string[]> {
  const response = await providerWitness("recovery-allocations");
  expect(response.ok, "fixture exposes allocations made through the create-then-502 path").toBe(
    true,
  );
  return response.json();
}

test(
  "Sandbox: recover an ambiguous create after reloading the same tab",
  { annotation: sandboxFixture },
  async ({ page, consoleURL, operator }) => {
    const lostImage = "sdk:lost-create-reply";
    const before = await allocations();
    await signIn(page, consoleURL);
    await link(page, "Sandbox").click();
    await link(page, "Create sandbox").click();
    const form = page.getByRole("form", { name: "Create sandbox" });
    const image = form.getByRole("textbox", { name: /^Image/ });
    const ttl = form.getByRole("textbox", { name: /^TTL/ });
    await image.fill(lostImage);
    await ttl.fill("120");
    await button(form, "Create sandbox").click();
    await expect(button(form, "Retry same create")).toBeEnabled();
    const created = await allocations();
    expect(created.filter((id) => !before.includes(id))).toHaveLength(1);

    await page.reload();
    await expect(image).toHaveValue(lostImage);
    await expect(ttl).toHaveValue("120");
    await button(form, "Retry same create").click();
    const detail = sandboxDetails(page);
    await expect(detail).toBeVisible();
    const workspace = new URL(page.url()).searchParams.get("workspace");
    if (!workspace) throw new Error("The retry did not select the recovered Workspace");
    await expect(text(detail, lostImage)).toBeVisible();
    expect((await operator.workspaces.get(workspace)).image).toBe(lostImage);
    expect(await allocations(), "the retry reused the original provider allocation").toEqual(
      created,
    );
  },
);

test(
  "Sandbox: block stale deletion until changed Task references are reviewed",
  { annotation: sandboxFixture },
  async ({ page, consoleURL, operator }) => {
    const { id } = await operator.workspaces.create({
      operationId: unique("delete"),
      image: fixtureImage,
    });
    // Start just before this binding so the target is on the page even in a populated fixture.
    const after = id.slice(0, -1);
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/sandbox", { after }));
    const inventory = page.getByRole("table", { name: "Recorded sandboxes" });
    const rowLink = link(inventory, id);
    const lookup = page.getByRole("textbox", { name: "Workspace ID", exact: true });
    await expect(rowLink).toBeVisible();
    await expect(lookup).toBeHidden();
    await rowLink.press("Enter");

    const detail = sandboxDetails(page);
    await expect(detail.getByRole("heading", { name: id, exact: true })).toBeVisible();
    const binding = detail.getByRole("region", { name: "Recorded binding" });
    await expect(text(binding, "Recorded expiry")).toBeVisible();
    await expect(text(binding, fixtureImage)).toBeVisible();
    await expect(binding.locator("time").first()).toBeVisible();
    const observation = detail.getByRole("region", { name: "Provider observation" });
    await expect(text(observation, "Not checked")).toBeVisible();
    const references = detail.getByRole("region", { name: "Task reference scan" });
    await expect(
      text(references, "No configured Task references found for this sandbox."),
    ).toBeVisible();

    await link(page, "Back to sandbox inventory").press("Enter");
    await expect(rowLink).toBeFocused();
    await expect(page).toHaveURL((url) => url.searchParams.get("after") === after);
    await rowLink.press("Enter");
    const deletion = detail.getByRole("region", { name: "Delete sandbox", exact: true });
    await expect(button(deletion, "Delete sandbox")).toBeDisabled();
    const reviewed = reviewReferences(page);
    await reviewed.check();
    const reference = await operator.execution.tasks.create(unique("reference"), {
      workspaceId: id,
      argv: ["sandbox-reference"],
      schedule: { kind: "manual" },
    });

    await button(deletion, "Delete sandbox").click();
    await expect(
      deletion.getByRole("alert").filter({ hasText: /Task references changed/ }),
    ).toBeVisible();
    await expect(link(page, reference.id)).toBeVisible();
    await expect(button(deletion, "Delete sandbox")).toBeDisabled();
    await expect(reviewed).not.toBeChecked();
    expect((await operator.workspaces.get(id)).id).toBe(id);

    await reviewed.check();
    await button(deletion, "Delete sandbox").click();
    await expect(text(binding, "Deletion recorded")).toBeVisible();
    expect(
      (await operator.workspaces.list()).workspaces.map((workspace) => workspace.id),
    ).not.toContain(id);
    expect((await operator.execution.tasks.get(reference.id)).spec.workspaceId).toBe(id);
  },
);

test("Sandbox: preserve the inventory and exact lookup through reflow and Back", async ({
  page,
  consoleURL,
  operator,
}) => {
  const { id: workspace } = await operator.workspaces.create({
    operationId: unique("sandbox-reflow"),
    image: fixtureImage,
  });
  const referenceCount = 6;
  for (let index = 0; index < referenceCount; index++) {
    await operator.execution.tasks.create(unique("sandbox-reflow-reference"), {
      workspaceId: workspace,
      argv: ["sdk-finish"],
      schedule: { kind: "manual" },
    });
  }
  const after = workspace.slice(0, -1);
  await page.setViewportSize({ width: 1920, height: 1000 });
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/sandbox", { after }));
  const comparison = page.getByRole("region", { name: "Sandbox comparison" });
  const row = link(comparison, workspace);
  await expect(row).toBeVisible();
  const table = comparison.getByRole("table", { name: "Recorded sandboxes" });
  const expandedWidth = await table.evaluate((node) => node.getBoundingClientRect().width);
  await button(page, "Collapse navigation").click();
  await expect
    .poll(() => table.evaluate((node) => node.getBoundingClientRect().width))
    .toBeGreaterThan(expandedWidth + 100);
  await button(page, "Expand navigation").click();
  const scrollHint = text(comparison, "Scroll horizontally to see all columns.");
  await expect(scrollHint).toBeHidden();
  const overflow = (element: HTMLElement) => element.scrollWidth - element.clientWidth;
  expect(await comparison.evaluate(overflow)).toBe(0);

  await page.setViewportSize({ width: 390, height: 844 });
  await expect.poll(() => comparison.evaluate(overflow)).toBeGreaterThan(0);
  await expect(scrollHint).toBeVisible();
  expect(await page.locator("html").evaluate(overflow)).toBe(0);
  await comparison.press("ArrowRight");
  await expect.poll(() => comparison.evaluate((element) => element.scrollLeft)).toBeGreaterThan(0);
  await page.keyboard.press("Tab");
  await expect(row).toBeFocused();
  await page.keyboard.press("Enter");
  const detail = sandboxDetails(page);
  const name = detail.getByRole("heading", { name: workspace, exact: true });
  await expect(name).toBeVisible();
  const observation = detail.getByRole("region", { name: "Provider observation" });
  await button(observation, "Check provider").press("Enter");
  await expect(text(observation, "Running")).toBeVisible();
  await page.setViewportSize({ width: 1440, height: 650 });
  await expect(name).toBeVisible();
  await expect(text(observation, "Running")).toBeVisible();
  await expect(button(observation, "Check provider")).toBeFocused();
  const references = detail.getByRole("region", { name: "Task reference scan" });
  const taskLinks = references.getByRole("link");
  await expect(taskLinks).toHaveCount(referenceCount);
  for (let index = 0; index < referenceCount; index++) await page.keyboard.press("Tab");
  await expect(taskLinks.last()).toBeFocused();
  const reviewed = reviewReferences(page);
  // Start the last Tab with the checkbox just beyond the viewport edge, independent of font metrics.
  const initialClipping = await reviewed.evaluate((element) => {
    window.scrollBy({
      top: Math.floor(element.getBoundingClientRect().bottom) - innerHeight - 1,
      behavior: "instant",
    });
    return element.getBoundingClientRect().bottom - innerHeight;
  });
  expect(initialClipping).toBeGreaterThan(0);
  expect(initialClipping).toBeLessThan(3);
  await page.keyboard.press("Tab");
  await expect(reviewed).toBeFocused();
  await page.keyboard.press("Space");
  await expect(reviewed).toBeChecked();
  await expectReviewFocusInViewport(page);
  const selected = page.url();

  await page.setViewportSize({ width: 390, height: 650 });
  await expectReviewFocusInViewport(page);
  await expect(reviewed).toBeChecked();
  await expect(page).toHaveURL(selected);
  await expect(text(observation, "Running")).toBeVisible();

  await page.goBack();
  await expect(row).toBeFocused();
  await expect(page).toHaveURL((url) => url.searchParams.get("after") === after);
  const summary = text(page, "Open by exact Workspace ID");
  await summary.press("Enter");
  const lookup = page.getByRole("textbox", { name: "Workspace ID", exact: true });
  await lookup.fill(workspace);
  await lookup.press("Enter");
  await expect(name).toBeVisible();
  await link(page, "Back to sandbox inventory").press("Enter");
  await expect(summary).toBeFocused();
  await expect(lookup).toHaveValue(workspace);
  await expect(page).toHaveURL((url) => url.searchParams.get("after") === after);
  await page.keyboard.press("Tab");
  await expect(lookup).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(name).toBeVisible();
  await page.goBack();
  await expect(summary).toBeFocused();
  await expect(lookup).toHaveValue(workspace);
});

test(
  "Sandbox: block deletion when the Execution reference scan is unavailable",
  {
    annotation: {
      type: "fixture limit",
      description:
        "Execution is unavailable when the page loads; Workspace remains reachable over TLS.",
    },
  },
  async ({ page, degradedURL }) => {
    const workspace = fixtureValue("AGENT_BOARD_SDK_WORKSPACE");
    await signIn(page, degradedURL);
    await link(page, "Sandbox").click();
    const lookup = page.getByRole("textbox", { name: "Workspace ID", exact: true });
    await expect(lookup).toBeHidden();
    await text(page, "Open by exact Workspace ID").press("Enter");
    await lookup.fill(workspace);
    await lookup.press("Enter");
    const detail = sandboxDetails(page);
    await expect(text(detail, workspace)).toBeVisible();
    await expect(text(detail, "Not checked")).toBeVisible();
    await expect(
      detail.getByRole("alert").filter({ hasText: /Task reference scan incomplete/ }),
    ).toBeVisible();
    const deletion = detail.getByRole("region", { name: "Delete sandbox", exact: true });
    await expect(
      deletion.getByText(/Delete is blocked until the Task reference scan completes/),
    ).toBeVisible();
    await expect(reviewReferences(page)).toBeDisabled();
    await expect(button(deletion, "Delete sandbox")).toBeDisabled();
  },
);
