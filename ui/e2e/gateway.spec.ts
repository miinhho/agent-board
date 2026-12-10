import type { Page } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  heading,
  fixtureValue,
  guest,
  link,
  owner,
  signIn,
  test,
  text,
  unique,
} from "./console";

const mcpFixture = {
  type: "fixture limit",
  description: "Invokes a loopback MCP upstream through the real Gateway, not Live MCP ingress.",
};

async function prepareInvocation(page: Page, base: string, capability: string, input: string) {
  await signIn(page, base);
  await page.goto(consolePath(base, "/gateway", { capability, revision: "r1" }));
  await expect(heading(page, capability)).toBeVisible();
  await page.getByRole("textbox", { name: /^Arguments/ }).fill(JSON.stringify({ text: input }));
}

async function expectResult(page: Page, outcome: string, payload: string) {
  const result = page.getByRole("region", { name: "Invocation result" });
  await expect(text(result, outcome)).toBeVisible();
  await text(result, "Raw result").click();
  await expect(result.locator('pre[aria-label="Raw result"]')).toContainText(payload);
}

test("Gateway: register only the approved A2A card and show its committed receipt", async ({
  page,
  guestPage,
  consoleURL,
}) => {
  const id = "sdk-a2a-card";
  const endpoint = fixtureValue("AGENT_BOARD_VERIFY_CARD_ENDPOINT");
  const upstreams = consolePath(consoleURL, "/gateway", { area: "upstreams" });
  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(upstreams);
  await expect(guestPage.getByRole("alert")).toContainText("does not have permission");
  await expect(button(guestPage, "Register from card")).toHaveCount(0);

  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page, consoleURL);
  await page.goto(upstreams);
  const target = page.getByRole("textbox", { name: "Approved upstream ID" });
  const register = button(page, "Register from card");
  const registered = page.getByRole("table", { name: "Registered upstreams" });
  const row = registered.getByRole("row").filter({ hasText: id });
  await expect(row).toHaveCount(0);
  await target.fill("not-approved");
  await target.press("Tab");
  await expect(register).toBeFocused();
  await register.press("Enter");
  await expect(page.getByRole("alert")).toHaveText(
    "Not found for this account in the selected namespace.",
  );
  await expect(row).toHaveCount(0);
  await target.fill(id);
  await register.press("Enter");
  await expect(page.getByRole("status").filter({ hasText: `Registered ${id} at ` })).toHaveText(
    `Registered ${id} at ${endpoint}. Streaming: supported. Push notifications: not supported.`,
  );
  await expect(row).toContainText(endpoint);
});

test(
  "Gateway: find echo by name, inspect its target, and invoke it on a narrow screen",
  { annotation: mcpFixture },
  async ({ page, consoleURL }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/gateway"));
    const catalog = page.getByRole("region", { name: "Tool catalog" });
    const filter = catalog.getByRole("searchbox", { name: "Find a tool" });
    const echo = link(page, "echo Revision r1");
    const fail = link(catalog, "fail Revision r1");
    const target = "Execution target: MCP upstream sdk-upstream, tool echo";
    await expect(fail).toBeVisible();
    await filter.fill("ECHO");
    await expect(fail).toHaveCount(0);
    const echoRow = catalog.getByRole("listitem").filter({ has: echo });
    await expect(text(echoRow, target)).toBeVisible();
    await page.keyboard.press("Tab");
    await expect(echo).toBeFocused();
    await page.keyboard.press("Enter");

    const revision = page.getByRole("region", { name: "echo", exact: true });
    const back = link(revision, "Back to tool catalog");
    const args = revision.getByRole("textbox", { name: /^Arguments/ });
    await expect(revision).toBeFocused();
    await expect(text(revision, "Revision r1")).toBeVisible();
    await expect(text(revision, target)).toBeVisible();
    await expect(revision.locator('pre[aria-label="Input schema"]')).toBeHidden();
    await page.keyboard.press("Tab");
    await expect(back).toBeFocused();
    await page.keyboard.press("Tab");
    await expect(args).toBeFocused();
    const payload = unique("echo");
    await args.fill(JSON.stringify({ text: payload }));
    await page.keyboard.press("Tab");
    await expect(button(revision, "Invoke tool")).toBeFocused();
    await page.keyboard.press("Enter");
    await expectResult(page, "Tool completed", payload);
    await text(revision, "Input schema").press("Enter");
    await expect(revision.locator('pre[aria-label="Input schema"]')).toContainText(
      '"type":"object"',
    );
    await back.press("Enter");
    await expect(catalog).toBeFocused();
    await expect(filter).toHaveValue("ECHO");
  },
);

test(
  "Gateway: distinguish a tool failure from a rejected invocation",
  { annotation: mcpFixture },
  async ({ page, consoleURL }) => {
    await prepareInvocation(page, consoleURL, "fail", "tool failure input");
    await button(page, "Invoke tool").click();
    await expectResult(page, "Tool failed", "fixture tool failure");
    await expect(heading(page, "Gateway rejected the invocation")).toHaveCount(0);
  },
);

test(
  "Gateway: reject invocation after access to an open revision is revoked",
  { annotation: mcpFixture },
  async ({ page, consoleURL, operator }) => {
    const grant = { principalKind: "user", subjectId: owner, permission: "fixture-revocable" };
    await prepareInvocation(page, consoleURL, "revocable-echo", "revoked input");
    await expect(
      text(page, "Execution target: MCP upstream sdk-upstream, tool echo"),
    ).toBeVisible();
    try {
      await operator.gateway.admin.grants.revoke(grant);
      await button(page, "Invoke tool").click();
      await expect(heading(page, "Gateway rejected the invocation")).toBeVisible();
      await expect(page.getByRole("alert")).toContainText(/Not found for this account/i);
      await expect(text(page, "Raw result")).toHaveCount(0);
    } finally {
      await operator.gateway.admin.grants.allow(grant);
    }
  },
);
