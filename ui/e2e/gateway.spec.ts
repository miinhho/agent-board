import type { Page } from "@playwright/test";
import { button, consolePath, expect, heading, owner, signIn, test, text, unique } from "./console";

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
  await expect(text(page, outcome)).toBeVisible();
  await text(page, "Raw result").click();
  await expect(page.locator('pre[aria-label="Raw result"]')).toContainText(payload);
}

test(
  "Gateway: invoke a revision and show its tool result",
  { annotation: mcpFixture },
  async ({ page, consoleURL }) => {
    const payload = unique("echo");
    await prepareInvocation(page, consoleURL, "echo", payload);
    await button(page, "Invoke tool").click();
    await expectResult(page, "Tool completed", payload);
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
