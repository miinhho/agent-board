import type { Page } from "@playwright/test";
import { button, consolePath, expect, guest, heading, link, signIn, test, text } from "./console";

async function openManaged(page: Page, base: string, publication: string) {
  await page.goto(consolePath(base, "/gateway", { area: "publications", publication }));
  await expect(heading(page, publication)).toBeVisible();
}

async function invoke(page: Page, input: string, expected: string) {
  await page.getByRole("textbox", { name: /^Arguments/ }).fill(JSON.stringify({ text: input }));
  await button(page, "Invoke tool").click();
  const result = page.getByRole("region", { name: "Invocation result" });
  await expect(text(result, "Tool completed")).toBeVisible();
  await text(result, "Raw result").click();
  const raw = result.locator('pre[aria-label="Raw result"]');
  await expect(raw).toBeVisible();
  expect(JSON.parse(await raw.innerText())).toMatchObject({
    content: [{ type: "text", text: expected }],
  });
}

test("Gateway: replace one alias without losing an unversioned sibling", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp-legacy";
  const servers = operator.gateway.admin.virtualServers;
  const { virtualServer: before } = await servers.getManaged(publication);
  await signIn(page, consoleURL);
  try {
    const managedURL = consolePath(consoleURL, "/gateway", {
      area: "publications",
      publication,
      tool: "replaceable-echo",
    });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication }));
    await expect(link(page, "hidden-probe")).toHaveCount(0);
    await link(page, "replaceable-echo").click();
    await invoke(page, "before replacement", "before replacement");
    await link(page, "Open managed binding").click();
    await expect(page).toHaveURL(managedURL);
    const bindings = page.getByRole("list", { name: "Publication bindings" });
    const old = bindings.getByRole("listitem").filter({ hasText: "legacy-echo" });
    await expect(text(old, "Unversioned")).toBeVisible();
    const hidden = bindings.getByRole("listitem").filter({ hasText: "hidden-probe" });
    await expect(text(hidden, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    const current = bindings.getByRole("listitem").filter({ hasText: "replaceable-echo" });
    await expect(text(current, "MCP upstream sdk-upstream / echo")).toBeVisible();
    await expect(page.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("replaceable-echo");
    await page.getByRole("combobox", { name: "Binding target" }).click();
    await text(page, "console-probe / r2").click();
    await expect(
      text(
        page.getByRole("form", { name: "Set a binding" }),
        "Selected target: MCP upstream sdk-upstream / echo-v2",
      ),
    ).toBeVisible();
    await button(page, "Stage binding").click();
    await expect(text(current, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    await expect(link(current, "Check live alias")).toHaveCount(0);
    await button(page, "Replace publication").click();
    await button(page, "Re-read configuration").click();
    await expect(text(current, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    const { virtualServer: saved } = await servers.getManaged(publication);
    expect(saved.tools).toContainEqual({
      alias: "legacy-echo",
      capabilityId: "console-legacy-echo",
      revision: "",
    });

    expect(saved.tools).toContainEqual({
      alias: "hidden-probe",
      capabilityId: "console-hidden-probe",
      revision: "r1",
    });
    await link(current, "Check live alias").click();
    await invoke(page, "after replacement", "revision two: after replacement");
    await link(page, `Back to tools in ${publication}`).click();
    await expect(link(page, "hidden-probe")).toHaveCount(0);
    await link(page, "legacy-echo").click();
    await invoke(page, "unversioned sibling", "unversioned sibling");
  } finally {
    const { contentTag } = await servers.getManaged(publication);
    await servers.replace(before, contentTag);
  }
});

test("Gateway: distinguish an empty live endpoint from an unmapped route", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp";
  const alias = "published-echo";
  const servers = operator.gateway.admin.virtualServers;
  const { virtualServer: before } = await servers.getManaged(publication);
  const empty = "The live MCP endpoint returned no tools for this account.";
  await signIn(page, consoleURL, guest);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication }));
  await expect(text(page, empty)).toBeVisible();
  await expect(link(page, alias)).toHaveCount(0);
  await expect(link(page, "Configuration")).toHaveCount(0);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication: "sdk-tools" }));
  await expect(page.getByRole("alert")).toContainText("no live MCP route configured");
  await button(page, "Sign out").click();
  await signIn(page, consoleURL);
  try {
    await openManaged(page, consoleURL, publication);
    await link(page, "Inspect live endpoint").click();
    await expect(link(page, alias)).toBeVisible();
    await openManaged(page, consoleURL, publication);
    await button(page, `Remove ${alias}`).click();
    await button(page, "Replace publication").click();
    await button(page, "Re-read configuration").click();
    await expect(text(page, "No bindings in this draft.")).toBeVisible();
    expect(await servers.list()).not.toContain(publication);
    await link(page, "Inspect live endpoint").click();
    await expect(text(page, empty)).toBeVisible();
  } finally {
    const { contentTag } = await servers.getManaged(publication);
    await servers.replace(before, contentTag);
  }
});
