import { readFileSync } from "node:fs";
import { once } from "node:events";
import type { IncomingMessage } from "node:http";
import { request } from "node:https";
import {
  button,
  consolePath,
  expect,
  fixtureValue,
  guest,
  heading,
  link,
  signIn,
  test,
} from "./console";

type Mode = "initial" | "cross" | "cross-read" | "replacement" | "malformed-reply" | "unavailable";

async function fixture(mode?: Mode): Promise<Record<string, number>> {
  const origin = fixtureValue("AGENT_BOARD_VERIFY_A2A_ORIGIN");
  const path = mode ? "/__verify/a2a-mode" : "/__verify/a2a-counts";
  const body = mode ? JSON.stringify(mode) : undefined;
  const req = request(new URL(path, origin), {
    ca: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
    method: mode ? "POST" : "GET",
    headers: body
      ? { "Content-Type": "application/json", "Content-Length": Buffer.byteLength(body) }
      : {},
    timeout: 4000,
  });
  const response = once(req, "response") as Promise<[IncomingMessage]>;
  req.on("timeout", () => req.destroy(new Error("A2A fixture did not answer")));
  req.end(body);
  const [res] = await response;
  expect(res.statusCode).toBe(200);
  const chunks: Buffer[] = [];
  for await (const chunk of res) chunks.push(Buffer.from(chunk));
  return JSON.parse(Buffer.concat(chunks).toString());
}

test("Gateway A2A verifies the exact disposable route without changing the selected listener", async ({
  page,
  consoleURL,
  guestPage,
}) => {
  await fixture("initial");
  const before = await fixture();
  const increment = (counts: Record<string, number>, target: string, method: string) => ({
    ...counts,
    [`${target}:request`]: (counts[`${target}:request`] ?? 0) + 1,
    [`${target}:${method}`]: (counts[`${target}:${method}`] ?? 0) + 1,
  });
  const list = consolePath(consoleURL, "/gateway", { area: "a2a" });
  const upper = "/__verify/Agent";
  const lower = "/__verify/agent";
  const stale = "The selected route changed. Re-read the routes and select it again.";

  try {
    await signIn(guestPage, consoleURL, guest);
    await guestPage.goto(list);
    await expect(guestPage.getByRole("alert")).toHaveText("Route inspection denied.");
    await expect(link(guestPage, "A2A routes")).toHaveAttribute("aria-current", "page");
    await expect(link(guestPage, "Registered commands")).toHaveCount(0);
    await signIn(page, consoleURL);
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(list);
    await expect(heading(page, "A2A routes")).toBeVisible();
    await expect(link(page, lower)).toBeVisible();
    await link(page, "/__verify/unresolved").click();
    await expect(page.getByText("Unresolved", { exact: true })).toBeVisible();
    await expect(button(page, "Verify route")).toHaveCount(0);
    await link(page, "All A2A routes").click();
    await link(page, lower).focus();
    await page.keyboard.press("Enter");
    await expect(heading(page, lower)).toBeVisible();
    await expect(page.getByText("fixture-message", { exact: true })).toBeVisible();
    expect(await fixture()).toEqual(before);

    // Only the POST crosses. Both listeners mount this exact path to the same target.
    await fixture("cross");
    await button(page, "Verify route").click();
    await expect(page.getByRole("alert")).toHaveText(stale);
    expect(await fixture()).toEqual(before);

    // Keep a first-generation selection, then change the index itself before clicking.
    await fixture("initial");
    await page.goto(list);
    await link(page, upper).click();
    await expect(button(page, "Verify route")).toBeEnabled();
    await fixture("replacement");
    await button(page, "Verify route").click();
    await expect(page.getByRole("alert")).toHaveText(stale);
    expect(await fixture()).toEqual(before);

    await link(page, "All A2A routes").click();
    await button(page, "Re-read routes").click();
    const row = page.getByRole("listitem").filter({ has: link(page, upper) });
    await expect(row).toContainText("fixture-replacement");
    await link(page, upper).click();
    await expect(page.getByText("fixture-replacement", { exact: true })).toBeVisible();
    expect(await fixture()).toEqual(before);
    await button(page, "Verify route").click();
    const result = page.getByRole("region", { name: "A2A verification result" });
    await expect(result).toContainText("State at send: rejected");
    await expect(heading(result, "Task read")).toHaveCount(0);
    const replacement = increment(before, "replacement", "SendMessage");
    expect(await fixture()).toEqual(replacement);

    await fixture("cross-read");
    await page.goto(list);
    await link(page, upper).click();
    await button(page, "Verify route").click();
    await expect(result).toContainText("State at send: working");
    await expect(heading(result, "Task read")).toBeVisible();
    await expect(result).toContainText(stale);
    const crossedRead = increment(replacement, "initial", "SendMessage");
    expect(await fixture()).toEqual(crossedRead);

    // Returning traffic does not reactivate the stale selection or lose its receipt.
    await fixture("initial");
    await expect(button(page, "Verify route")).toBeDisabled();
    await expect(result).toContainText("State at send: working");
    expect(await fixture()).toEqual(crossedRead);
    await link(page, "All A2A routes").click();
    await button(page, "Re-read routes").click();
    await link(page, upper).click();
    await expect(button(page, "Verify route")).toBeEnabled();
    expect(await fixture()).toEqual(crossedRead);
    await button(page, "Verify route").click();
    await expect(result).toContainText("State at send: working");
    await expect(heading(result, "Task read")).toBeVisible();
    await expect(result).toContainText("A2A rejected the request (JSON-RPC -32001).");
    const initial = increment(
      increment(crossedRead, "initial", "SendMessage"),
      "initial",
      "GetTask",
    );
    expect(await fixture()).toEqual(initial);
    await page.goBack();
    await expect(heading(page, "A2A routes")).toBeVisible();
    await link(page, lower).click();
    expect(await fixture()).toEqual(initial);
    await button(page, "Verify route").click();
    await expect(result).toContainText("Separate exact-path fixture");
    await expect(result).toContainText("Agent replied with a message, not a task.");
    const message = increment(initial, "message", "SendMessage");
    expect(await fixture()).toEqual(message);

    await fixture("malformed-reply");
    await button(page, "Verify route").click();
    await expect(page.getByRole("alert")).toHaveText(
      "No valid correlated reply. The request may have reached the fixture.",
    );
    await expect(result).toHaveCount(0);
    const malformed = increment(message, "message", "SendMessage");
    expect(await fixture()).toEqual(malformed);
    await fixture("initial");

    const unmapped = consolePath(consoleURL, "/gateway", { area: "a2a", a2aPath: `${upper}/` });
    await page.goto(unmapped);
    await expect(page.getByRole("alert")).toHaveText(
      "This exact path is not mounted in this namespace.",
    );
    await fixture("unavailable");
    await page.goto(unmapped);
    await expect(page.getByRole("alert")).toHaveText("Route inspection unavailable.");
    expect(await fixture()).toEqual(malformed);
    await button(page, "Open navigation").press("Enter");
    const nav = page.getByRole("dialog", { name: "Agent Board" });
    await expect(link(nav, "A2A routes")).toHaveAttribute("aria-current", "page");
    await expect(link(nav, "Registered commands")).toBeVisible();
    await page.keyboard.press("Escape");
  } finally {
    await fixture("initial");
  }
});

test("Gateway: browser Back focuses the restored workspace when its previous heading disappeared", async ({
  page,
  consoleURL,
}) => {
  await fixture("initial");
  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page, consoleURL);
  const path = "/__verify/agent";
  const detailURL = consolePath(consoleURL, "/gateway", { area: "a2a", a2aPath: path });
  const liveURL = consolePath(consoleURL, "/gateway", { area: "mcp" });
  await page.goto(detailURL);
  const detailHeading = heading(page, path);
  await expect(detailHeading).toBeVisible();

  await button(page, "Open navigation").press("Enter");
  const drawer = page.getByRole("dialog", { name: "Agent Board" });
  await link(drawer, "Live MCP").press("Enter");
  await expect(page).toHaveURL(liveURL);
  await expect(heading(page, "Live MCP publications")).toBeFocused();

  await page.goBack();
  await expect(page).toHaveURL(detailURL);
  await expect(page.getByText("fixture-message", { exact: true })).toBeVisible();
  await expect(detailHeading).toBeFocused();
  await expect(detailHeading).toBeInViewport({ ratio: 1 });
  const banner = await page.getByRole("banner").boundingBox();
  const detail = await detailHeading.boundingBox();
  if (!banner || !detail) throw new Error("The restored detail and toolbar must be visible.");
  expect(detail.y).toBeGreaterThanOrEqual(banner.y + banner.height);

  const account = button(page, "Account");
  await account.focus();
  await page.goForward();
  await expect(page).toHaveURL(liveURL);
  await expect(heading(page, "Live MCP publications")).toBeVisible();
  await expect(account).toBeFocused();
});
