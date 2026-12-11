import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { readFileSync } from "node:fs";
import { AccessAuthority } from "@agent-board/sdk";
import {
  IssueCredentialRequest,
  PrincipalKind,
  RevokeCredentialRequest,
} from "@agent-board/sdk/access/v1";
import { expect, type Page } from "@playwright/test";
import { test } from "./access-fixture";
import {
  button,
  consolePath,
  expectAccount,
  guest,
  heading,
  link,
  namespace,
  owner,
  signIn,
  signOut,
} from "./console";

const accessPath = "/admin/access";
const person = `${accessPath}?kind=user&subject=alice`;

const account = (page: Page) => page.getByRole("dialog", { name: "Account", exact: true });

async function submitAccessToken(page: Page, token: string) {
  await page.getByLabel("Access user token").fill(token);
  await button(page, "Sign in to Access").click();
  await expect(page.getByLabel("Access user token")).toBeHidden();
}

async function enterAccessFromAccount(page: Page, label: string) {
  await button(page, "Account").press("Enter");
  await link(account(page), label).press("Enter");
}

async function openPerson(page: Page) {
  await link(page, "Person: alice").press("Enter");
  await expect(heading(page, "Person: alice")).toBeFocused();
}

test.use({ viewport: { width: 390, height: 844 }, colorScheme: "dark", reducedMotion: "reduce" });

test("Access navigation discovers a configured authority without Workbench and keeps denied distinct", async ({
  page,
  accessFixture: fixture,
  unconfiguredURL,
  partialAccessURL,
}) => {
  for (const [base, message] of [
    [unconfiguredURL, "Access administration is not configured."],
    [partialAccessURL, "Access is unavailable. Retry without signing in again."],
  ]) {
    await page.goto(base);
    await expect(heading(page, "Sign in to Agent Board")).toBeVisible();
    await expect(page.getByRole("link", { name: /^(Open Access|Sign in to Access)$/ })).toHaveCount(
      0,
    );
    await page.goto(base + person);
    await expect(page.getByRole("alert")).toHaveText(message);
    await expect(page.getByLabel("Access user token")).toHaveCount(0);
  }

  await page.goto(fixture.url);
  await link(page, "Sign in to Access").press("Enter");
  await expect(page).toHaveURL(fixture.url + accessPath);
  await submitAccessToken(page, fixture.affectedToken);
  await expect(page.getByRole("alert")).toHaveText("This account cannot administer Access.");
  await expect(button(page, "Admin")).toHaveCount(0);
  await expect(button(page, "Account")).toHaveCount(0);
  await link(page, "Agent Board").press("Enter");
  await expect(link(page, "Open Access")).toBeVisible();
  await link(page, "Open Access").press("Enter");
  await button(page, "Sign out of Access").click();
  await submitAccessToken(page, fixture.adminToken);
  await expect(heading(page, "Access")).toBeFocused();
  await openPerson(page);
  await expect(page).toHaveURL(fixture.url + person);
  await expect(page.getByRole("combobox", { name: "Namespace" })).toHaveCount(0);
  await expect(link(page, "Agent Board")).toBeVisible();
});

test("Access navigation returns to the exact duplicate Workbench entry across drawer and rail", async ({
  page,
  accessFixture: fixture,
}) => {
  await signIn(page, fixture.url);
  const work = consolePath(fixture.url, "/gateway", { area: "upstreams" });
  await page.goto(work);
  await page.goto(consolePath(fixture.url, "/inbox"));
  await page.goto(work);
  const origin = await page.evaluate(() => ({
    current: window.navigation.currentEntry?.key,
    duplicates: window.navigation.entries().filter((entry) => entry.url === location.href).length,
  }));
  expect(origin.duplicates).toBeGreaterThanOrEqual(2);

  await enterAccessFromAccount(page, "Sign in to Access");
  await submitAccessToken(page, fixture.adminToken);
  await expect(page).toHaveURL(fixture.url + accessPath);
  await expect(page.getByRole("main")).toHaveCount(1);
  await expect(page.getByRole("combobox", { name: "Namespace" })).toHaveCount(0);
  await button(page, "Open navigation").press("Enter");
  const admin = button(page, "Admin");
  const current = link(page, "Access");
  await expect(admin).toHaveAttribute("aria-expanded", "true");
  await expect(current).toHaveAttribute("aria-current", "page");
  await current.press("Shift+Tab");
  await expect(admin).toBeFocused();
  await page.setViewportSize({ width: 820, height: 844 });
  await expect(button(page, "Collapse navigation")).toBeVisible();
  await expect(admin).toBeFocused();
  await expect(admin).toBeInViewport();
  await expect(current).toHaveAttribute("aria-current", "page");
  await expect(page.locator("body")).toHaveCSS("background-color", "rgb(29, 38, 52)");

  await openPerson(page);
  await expect(link(page, "Back to people and workloads")).not.toHaveAttribute(
    "aria-current",
    "page",
  );
  await link(page, "Back to people and workloads").press("Enter");
  await expect(link(page, "Person: alice")).toBeFocused();
  await openPerson(page);
  await button(page, "Back to Workbench").press("Enter");
  await expect(page).toHaveURL(work);
  expect(await page.evaluate(() => window.navigation.currentEntry?.key)).toBe(origin.current);
  await expect(button(page, "Account")).toBeFocused();
  await expect(page.getByRole("combobox", { name: "Namespace" })).toContainText(namespace);
  await expect(heading(page, "Upstreams")).toBeVisible();
  await enterAccessFromAccount(page, "Open Access");
  await button(page, "Sign out of Access").click();
  await expect(page.getByLabel("Access user token")).toBeVisible();
  await button(page, "Back to Workbench").click();
  await expect(page).toHaveURL(work);
  await expectAccount(page, owner);
});

test("Access navigation discards a scoped return after Workbench is replaced in a sibling tab", async ({
  page,
  context,
  accessFixture: fixture,
}) => {
  await signIn(page, fixture.url);
  await page.goto(consolePath(fixture.url, "/gateway", { area: "upstreams" }));
  await enterAccessFromAccount(page, "Sign in to Access");
  await submitAccessToken(page, fixture.adminToken);
  await openPerson(page);
  await expect(button(page, "Back to Workbench")).toBeVisible();
  const sibling = await context.newPage();
  try {
    await sibling.goto(consolePath(fixture.url, "/"));
    await signOut(sibling);
    await expect(heading(sibling, "Sign in to Agent Board")).toBeVisible();
    await signIn(sibling, fixture.url, guest);
    await page.bringToFront();
    await expect(heading(page, "Person: alice")).toBeVisible();
    // If the host did not background the original document, the Back action must still reverify.
    await button(page, "Back to Workbench").or(link(page, "Agent Board")).press("Enter");
    await expect(page).toHaveURL(`${fixture.url}/`);
    await expect(heading(page, "Execution")).toBeVisible();
    await expectAccount(page, guest);
    await expect(heading(page, "Upstreams")).toHaveCount(0);
  } finally {
    await sibling.close();
  }
});

test("Access navigation keeps its loader and content across a genuine Workbench outage and unconfirmed sign-out", async ({
  page,
  context,
  accessFixture: fixture,
}) => {
  await signIn(page, fixture.url);
  await enterAccessFromAccount(page, "Sign in to Access");
  await submitAccessToken(page, fixture.adminToken);
  await openPerson(page);
  await button(page, "Account").press("Enter");
  await expect(account(page).getByText(owner, { exact: true })).toBeVisible();
  fixture.setWorkbenchAvailable(false);
  try {
    await page.route("**/_serverFn/**", async (route) => {
      if (route.request().method() === "POST") await route.abort("failed");
      else await route.fallback();
    });
    await button(account(page), "Sign out").click();
    await expect(button(account(page), "Check session")).toBeFocused();
    await expect(heading(page, "Person: alice")).toBeVisible();
    await expect(heading(page, "Namespace memberships")).toBeVisible();
    const cold = await context.newPage();
    try {
      await cold.goto(fixture.url + person);
      await expect(heading(cold, "Person: alice")).toBeVisible();
      await expect(button(cold, "Account")).toHaveCount(0);
    } finally {
      await cold.close();
    }
  } finally {
    fixture.setWorkbenchAvailable(true);
  }
  await page.unroute("**/_serverFn/**");
  await button(account(page), "Check session").click();
  await expect(page.getByText("Sign-out failed. Try again from Account.")).toBeVisible();
  await signOut(page);
  await expect(link(page, "Agent Board")).toBeVisible();
  await expect(button(page, "Account")).toHaveCount(0);
  await expect(heading(page, "Person: alice")).toBeVisible();
  await expect(page).toHaveURL(fixture.url + person);
});

test("Access navigation separates outage from a cross-tab Access revocation", async ({
  page,
  context,
  accessFixture: fixture,
}) => {
  const principal = { kind: PrincipalKind.PRINCIPAL_KIND_USER, subjectId: "access-reviewer" };
  const authority = new AccessAuthority({
    address: fixture.address,
    authorityId: fixture.authorityId,
    token: fixture.adminToken,
    tls: readFileSync(fixture.ca),
    timeoutMs: 3000,
    expectedPrincipal: principal,
  });
  const sibling = await context.newPage();
  try {
    const issued = await authority.issueCredential(
      IssueCredentialRequest.fromPartial({
        requestId: randomUUID(),
        principal,
        label: "navigation-session",
      }),
    );
    const credentialId = issued.receipt?.event?.result?.credential?.id;
    if (!credentialId || !issued.bearer)
      throw new Error("Fixture did not issue a user credential.");
    await signIn(page, fixture.url);
    await enterAccessFromAccount(page, "Sign in to Access");
    await submitAccessToken(page, issued.bearer);
    await button(page, "Back to Workbench").click();
    await expect(page).toHaveURL(consolePath(fixture.url, "/"));
    await expect(heading(page, "Execution")).toBeVisible();
    await fixture.control("stop");
    try {
      await enterAccessFromAccount(page, "Open Access");
      await expect(page.getByRole("alert")).toHaveText(
        "Access is unavailable. Retry without signing in again.",
      );
      await expect(page.getByLabel("Access user token")).toHaveCount(0);
      await expect(button(page, "Admin")).toHaveCount(0);
    } finally {
      await fixture.control("start");
    }
    await button(page, "Try again").click();
    await expect(heading(page, "People and workloads")).toBeVisible();
    await button(page, "Back to Workbench").click();
    await expect(page).toHaveURL(consolePath(fixture.url, "/"));
    await expect(heading(page, "Execution")).toBeVisible();
    await expectAccount(page, owner);
    await button(page, "Open navigation").press("Enter");
    await button(page, "Admin").click();
    await expect(link(page, "Access")).toBeVisible();
    await link(page, "Access").press("Shift+Tab");
    await expect(button(page, "Admin")).toBeFocused();

    const confirming = await context.newPage();
    const hold = new AbortController();
    try {
      await confirming.goto(fixture.url + person);
      await expect(heading(confirming, "Person: alice")).toBeFocused();
      await button(confirming, "Downgrade to member in red").press("Enter");
      await expect(confirming.getByRole("alertdialog")).toBeVisible();
      await confirming.route("**/_serverFn/**", async (route) => {
        if (route.request().method() !== "GET") return route.fallback();
        const response = await route.fetch();
        if (!hold.signal.aborted) await once(hold.signal, "abort");
        await route.fulfill({ response });
      });
      await sibling.goto(fixture.url + person);
      await expect(heading(sibling, "Person: alice")).toBeVisible();
      await button(sibling, "Sign out of Access").click();
      await expect(sibling.getByLabel("Access user token")).toBeVisible();
      await expect(confirming.getByText("Refreshing Access…")).toBeVisible();
      await expect(confirming.getByText("Enabled", { exact: true })).toHaveCount(0);
      await expect(confirming.getByRole("alertdialog")).toHaveCount(0);
      hold.abort();
      await expect(confirming.getByLabel("Access user token")).toBeVisible();
      await expect(confirming.getByRole("alertdialog")).toHaveCount(0);
      await expect(heading(confirming, "Access")).toBeFocused();
    } finally {
      hold.abort();
      await confirming.close();
    }
    await expect(button(page, "Admin")).toHaveCount(0);
    await expect(button(page, "Open navigation")).toBeFocused();
    await expectAccount(page, owner);

    await enterAccessFromAccount(page, "Sign in to Access");
    await submitAccessToken(page, issued.bearer);
    await authority.revokeCredential(
      RevokeCredentialRequest.fromPartial({ requestId: randomUUID(), principal, credentialId }),
    );
    await page.goto(fixture.url + person);
    await expect(page.getByLabel("Access user token")).toBeVisible();
    await expect(heading(page, "Person: alice")).toHaveCount(0);
    await expectAccount(page, owner);
  } finally {
    await sibling.close();
    authority.close();
  }
});

test("Access navigation respects an unsaved Workbench publication draft", async ({
  page,
  accessFixture: fixture,
}) => {
  await signIn(page, fixture.url);
  const work = consolePath(fixture.url, "/gateway", {
    area: "publications",
    publication: "console-mcp-legacy",
  });
  await page.goto(work);
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await alias.fill("keep-this-publication-draft");
  await button(page, "Account").press("Enter");
  const entry = link(account(page), "Sign in to Access");
  const confirmation = page.waitForEvent("dialog");
  const departure = entry.press("Enter");
  const dialog = await confirmation;
  try {
    expect(dialog.message()).toBe("Discard unsaved changes to this publication?");
  } finally {
    await dialog.dismiss();
  }
  await departure;
  await expect(page).toHaveURL(work);
  await expect(entry).toBeFocused();
  await button(account(page), "Close account").press("Enter");
  await expect(alias).toHaveValue("keep-this-publication-draft");
  await expect(alias).toBeEditable();
});

test("Access navigation without native entry proof returns to the canonical scoped Workbench route", async ({
  page,
  accessFixture: fixture,
}) => {
  // Exercise a browser without navigation-entry proof; leave its real History API intact.
  await page.addInitScript(() => Object.defineProperty(window, "navigation", { value: undefined }));
  await signIn(page, fixture.url);
  const work = consolePath(fixture.url, "/gateway", { area: "upstreams" });
  await page.goto(work);
  await enterAccessFromAccount(page, "Sign in to Access");
  await submitAccessToken(page, fixture.adminToken);
  await openPerson(page);
  await button(page, "Back to Workbench").click();
  await expect(page).toHaveURL(work);
  await expect(heading(page, "Upstreams")).toBeVisible();
  await expect(button(page, "Account")).toBeFocused();
});
