import { AgentBoard } from "@agent-board/sdk";
import { EventEmitter, once } from "node:events";
import type { Locator, Page } from "@playwright/test";
import { readFileSync } from "node:fs";
import {
  a2aFixture,
  button,
  consolePath,
  expect,
  expectAccount,
  fixtureValue,
  gatewayWorkspace,
  guest,
  heading,
  link,
  namespace,
  owner,
  providerWitness,
  signIn,
  test,
  text,
} from "./console";
import { grantTrace, seedGrantTrace, tracePrincipal as principal } from "./gateway-grant-fixture";

const grantHeading = "Configured grants";
const configuredLink = "View configured grants";
const principalList = "Configured grant principals";
const untrustedDecision =
  "These are saved grants, not a current invocation decision or a live endpoint check.";
const { alias, publication, upstream, permission: savedPermission } = grantTrace;

async function grantRPCs() {
  const response = await providerWitness("configured-grant-rpcs");
  expect(response.ok).toBe(true);
  return (await response.json()) as { ReadConfiguredGrantContext: number; ListGrants: number };
}

async function focusRingVisible(control: Locator) {
  await expect(control).toBeFocused();
  await expect
    .poll(() =>
      control.evaluate((element) => {
        const rect = element.getBoundingClientRect();
        const { outlineStyle, outlineWidth, outlineOffset, boxShadow } = getComputedStyle(element);
        const margin = Math.max(
          2,
          (Number.parseFloat(outlineWidth) || 0) + (Number.parseFloat(outlineOffset) || 0),
        );
        if (outlineStyle === "none" && boxShadow === "none") return false;
        if (
          rect.left < margin ||
          rect.right > innerWidth - margin ||
          rect.top < margin ||
          rect.bottom > innerHeight - margin
        )
          return false;
        return element.contains(
          document.elementFromPoint(rect.x + rect.width / 2, rect.y + rect.height / 2),
        );
      }),
    )
    .toBe(true);
}

async function reflow(page: Page, control: Locator, url: string) {
  for (const [width, height] of [
    [1440, 900],
    [850, 850],
    [390, 844],
    [1440, 900],
  ]) {
    await page.setViewportSize({ width, height });
    await expect(page).toHaveURL(url);
    await focusRingVisible(control);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(
      width,
    );
  }
}

function grantURL(base: string, source: Record<string, string>, extra?: Record<string, string>) {
  return consolePath(base, "/gateway", {
    area: "grants",
    grantSource: JSON.stringify(source),
    ...extra,
  });
}

test("saved alias on upstream page two keeps draft, exact grant cursor and visible return focus", async ({
  page,
  consoleURL,
  operator,
}) => {
  const admin = operator.gateway.admin;
  const target = await seedGrantTrace(operator);
  const before = await admin.virtualServers.getManaged(publication);
  const baseline = await grantRPCs();
  await page.setViewportSize({ width: 1440, height: 900 });
  await signIn(page, consoleURL);
  await (await gatewayWorkspace(page, "Tool catalog")).press("Enter");
  await link(page, "Upstreams").press("Enter");
  await link(page, upstream).press("Enter");
  await link(page, "Next page").press("Enter");
  const source = link(page, `${publication} / ${alias}`);
  await expect(source).toBeVisible();
  const usesPage = page.url();
  expect(new URL(usesPage).searchParams.has("usesPageToken")).toBe(true);
  await source.press("Enter");
  const opener = link(page, `Configured grants for ${alias}`);
  await expect(opener).toBeVisible();
  const savedDetail = page.url();
  const aliasField = page.getByRole("textbox", { name: /^Alias\b/ });
  await expect(aliasField).toHaveValue(alias);
  await aliasField.fill("unsaved-grant-test-edit");
  let selectedReads = 0;
  page.on("request", (request) => {
    const url = decodeURIComponent(request.url());
    if (url.includes("/_serverFn/") && url.includes("grantSource")) selectedReads++;
  });
  const aborted = page.waitForEvent("dialog").then(async (dialog) => {
    expect(dialog.message()).toBe("Discard unsaved changes to this publication?");
    await dialog.dismiss();
  });
  await opener.press("Enter");
  await aborted;
  await expect(page).toHaveURL(savedDetail);
  await expect(aliasField).toHaveValue("unsaved-grant-test-edit");
  expect(selectedReads).toBe(0);
  expect(await grantRPCs()).toEqual(baseline);

  const accepted = page.waitForEvent("dialog").then((dialog) => dialog.accept());
  await opener.press("Enter");
  await accepted;
  await expect(heading(page, grantHeading)).toBeFocused();
  const first = page.url();
  const rows = page.getByRole("list", { name: principalList }).getByRole("listitem");
  await expect(rows).toHaveCount(50);
  expect(selectedReads).toBe(1);
  await expect(rows.first()).toContainText(principal(0));
  await expect(rows.last()).toContainText(principal(49));
  await expect(text(page, savedPermission)).toBeVisible();
  await expect(text(page, untrustedDecision)).toBeVisible();
  const next = link(page, "Next page");
  await page.keyboard.press("Tab");
  await reflow(page, next, first);
  await next.press("Enter");
  await expect(rows).toHaveCount(2);
  await expect(rows.first()).toContainText(principal(50));
  await expect(rows.last()).toContainText("grant-trace-tail-workload");
  const second = page.url();
  expect(new URL(second).searchParams.get("grantPageToken")).toBeTruthy();
  await page.reload();
  await expect(rows).toHaveCount(2);
  await page.goBack();
  await expect(page).toHaveURL(first);
  await expect(rows).toHaveCount(50);
  await page.goBack();
  await expect(page).toHaveURL(savedDetail);
  await reflow(page, opener, savedDetail);
  await page.keyboard.press("Tab");
  await expect(aliasField).toBeFocused();
  await expect(aliasField).toHaveValue(alias);
  expect(await admin.virtualServers.getManaged(publication)).toEqual(before);
  await opener.press("Enter");
  await expect(rows).toHaveCount(50);
  await expectAccount(page, owner);
  await page.goBack();
  await expect(page).toHaveURL(savedDetail);
  await expect(opener).toBeVisible();
  await expect(button(page, "Account")).toBeFocused();
  await page.goForward();
  await expect(page).toHaveURL(first);
  await expect(rows).toHaveCount(50);
  await expect(button(page, "Account")).toBeFocused();
  await link(page, "Return to saved binding").press("Enter");
  await expect(page).toHaveURL(savedDetail);
  await focusRingVisible(opener);
  await link(page, `Return to uses for ${upstream}`).press("Enter");
  await expect(page).toHaveURL((url) => {
    url.searchParams.delete("traceFocus");
    return url.href === usesPage;
  });
  await expect(source).toBeFocused();
  await source.press("Enter");
  await opener.press("Enter");
  await expect(rows).toHaveCount(50);
  await admin.virtualServers.put({
    id: publication,
    tools: [{ alias, ...target, revision: "r2" }],
  });
  await page.goBack();
  await expect(heading(page, publication)).toBeFocused();
  await page.goto(second);
  await expect(page.getByRole("alert")).toContainText("This saved binding was removed or changed.");
  await expect(text(page, savedPermission)).toHaveCount(0);
  await expect(rows).toHaveCount(0);
  await expect
    .poll(async () => (await grantRPCs()).ReadConfiguredGrantContext)
    .toBeGreaterThan(baseline.ReadConfiguredGrantContext);
  await link(page, "All grants").press("Enter");
  await expect.poll(async () => (await grantRPCs()).ListGrants).toBe(baseline.ListGrants + 1);
});

test("exact command revisions retain their configured-grants context, even without a deployment", async ({
  page,
  guestPage,
  consoleURL,
  operator,
}) => {
  const capability = "runtime-marker";
  const admin = operator.gateway.admin;
  await admin.grants.allow({
    principalKind: "user",
    subjectId: guest,
    permission: "fixture-runtime",
  });
  try {
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/gateway", { area: "commands" }));
    await link(page, `${capability} · r3`).press("Enter");
    await expect(text(page, "No matching deployment")).toBeVisible();
    const detail = page.url();
    const opener = link(page, configuredLink);
    await opener.press("Enter");
    await expect(text(page, `${capability} / r3`)).toBeVisible();
    await expect(text(page, "fixture-runtime")).toBeVisible();
    await expect(text(page, untrustedDecision)).toBeVisible();
    await expect(page.getByRole("list", { name: principalList })).toContainText(guest);
    const grants = page.url();
    await page.reload();
    await expect(text(page, `${capability} / r3`)).toBeVisible();
    await link(page, "Return to command revision").press("Enter");
    await expect(page).toHaveURL(detail);
    await expect(opener).toBeFocused();
    await page.goBack();
    await expect(page).toHaveURL(grants);
    await expect(heading(page, grantHeading)).toBeFocused();
    await signIn(guestPage, consoleURL, guest);
    await guestPage.goto(grants);
    await expect(guestPage.getByRole("alert")).toContainText("does not have permission");
    await expect(text(guestPage, "fixture-runtime")).toHaveCount(0);
    await expect(link(guestPage, "All grants")).toHaveCount(0);
    await page.goto(
      grantURL(consoleURL, { kind: "command", capability, revision: "missing-revision" }),
    );
    await expect(page.getByRole("alert")).toContainText(
      "configured command revision could not be found",
    );
    await page.goto(grantURL(consoleURL, { kind: "command", capability }));
    await expect(page.getByRole("alert")).toHaveText("This configured grant selection is invalid.");
  } finally {
    await admin.grants.revoke({
      principalKind: "user",
      subjectId: guest,
      permission: "fixture-runtime",
    });
  }
});

test("a response from an older entry cannot replace grants or focus for the same URL", async ({
  page,
  consoleURL,
  operator,
}) => {
  const admin = operator.gateway.admin;
  const grant = {
    principalKind: "user",
    permission: "fixture-runtime",
    subjectId: "entry-old-grantee",
  };
  const replacement = { ...grant, subjectId: "entry-current-grantee" };
  const barrier = new EventEmitter();
  const received = once(barrier, "received");
  const release = once(barrier, "release");
  const finished = once(barrier, "finished");
  await admin.grants.allow(grant);
  try {
    await signIn(page, consoleURL);
    await page.goto(
      consolePath(consoleURL, "/gateway", {
        area: "commands",
        capability: "runtime-marker",
        revision: "r1",
      }),
    );
    const opener = link(page, configuredLink);
    const detail = page.url();
    const grants = new URL((await opener.getAttribute("href"))!, detail).href;
    let holding = false;
    await page.route("**/_serverFn/**", async (route) => {
      if (holding || !decodeURIComponent(route.request().url()).includes("grantSource"))
        return route.continue();
      const response = await route.fetch();
      if (!(await response.text()).includes(grant.subjectId)) return route.fulfill({ response });
      holding = true;
      barrier.emit("received");
      try {
        await release;
        await route.fulfill({ response });
      } finally {
        barrier.emit("finished");
      }
    });
    await opener.press("Enter");
    await received;
    await expect(page).toHaveURL(grants);
    await expect(text(page, grant.subjectId)).toHaveCount(0);
    await page.goBack();
    await expect(page).toHaveURL(detail);
    await expect(opener).toBeVisible();
    await admin.grants.revoke(grant);
    await admin.grants.allow(replacement);
    await opener.press("Enter");
    await expect(page).toHaveURL(grants);
    await expect(text(page, replacement.subjectId)).toBeVisible();
    const back = link(page, "Return to command revision");
    await back.focus();
    barrier.emit("release");
    await finished;
    await expect(text(page, replacement.subjectId)).toBeVisible();
    await expect(text(page, grant.subjectId)).toHaveCount(0);
    await expect(back).toBeFocused();
  } finally {
    barrier.emit("release");
    await page.unrouteAll({ behavior: "ignoreErrors" });
    await admin.grants.revoke(grant);
    await admin.grants.revoke(replacement);
  }
});

test("A2A uses the serving listener for grants and distinguishes remapped, unresolved and unavailable", async ({
  page,
  consoleURL,
}) => {
  const replacement = new AgentBoard({
    address: fixtureValue("AGENT_BOARD_VERIFY_A2A_REPLACEMENT"),
    tls: readFileSync(fixtureValue("AGENT_BOARD_SDK_CA")),
    token: fixtureValue("AGENT_BOARD_SDK_TOKEN"),
    namespace,
  });
  const permission = "fixture-listener-only-a2a";
  const admin = replacement.gateway.admin;
  const served = {
    id: "console-a2a",
    revision: "",
    protocol: "a2a" as const,
    upstreamId: "fixture-replacement",
    permission,
  };
  const grant = { principalKind: "workload", subjectId: "listener-only-workload", permission };
  try {
    await admin.capabilities.put(served);
    await admin.grants.allow(grant);
    await a2aFixture("initial");
    const counts = await a2aFixture();
    await signIn(page, consoleURL);
    const list = consolePath(consoleURL, "/gateway", { area: "a2a" });
    await page.goto(list);
    await link(page, "/__verify/grants-route").press("Enter");
    await expect(button(page, "Verify route")).toHaveCount(0);
    await link(page, configuredLink).press("Enter");
    await expect(text(page, "fixture-live-a2a")).toBeVisible();
    await a2aFixture("replacement");
    await page.reload();
    await expect(page.getByRole("alert")).toContainText("This A2A route was remapped.");
    await expect(text(page, "fixture-live-a2a")).toHaveCount(0);
    await page.goto(list);
    await link(page, "/__verify/Agent").press("Enter");
    const opener = link(page, configuredLink);
    await opener.press("Enter");
    await expect(text(page, permission)).toBeVisible();
    await expect(text(page, grant.subjectId)).toBeVisible();
    await expect(text(page, "fixture-live-a2a")).toHaveCount(0);
    await link(page, "Return to A2A route").press("Enter");
    await expect(opener).toBeFocused();
    await admin.grants.revoke(grant);
    await opener.press("Enter");
    await expect(text(page, "No grants configured for this permission.")).toBeVisible();
    await expect(text(page, permission)).toBeVisible();
    await a2aFixture("unavailable");
    await page.reload();
    await expect(page.getByRole("alert")).toHaveText("Gateway did not return a response.");
    await expect(text(page, permission)).toHaveCount(0);
    await a2aFixture("replacement");
    await button(page, "Try again").press("Enter");
    await expect(heading(page, grantHeading)).toBeFocused();
    await expect(text(page, "No grants configured for this permission.")).toBeVisible();
    for (const [path, capability, message] of [
      ["/__verify/AGENT", "console-a2a", "This exact A2A path is not mounted in this namespace."],
      [
        "/__verify/unresolved",
        "unregistered-a2a",
        "This A2A route has no resolved configured capability.",
      ],
    ]) {
      await page.goto(grantURL(consoleURL, { kind: "a2a", path, capability }));
      await expect(page.getByRole("alert")).toHaveText(message);
      await expect(page.getByRole("list", { name: principalList })).toHaveCount(0);
    }
    expect(await a2aFixture()).toEqual(counts);
  } finally {
    await a2aFixture("initial");
    await admin.grants.revoke(grant);
    await admin.capabilities.put({ ...served, permission: "fixture-live-a2a" });
    replacement.close();
  }
});
