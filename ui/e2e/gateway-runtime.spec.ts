import { createHash } from "node:crypto";
import { EventEmitter, once } from "node:events";
import { readFileSync } from "node:fs";
import {
  button,
  consolePath,
  expect,
  expectAccount,
  fixtureValue,
  heading,
  link,
  owner,
  providerWitness,
  signIn,
  signOut,
  test,
  text,
} from "./console";

const resultRegion = "Invocation result";
const command = "runtime-marker";
const inventory = "Registered commands";
const back = "All registered commands";
const commandLabel = (revision: string) => `${command} · ${revision}`;

function artifactDigest(revision: string) {
  const file = new URL(
    `../../internal/toolruntime/testdata/inspection-${revision}.wasm`,
    import.meta.url,
  );
  return createHash("sha256").update(readFileSync(file)).digest("hex");
}

for (const width of [1280, 390]) {
  test(`Registered commands: inspect and invoke the selected unpublished WASM revision at ${width}px`, async ({
    page,
    consoleURL,
  }) => {
    await page.setViewportSize({ width, height: 844 });
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/gateway", { area: "upstreams" }));
    if (width === 390) {
      await button(page, "Open navigation").press("Enter");
      await link(page.getByRole("dialog", { name: "Agent Board" }), inventory).press("Enter");
    } else await link(page, inventory).click();
    let submissions = 0;
    page.on("request", (request) => {
      if (request.method() === "POST" && request.url().includes("/_serverFn/")) submissions++;
    });
    for (const revision of ["r2", "r1"]) {
      const row = link(page, commandLabel(revision));
      if (width === 390) {
        await row.press("Enter");
        await expect(page.getByRole("region", { name: commandLabel(revision) })).toBeFocused();
        await page.keyboard.press("Tab");
        await expect(link(page, back)).toBeFocused();
      } else {
        await row.click();
      }
      const pin = text(page, artifactDigest(revision));
      await expect(pin).toBeVisible();
      await expect(text(page, "Matched WASM registration")).toBeVisible();
      await expect(text(page, "Not invoked")).toBeVisible();
      await page.reload();
      await expect(pin).toBeVisible();
      await expect(text(page, "Not invoked")).toBeVisible();
      if (revision === "r2") await link(page, back).press("Enter");
    }
    expect(submissions).toBe(0);
    await button(page, "Invoke tool").press("Enter");
    const result = page.getByRole("region", { name: resultRegion });
    await expect(text(result, "Tool completed")).toBeVisible();
    await text(result, "Raw result").press("Enter");
    await expect(result.locator('pre[aria-label="Raw result"]')).toHaveText('{"marker":"r1"}');
    expect(submissions).toBe(1);
    await link(page, back).press("Enter");
    await link(page, commandLabel("r3")).press("Enter");
    await expect(text(page, "No matching deployment")).toBeVisible();
    await expect(text(page, "Not invoked")).toBeVisible();
    await expect(button(page, "Invoke tool")).toHaveCount(0);
    await expect(text(page, artifactDigest("r1"))).toHaveCount(0);
    expect(submissions).toBe(1);
  });
}

test("Registered commands: a late receipt cannot populate a different revision", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await page.goto(
    consolePath(consoleURL, "/gateway", { area: "commands", capability: command, revision: "r1" }),
  );
  const barrier = new EventEmitter();
  const ready = once(barrier, "fetched");
  const gate = once(barrier, "release");
  const delivered = page.waitForResponse(
    (response) => response.url().includes("/_serverFn/") && response.request().method() === "POST",
  );
  await page.route("**/_serverFn/**", async (route) => {
    if (route.request().method() !== "POST") return route.continue();
    const response = await route.fetch();
    barrier.emit("fetched");
    await gate;
    await route.fulfill({ response });
  });
  try {
    await button(page, "Invoke tool").click();
    await ready;
    await link(page, back).click();
    await link(page, commandLabel("r2")).click();
    await expect(heading(page, commandLabel("r2"))).toBeVisible();
  } finally {
    barrier.emit("release");
  }
  const response = await delivered;
  expect(response.ok()).toBeTruthy();
  expect(await response.text()).toContain("marker");
  const result = page.getByRole("region", { name: resultRegion });
  await expect(text(result, "Not invoked")).toBeVisible();
  await expect(text(result, "Raw result")).toHaveCount(0);
});

test("Registered commands: inspection remains available after revoking the invocation grant", async ({
  page,
  consoleURL,
  operator,
}) => {
  await signIn(page, consoleURL);
  const grant = { principalKind: "user", subjectId: owner, permission: "fixture-runtime" };
  try {
    await operator.gateway.admin.grants.revoke(grant);
    await page.goto(
      consolePath(consoleURL, "/gateway", {
        area: "commands",
        capability: command,
        revision: "r1",
      }),
    );
    await expect(text(page, "Matched WASM registration")).toBeVisible();
    await expect(text(page, "Invocation is not allowed for this account.")).toBeVisible();
    await expect(text(page, "Not invoked")).toBeVisible();
    await expect(button(page, "Invoke tool")).toHaveCount(0);
  } finally {
    await operator.gateway.admin.grants.allow(grant);
  }
});

async function runtimeRPCs() {
  const response = await providerWitness("runtime-rpcs");
  expect(response.ok).toBe(true);
  return (await response.json()) as {
    InspectCommandRevision: number;
    InvokeCapability: number;
  };
}

test("Registered commands: a replacement operator must review before invoking from the old form", async ({
  page,
  consoleURL,
}) => {
  const revisionURL = consolePath(consoleURL, "/gateway", {
    area: "commands",
    capability: command,
    revision: "r1",
  });
  const replacementSubject = "console-runtime-operator";
  await signIn(page, consoleURL);
  const before = await runtimeRPCs();
  await page.goto(revisionURL);
  await expect(text(page, artifactDigest("r1"))).toBeVisible();
  await expect
    .poll(async () => (await runtimeRPCs()).InspectCommandRevision)
    .toBeGreaterThan(before.InspectCommandRevision);
  const baseline = await runtimeRPCs();
  const invoke = button(page, "Invoke tool");
  const args = page.getByRole("textbox", { name: /^Arguments/ });
  const result = page.getByRole("region", { name: resultRegion });
  const marker = result.locator('pre[aria-label="Raw result"]');
  await invoke.click();
  await expect(text(result, "Tool completed")).toBeVisible();
  await text(result, "Raw result").click();
  await expect(marker).toHaveText('{"marker":"r1"}');
  await expect
    .poll(async () => (await runtimeRPCs()).InvokeCapability)
    .toBe(baseline.InvokeCapability + 1);

  await args.fill("{");
  await invoke.click();
  await expect(text(result, "No result for this submission.")).toBeVisible();
  await expect(text(result, "Not invoked")).toHaveCount(0);
  await expect(marker).toHaveCount(0);
  await args.fill("{}");
  await expect(text(result, "No result for this submission.")).toBeVisible();

  const other = await page.context().newPage();
  try {
    await other.goto(consolePath(consoleURL, "/"));
    await signOut(other);
    await other
      .getByLabel("User token")
      .fill(fixtureValue("AGENT_BOARD_VERIFY_RUNTIME_OPERATOR_TOKEN"));
    await button(other, "Sign in").press("Enter");
    await expectAccount(other, replacementSubject);
    await other.goto(revisionURL);
    await expect(button(other, "Invoke tool")).toBeEnabled();
    await expect(text(other, artifactDigest("r1"))).toBeVisible();
    await expect
      .poll(async () => (await runtimeRPCs()).InspectCommandRevision)
      .toBe(baseline.InspectCommandRevision + 1);

    await expectAccount(page, owner);
    await invoke.click();
    await expect(heading(result, "Account changed")).toBeVisible();
    await expect(result.getByRole("alert")).toContainText("The signed-in account changed.");
    await expect(heading(result, "Gateway rejected the invocation")).toHaveCount(0);
    await expect(invoke).toBeDisabled();
    await expect(marker).toHaveCount(0);
    await button(result, "Review current command").click();
    await expect(page).toHaveURL(revisionURL);
    await expectAccount(page, replacementSubject);
    await expect(text(page, artifactDigest("r1"))).toBeVisible();
    await expect(text(result, "Not invoked")).toBeVisible();
    await expect
      .poll(async () => (await runtimeRPCs()).InspectCommandRevision)
      .toBe(baseline.InspectCommandRevision + 2);
    expect((await runtimeRPCs()).InvokeCapability).toBe(baseline.InvokeCapability + 1);

    await invoke.click();
    await expect(text(result, "Tool completed")).toBeVisible();
    await text(result, "Raw result").click();
    await expect(marker).toHaveText('{"marker":"r1"}');
    await expect
      .poll(async () => (await runtimeRPCs()).InvokeCapability)
      .toBe(baseline.InvokeCapability + 2);
  } finally {
    await other.close();
  }
});
