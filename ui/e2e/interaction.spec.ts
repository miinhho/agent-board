import type { Page } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  fixtureImage,
  heading,
  fixtureValue,
  gatewayWorkspace,
  link,
  owner,
  signIn,
  test,
  text,
  unique,
} from "./console";

const serverFunctions = "**/_serverFn/**";

async function holdNextWrite(page: Page, afterCommit = false) {
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let reached!: () => void;
  const received = new Promise<void>((resolve) => {
    reached = resolve;
  });
  let writes = 0;
  await page.route(serverFunctions, async (route) => {
    if (route.request().method() !== "POST" || ++writes !== 1) return route.continue();
    if (afterCommit) {
      const response = await route.fetch();
      reached();
      await gate;
      return route.fulfill({ response });
    }
    reached();
    await gate;
    await route.continue();
  });
  return { received, release, writes: () => writes };
}

test("Navigation: retry a failed route loader without losing its scope", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  let blocked = 0;
  await page.route(serverFunctions, async (route) => {
    if (blocked++ === 0) await route.abort("failed");
    else await route.continue();
  });
  await (await gatewayWorkspace(page, "Tool catalog")).click();
  const retry = button(page, "Try again");
  await expect(retry).toBeVisible();
  await retry.click();
  await expect(link(page, "echo Revision r1")).toBeVisible();
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));
});

test("Gateway: locally rejected arguments do not retain a previous result", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/gateway", { capability: "echo", revision: "r1" }));
  const args = page.getByRole("textbox", { name: /^Arguments/ });
  await args.fill('{"text":"first"}');
  await button(page, "Invoke tool").click();
  await expect(text(page, "Tool completed")).toBeVisible();
  let writes = 0;
  page.on("request", (request) => {
    if (request.method() === "POST" && request.url().includes("/_serverFn/")) writes++;
  });
  await args.fill("{");
  await button(page, "Invoke tool").click();
  await expect(
    page.getByRole("alert").filter({ hasText: /Arguments must be a JSON object/ }),
  ).toBeVisible();
  await expect(text(page, "No result for this submission.")).toBeVisible();
  await expect(text(page, "Not invoked")).toHaveCount(0);
  await expect(text(page, "Tool completed")).toHaveCount(0);
  await expect(text(page, "Raw result")).toHaveCount(0);
  expect(writes).toBe(0);
});

test("Gateway: confirm only the selected grant, with keyboard dismissal", async ({
  page,
  consoleURL,
  operator,
}) => {
  const target = { principalKind: "user", subjectId: owner, permission: unique("grant") } as const;
  const other = { ...target, permission: unique("grant") };
  await operator.gateway.admin.grants.allow(target);
  await operator.gateway.admin.grants.allow(other);
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "grants" }));
  const revoke = button(page, `Revoke ${target.permission} from ${owner}`);
  await revoke.press("Enter");
  const dialog = page.getByRole("alertdialog", { name: "Revoke grant?" });
  await expect(dialog).toContainText(target.permission);
  await expect(dialog).toContainText(owner);
  await expect(button(dialog, "Cancel")).toBeFocused();
  await button(dialog, "Cancel").press("Escape");
  await expect(revoke).toBeFocused();
  expect(await operator.gateway.admin.grants.list()).toEqual(
    expect.arrayContaining([expect.objectContaining(target), expect.objectContaining(other)]),
  );
  await revoke.press("Enter");
  await button(dialog, "Revoke grant").press("Enter");
  await expect(revoke).toHaveCount(0);
  await expect(heading(page, "Grants")).toBeFocused();
  const grants = await operator.gateway.admin.grants.list();
  expect(grants).not.toContainEqual(expect.objectContaining(target));
  expect(grants).toContainEqual(expect.objectContaining(other));
});

test("Inbox: a publish refreshes the subscription opened while it was pending", async ({
  page,
  consoleURL,
  operator,
}) => {
  const topic = unique("topic"),
    subscription = unique("subscription"),
    messageId = unique("message");
  await signIn(page, consoleURL);
  await link(page, "Inbox").click();
  const filters = page.getByRole("form", { name: "Filter subscriptions" });
  await filters.getByRole("textbox", { name: "Subscription ID", exact: true }).fill(subscription);
  await button(filters, "Search subscriptions").click();
  await expect(text(page, "No subscriptions match these filters.")).toBeVisible();
  await text(page, "Assign a subscription").click();
  const register = page.getByRole("form", { name: "Register subscription" });
  await register.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await register.getByRole("textbox", { name: /^Subscription ID/ }).fill(subscription);
  await register.getByRole("textbox", { name: /^Workload ID/ }).fill("sdk-worker");
  await button(register, "Register subscription").click();
  await expect(link(page, subscription)).toBeVisible();
  await text(page, "Compose a message").click();
  const compose = page.getByRole("form", { name: "Publish message" });
  await compose.getByRole("textbox", { name: /^Topic/ }).fill(topic);
  await compose.getByRole("textbox", { name: /^Message ID/ }).fill(messageId);
  await compose.getByRole("textbox", { name: /^Payload/ }).fill("published while navigating");
  const hold = await holdNextWrite(page);
  try {
    await button(compose, "Publish message").click();
    await hold.received;
    await link(page, subscription).click();
    await expect(heading(page, "Deliveries")).toBeVisible();
    await expect(link(page, messageId)).toHaveCount(0);
  } finally {
    hold.release();
  }
  await expect(link(page, messageId)).toBeVisible();
  expect((await operator.inbox.listDeliveries(subscription)).deliveries).toMatchObject([
    { messageId },
  ]);
  await expect(page).toHaveURL((url) => url.searchParams.get("subscriptionId") === subscription);
});

test("Sandbox: retain the confirmed create after leaving its form", async ({
  page,
  consoleURL,
  operator,
}) => {
  const before = (await operator.workspaces.list()).workspaces.map(({ id }) => id);
  await signIn(page, consoleURL);
  await link(page, "Sandbox").click();
  await link(page, "Create sandbox").click();
  const form = page.getByRole("form", { name: "Create sandbox" });
  await form.getByRole("textbox", { name: /^Image/ }).fill(fixtureImage);
  const hold = await holdNextWrite(page, true);
  try {
    await button(form, "Create sandbox").click();
    await hold.received;
    await link(page, "Back to sandbox inventory").click();
    await expect(heading(page, "Sandbox inventory")).toBeVisible();
  } finally {
    hold.release();
  }
  const newBindings = (await operator.workspaces.list()).workspaces.filter(
    ({ id }) => !before.includes(id),
  );
  expect(newBindings).toHaveLength(1);
  const [{ id }] = newBindings;
  await link(page, "Create sandbox").click();
  await expect(
    page.getByText(`Create confirmed for sandbox ${id}.`, { exact: true }),
  ).toBeVisible();
  await button(page, "Open sandbox").click();
  await expect(page).toHaveURL((url) => url.searchParams.get("workspace") === id);
  await expect(text(page, id)).toBeVisible();
  expect(hold.writes()).toBe(1);
});

test("Execution: discard a checkpoint preview read before a Run refresh", async ({
  page,
  consoleURL,
  operator,
}) => {
  const { tasks, runs, worker } = operator.execution;
  const task = await tasks.create(unique("checkpoint"), {
    workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
    argv: ["sdk-wait-once"],
    schedule: { kind: "manual" },
  });
  const run = await runs.start(task.id, unique("run"), Buffer.alloc(0));
  try {
    let attemptId = "";
    await expect
      .poll(async () => {
        attemptId = (await runs.get(run.id)).activeAttemptId ?? "";
        return attemptId;
      })
      .not.toBe("");
    const attempt = { runId: run.id, attemptId };
    const started = new URL(fixtureValue("AGENT_BOARD_SDK_WORKER_STARTED_URL"));
    started.search = new URLSearchParams({ run_id: run.id, attempt_id: attemptId }).toString();
    expect((await fetch(started, { signal: AbortSignal.timeout(5500) })).status).toBe(204);
    await worker.checkpoint(attempt, Buffer.from("before refresh"));
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/", { run: run.id }));
    const preview = button(page, "Preview checkpoint");
    await preview.click();
    await expect(text(page, "before refresh")).toBeVisible();
    await button(page, "Hide checkpoint preview").click();
    const hold = await holdNextWrite(page, true);
    try {
      await preview.click();
      await hold.received;
      await worker.checkpoint(attempt, Buffer.from("after refresh"));
      await button(page, "Refresh Run").click();
      await expect(preview).toBeVisible();
    } finally {
      hold.release();
    }
    await preview.click();
    await expect(text(page, "after refresh")).toBeVisible();
    await expect(text(page, "before refresh")).toHaveCount(0);
  } finally {
    await runs.cancel(run.id);
  }
});
