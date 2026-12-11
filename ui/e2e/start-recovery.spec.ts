import type { AgentBoard } from "@agent-board/sdk";
import type { Frame, Page, Request } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  expectAccount,
  fixtureValue,
  foreignNamespace,
  gatewayWorkspace,
  guest,
  heading,
  link,
  namespace,
  owner,
  signIn,
  signOut,
  test,
  text,
  unique,
} from "./console";

const serverFunctions = "**/_serverFn/**";
const runInput = 'reports/금요일\n{"limit":3}';

function startBody(request: Request, taskId: string) {
  const body = request.method() === "POST" ? request.postData() : null;
  return body?.includes('"operationId"') && body.includes(JSON.stringify(taskId)) ? body : null;
}

async function holdStart(page: Page, taskId: string, drop = false) {
  let release!: () => void;
  let executed!: () => void;
  let settled!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const upstream = new Promise<void>((resolve) => {
    executed = resolve;
  });
  const delivered = new Promise<void>((resolve) => {
    settled = resolve;
  });
  const requests: string[] = [];
  await page.route(serverFunctions, async (route) => {
    const body = startBody(route.request(), taskId);
    if (!body) return route.continue();
    requests.push(body);
    if (requests.length !== 1) return route.continue();
    const response = await route.fetch();
    executed();
    await gate;
    try {
      if (drop) await route.abort("failed");
      else await route.fulfill({ response });
    } finally {
      settled();
    }
  });
  return { upstream, delivered, release, requests };
}

function newTask(operator: AgentBoard) {
  return operator.execution.tasks.create(unique("start-recovery"), {
    workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
    argv: ["sdk-finish"],
    schedule: { kind: "manual" },
  });
}

async function openTask(page: Page, consoleURL: string, taskId: string) {
  await signIn(page, consoleURL);
  const url = consolePath(consoleURL, "/", { task: taskId });
  await page.goto(url);
  return url;
}

async function onlyRun(operator: AgentBoard, taskId: string) {
  const { runs } = await operator.execution.runs.listSummaries({ taskId });
  expect(runs).toHaveLength(1);
  return runs[0].id;
}

async function selectNamespace(page: Page, next: string) {
  await page.getByRole("combobox", { name: "Namespace", exact: true }).click();
  await page.getByRole("option", { name: next, exact: true }).click();
  await expect(page).toHaveURL((url) => url.searchParams.get("namespace") === next);
}

async function signInHere(page: Page, subject: string) {
  const token = page.getByLabel("User token");
  await token.fill(
    fixtureValue(subject === guest ? "AGENT_BOARD_VERIFY_GUEST_TOKEN" : "AGENT_BOARD_SDK_TOKEN"),
  );
  await button(page, "Sign in").press("Enter");
  await expectAccount(page, subject);
}

for (const delivery of ["while away", "after returning"] as const) {
  test(`Execution: recover the exact Start receipt delivered ${delivery}`, async ({
    page,
    consoleURL,
    operator,
  }) => {
    const task = await newTask(operator);
    const taskURL = await openTask(page, consoleURL, task.id);
    const held = await holdStart(page, task.id);
    const unsolicitedRuns: string[] = [];
    const observeNavigation = (frame: Frame) => {
      if (frame === page.mainFrame() && new URL(frame.url()).searchParams.has("run")) {
        unsolicitedRuns.push(frame.url());
      }
    };
    page.on("framenavigated", observeNavigation);
    try {
      await page.getByLabel("Run input").fill(runInput);
      await button(page, "Start Run").press("Enter");
      await held.upstream;
      const runId = await onlyRun(operator, task.id);
      const newer = await operator.execution.runs.start(task.id, unique("later"), Buffer.alloc(0));
      expect((await operator.execution.runs.listSummaries({ taskId: task.id })).runs[0].id).toBe(
        newer.id,
      );

      await (await gatewayWorkspace(page, "Tool catalog")).click();
      await expect(heading(page, "Gateway")).toBeVisible();
      if (delivery === "while away") {
        held.release();
        await held.delivered;
        await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));
      }
      await page.goBack();
      await expect(page).toHaveURL(taskURL);
      if (delivery === "after returning") {
        await expect(text(page, "Starting Run…")).toBeVisible();
        await expect(page.getByLabel("Run input")).toHaveValue(runInput);
        await expect(page.getByLabel("Run input")).not.toBeEditable();
        held.release();
        await held.delivered;
      }
      const receipt = link(page, "Open Run");
      await expect(receipt).toBeVisible();
      await expect(page).toHaveURL(taskURL);
      expect(unsolicitedRuns).toEqual([]);
      page.off("framenavigated", observeNavigation);
      await receipt.press("Enter");
      await expect(page).toHaveURL((url) => url.searchParams.get("run") === runId);
      await expect(text(page, runId)).toBeVisible();
      expect(held.requests).toHaveLength(1);
      const { runs } = await operator.execution.runs.listSummaries({ taskId: task.id });
      expect(runs.map(({ id }) => id)).toEqual([newer.id, runId]);
    } finally {
      held.release();
      page.off("framenavigated", observeNavigation);
    }
  });
}

test("Execution: retry a lost Start reply without creating another Run", async ({
  page,
  consoleURL,
  operator,
}) => {
  const task = await newTask(operator);
  await openTask(page, consoleURL, task.id);
  const held = await holdStart(page, task.id, true);
  try {
    await page.getByLabel("Run input").fill(runInput);
    await button(page, "Start Run").click();
    await held.upstream;
    const runId = await onlyRun(operator, task.id);
    expect((await operator.execution.runs.get(runId)).input.toString("utf8")).toBe(runInput);

    await link(page, "Back to Execution").click();
    await expect(heading(page, "Execution")).toBeVisible();
    held.release();
    await held.delivered;
    await page.goBack();
    const retry = button(page, "Retry Start Run");
    await expect(retry).toBeEnabled();
    await expect(page.getByRole("alert")).toContainText("may already have completed");
    await expect(page.getByLabel("Run input")).toHaveValue(runInput);
    await expect(page.getByLabel("Run input")).not.toBeEditable();
    await retry.click();
    await expect(page).toHaveURL((url) => url.searchParams.get("run") === runId);
    await expect(text(page, runId)).toBeVisible();
    expect(held.requests).toHaveLength(2);
    expect(held.requests[1]).toBe(held.requests[0]);
    expect(await onlyRun(operator, task.id)).toBe(runId);

    await link(
      page.getByRole("navigation", { name: "Execution breadcrumbs" }),
      "sdk-finish",
    ).click();
    await expect(link(page, "Open Run")).toBeVisible();
    await button(page, "Start another Run").press("Enter");
    await expect(page.getByLabel("Run input")).toHaveValue("");
    await expect(page.getByLabel("Run input")).toBeFocused();
    await expect(button(page, "Start Run")).toBeEnabled();
    expect(await onlyRun(operator, task.id)).toBe(runId);
  } finally {
    held.release();
  }
});

test("Execution: fence a late Start reply across Task, namespace, and account changes", async ({
  page,
  consoleURL,
  operator,
}) => {
  const task = await newTask(operator);
  const neighbor = await newTask(operator);
  await openTask(page, consoleURL, task.id);
  const documentBefore = await page.evaluateHandle(() => document);
  const held = await holdStart(page, task.id);
  try {
    await page.getByLabel("Run input").fill(runInput);
    await button(page, "Start Run").click();
    await held.upstream;
    const runId = await onlyRun(operator, task.id);

    await link(page, "Back to Execution").click();
    await page.locator(`[id="task-${neighbor.id}"]`).click();
    await expect(page.getByLabel("Run input")).toHaveValue("");
    await expect(button(page, "Start Run")).toBeEnabled();
    await expect(link(page, "Open Run")).toHaveCount(0);
    await selectNamespace(page, foreignNamespace);
    await expect(heading(page, "Execution")).toBeVisible();
    await expect(page.getByLabel("Run input")).toHaveCount(0);
    await selectNamespace(page, namespace);
    await page.locator(`[id="task-${task.id}"]`).click();
    await expect(text(page, "Starting Run…")).toBeVisible();
    await expect(page.getByLabel("Run input")).toHaveValue(runInput);

    await signOut(page);
    await signInHere(page, guest);
    await selectNamespace(page, namespace);
    await expect(heading(page, "Execution")).toBeVisible();
    await expect(page.locator(`[id="task-${task.id}"]`)).toHaveCount(0);
    await expect(link(page, "Open Run")).toHaveCount(0);
    await signOut(page);
    await signInHere(page, owner);
    await selectNamespace(page, namespace);
    await page.locator(`[id="task-${task.id}"]`).click();
    const returnedToTask = page.url();
    const reply = page.waitForResponse((response) => !!startBody(response.request(), task.id));
    held.release();
    await held.delivered;
    await (await reply).finished();
    await (await gatewayWorkspace(page, "Tool catalog")).click();
    await expect(heading(page, "Gateway")).toBeVisible();
    await page.goBack();
    await expect(page).toHaveURL(returnedToTask);
    await expect(page.getByLabel("Run input")).toHaveValue("");
    await expect(button(page, "Start Run")).toBeEnabled();
    await expect(button(page, "Retry Start Run")).toHaveCount(0);
    await expect(link(page, "Open Run")).toHaveCount(0);
    expect(await documentBefore.evaluate((original) => original === document)).toBe(true);
    expect(held.requests).toHaveLength(1);
    expect(await onlyRun(operator, task.id)).toBe(runId);
  } finally {
    held.release();
    await documentBefore.dispose();
  }
});

test("Execution: reject a Start from a different subject without blocking a fresh Start", async ({
  page,
  consoleURL,
  operator,
}) => {
  const task = await newTask(operator);
  await openTask(page, consoleURL, task.id);
  let first = true;
  await page.route(serverFunctions, (route) => {
    const body = startBody(route.request(), task.id);
    if (!first || !body) return route.continue();
    first = false;
    return route.continue({ postData: body.replace(JSON.stringify(owner), JSON.stringify(guest)) });
  });
  const input = page.getByLabel("Run input");
  await input.fill(runInput);
  await button(page, "Start Run").click();
  await expect(page.getByRole("alert")).toContainText("does not have permission");
  expect((await operator.execution.runs.listSummaries({ taskId: task.id })).runs).toEqual([]);
  await expect(input).toHaveValue(runInput);
  await expect(input).toBeEditable();
  await input.fill("corrected input");
  await button(page, "Start Run").click();
  await expect(heading(page, "Run: sdk-finish")).toBeVisible();
  const runId = await onlyRun(operator, task.id);
  await expect(page).toHaveURL((url) => url.searchParams.get("run") === runId);
  expect((await operator.execution.runs.get(runId)).input.toString("utf8")).toBe("corrected input");
});
