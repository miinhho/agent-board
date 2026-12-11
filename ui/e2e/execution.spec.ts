import { AttemptReason, type Timestamp } from "@agent-board/sdk";
import {
  button,
  consolePath,
  expect,
  fixtureValue,
  heading,
  link,
  namespace,
  providerWitness,
  signIn,
  test,
  text,
  unique,
} from "./console";

const localSandbox = "Uses the loopback OpenSandbox-compatible fixture, not a real container.";

test("Execution: distinguish denied and unavailable launch admission in attempt history", async ({
  page,
  consoleURL,
  operator,
}) => {
  await signIn(page, consoleURL);
  for (const [fixture, reason, label] of [
    [
      "DENIED",
      AttemptReason.ATTEMPT_REASON_ADMISSION_DENIED,
      "Launch admission denied before submission",
    ],
    [
      "UNAVAILABLE",
      AttemptReason.ATTEMPT_REASON_ADMISSION_UNAVAILABLE,
      "Launch admission unavailable before submission",
    ],
  ] as const) {
    const run = fixtureValue(`AGENT_BOARD_VERIFY_ADMISSION_${fixture}`);
    const attempts = await operator.execution.runs.listAttempts(run);
    expect(attempts).toHaveLength(1);
    expect(attempts[0]).toMatchObject({ reason, state: "canceled", retriedAsAttempt: 0 });
    await page.goto(consolePath(consoleURL, "/", { run }));
    const table = page.getByRole("region", { name: "Attempts" }).getByRole("table");
    const row = table.getByRole("row").filter({ hasText: attempts[0].id });
    await expect(text(row, label)).toBeVisible();
    await expect(text(row, "Reason not recorded")).toHaveCount(0);
  }
});

test(
  "Execution: compare named Task runs and inspect one without losing the comparison",
  {
    annotation: { type: "fixture limit", description: localSandbox },
  },
  async ({ page, consoleURL, operator }) => {
    const taskId = fixtureValue("AGENT_BOARD_SDK_TASK");
    const first = fixtureValue("AGENT_BOARD_SDK_FIRST");
    const second = fixtureValue("AGENT_BOARD_SDK_SECOND");
    const deadline = Date.now() + 8_000;
    const summaries = await Promise.all(
      [first, second].map(async (id) => {
        await operator.execution.runs.wait(id, { deadline });
        return operator.execution.runs.summary(id);
      }),
    );
    await signIn(page, consoleURL);
    await link(page, "View runs for sdk-finish").press("Enter");
    const comparison = page.getByRole("region", { name: "Runs", exact: true });
    await expect(heading(comparison, "Runs for sdk-finish")).toBeVisible();
    await expect(page).toHaveURL((url) => url.searchParams.get("runTask") === taskId);
    const comparisonURL = page.url();
    for (const run of summaries) {
      const row = comparison.getByRole("row").filter({ has: page.locator(`[id="run-${run.id}"]`) });
      expect(run.state).toBe("succeeded");
      await expect(row.getByRole("cell", { name: "Succeeded" })).toBeVisible();
      const { createdAt, finishedAt } = run;
      if (!createdAt || !finishedAt) throw new Error("The fixture run did not finish");
      const elapsed =
        Number(finishedAt.seconds - createdAt.seconds) * 1000 +
        (finishedAt.nanos - createdAt.nanos) / 1e6;
      const duration = await row.getByRole("cell").last().innerText();
      expect(parseFloat(duration) * (duration.endsWith(" ms") ? 1 : 1000)).toBeCloseTo(elapsed, 6);
    }
    const selected = comparison.locator(`[id="run-${first}"]`);
    await selected.press("Enter");
    await expect(page).toHaveURL((url) => url.searchParams.get("run") === first);
    const detail = page.getByRole("region", { name: "Run", exact: true });
    await expect(heading(detail, "Run: sdk-finish")).toBeVisible();
    await expect(text(detail, "Succeeded").and(detail.getByRole("definition"))).toBeVisible();
    const attempts = await operator.execution.runs.listAttempts(first);
    await expect(
      detail
        .getByRole("definition")
        .filter({ hasText: new RegExp(`^${attempts.length}$`) })
        .first(),
    ).toBeVisible();
    await link(detail, "Back to runs").press("Enter");
    await expect(page).toHaveURL(comparisonURL);
    await expect(selected).toBeFocused();
    await page.goForward();
    await expect(heading(detail, "Run: sdk-finish")).toBeVisible();
    await page.reload();
    await expect(text(detail, first)).toBeVisible();
    await link(detail, "sdk-finish").click();
    await expect(page).toHaveURL(
      (url) =>
        url.searchParams.get("namespace") === namespace &&
        url.searchParams.get("task") === taskId &&
        !url.searchParams.has("run"),
    );
    await expect(heading(page, "Task: sdk-finish")).toBeVisible();
  },
);

test(
  "Execution: cancel a browser-started Run and interrupt its active stream",
  {
    annotation: {
      type: "fixture limit",
      description: `${localSandbox} It observes the stop request and stream disconnect, not process termination.`,
    },
  },
  async ({ page, consoleURL, operator }) => {
    const task = await operator.execution.tasks.create(unique("cancel"), {
      workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
      argv: ["sdk-cancel"],
      schedule: { kind: "manual" },
    });
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/", { task: task.id }));
    await expect(page).toHaveURL((url) => url.searchParams.get("task") === task.id);
    await button(page, "Start Run").press("Enter");
    await expect(button(page, "Cancel Run")).toBeVisible();
    const runId = new URL(page.url()).searchParams.get("run");
    if (!runId) throw new Error("Start Run did not select the new Run");
    const query = { run_id: runId };
    const started = await providerWitness("run-started", query);
    expect(started.status, "the selected Run reached the provider stream").toBe(204);

    await button(page, "Cancel Run").click();
    await expect(page.getByText(/Cancellation does not confirm/)).toBeVisible();
    await button(page, "Confirm cancellation").click();
    await expect(text(page, "Cancel response: Canceled.")).toBeVisible();
    const stopped = await providerWitness("run-stopped", query);
    expect(
      stopped.status,
      "the provider received an interrupt and observed stream disconnect for this Run",
    ).toBe(204);

    await page.reload();
    await expect(text(page, runId)).toBeVisible();
    await expect(text(page, "Canceled").and(page.getByRole("definition"))).toBeVisible();
    await expect(text(page, "Remote command stop")).toBeVisible();
    await link(
      page.getByRole("navigation", { name: "Execution breadcrumbs" }),
      "sdk-cancel",
    ).click();
    await expect(page).toHaveURL(
      (url) => url.searchParams.get("task") === task.id && !url.searchParams.has("run"),
    );
  },
);

test("Execution: restore a scrolled comparison on browser Back and explicit return", async ({
  page,
  consoleURL,
  operator,
}) => {
  const { tasks, runs } = operator.execution;
  const task = await tasks.create(unique("scroll"), {
    workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
    argv: ["sdk-finish"],
    schedule: { kind: "manual" },
  });
  for (let i = 0; i < 12; i++) await runs.start(task.id, unique("scroll"), Buffer.alloc(0));
  await page.setViewportSize({ width: 1440, height: 410 });
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/", { runTask: task.id }));
  const target = page
    .getByRole("region", { name: "Runs", exact: true })
    .locator('a[id^="run-"]')
    .last();
  const id = await target.getAttribute("id");
  if (!id) throw new Error("The comparison has no run link");
  const selected = page.locator(`[id="${id}"]`);
  const scroll = await selected.evaluate(
    (row) =>
      new Promise<number>((resolve, reject) => {
        const timeout = window.setTimeout(() => {
          document.removeEventListener("scroll", onScroll);
          reject(new Error("The desktop comparison did not scroll"));
        }, 3000);
        function onScroll() {
          window.clearTimeout(timeout);
          resolve(window.scrollY);
        }
        document.addEventListener("scroll", onScroll, { once: true });
        row.scrollIntoView({ block: "center" });
      }),
  );
  expect(scroll).toBeGreaterThan(0);
  await selected.press("Enter");
  await expect(heading(page, "Run: sdk-finish")).toBeVisible();
  await page.goBack();
  await expect(selected).toBeFocused();
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(scroll);
  await page.goForward();
  await expect(heading(page, "Run: sdk-finish")).toBeVisible();
  await link(page, "Back to runs").click();
  await expect(selected).toBeFocused();
  await expect.poll(() => page.evaluate(() => window.scrollY)).toBe(scroll);
});

test("Execution: a direct Run URL keeps its actual parent distinct from the comparison filter", async ({
  page,
  consoleURL,
  operator,
}) => {
  const compare = await operator.execution.tasks.create(unique("different"), {
    workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
    argv: ["other-command"],
    schedule: { kind: "manual" },
  });
  await signIn(page, consoleURL);
  await page.goto(
    consolePath(consoleURL, "/", {
      runTask: compare.id,
      run: fixtureValue("AGENT_BOARD_SDK_FIRST"),
    }),
  );
  const detail = page.getByRole("region", { name: "Run", exact: true });
  await expect(heading(detail, "Run: sdk-finish")).toBeVisible();
  const actualParent = link(
    page.getByRole("navigation", { name: "Execution breadcrumbs" }),
    "sdk-finish",
  );
  await expect(actualParent).toHaveAttribute(
    "href",
    new RegExp(`task=${fixtureValue("AGENT_BOARD_SDK_TASK")}`),
  );
  await link(detail, "Back to runs").click();
  await expect(heading(page, "Runs for other-command")).toBeVisible();
});

test("Execution: search older Tasks and return to the exact filtered page", async ({
  page,
  consoleURL,
  operator,
}) => {
  const workspaceId = fixtureValue("AGENT_BOARD_SDK_WORKSPACE");
  const executable = unique("discovery");
  const create = (argument: string) =>
    operator.execution.tasks.create(unique("search-task"), {
      workspaceId,
      argv: [executable, argument],
      schedule: { kind: "manual" },
    });
  const old = await create("first-config");
  const other = await create("second-config");
  for (let number = 0; number < 12; number++) await create(`new-${number}`);

  await signIn(page, consoleURL);
  const results = page.getByRole("region", { name: "Tasks", exact: true });
  await results.getByLabel("Command executable").fill(executable.toUpperCase());
  await results.getByLabel("Workspace ID").fill(workspaceId);
  await button(results, "Find Tasks").press("Enter");
  await expect(page).toHaveURL(
    (url) => url.searchParams.get("executable") === executable.toUpperCase(),
  );
  await expect(results.locator(`[id="task-${old.id}"]`)).toHaveCount(0);
  const nextPage = link(results, "Next page");
  await expect(nextPage).toHaveAttribute(
    "href",
    new RegExp(`(?:[?&])executable=${executable.toUpperCase()}(?:&|$)`),
  );
  await nextPage.press("Enter");
  await expect(page).toHaveURL(
    (url) =>
      Boolean(url.searchParams.get("taskPage")) &&
      url.searchParams.get("namespace") === namespace &&
      url.searchParams.get("workspace") === workspaceId &&
      url.searchParams.get("executable") === executable.toUpperCase(),
  );
  await expect(results.getByRole("region", { name: "Task results", exact: true })).toBeFocused();
  const resultsURL = page.url();
  const firstLink = results.locator(`[id="task-${old.id}"]`);
  const secondLink = results.locator(`[id="task-${other.id}"]`);
  await expect(results.getByRole("link", { name: executable, exact: true })).toHaveCount(2);
  await expect(results.getByText("first-config", { exact: true })).toHaveCount(0);
  await page.keyboard.press("Tab");
  await expect(secondLink).toBeFocused();

  await firstLink.press("Enter");
  await expect(heading(page, `Task: ${executable}`)).toBeVisible();
  await page.getByText("Command arguments", { exact: true }).click();
  await expect(page.locator("pre").filter({ hasText: "first-config" })).toBeVisible();
  await page.goBack();
  await expect(page).toHaveURL(resultsURL);
  await expect(firstLink).toBeFocused();
  await expect(results.getByLabel("Workspace ID")).toHaveValue(workspaceId);

  await page.setViewportSize({ width: 400, height: 760 });
  await secondLink.press("Enter");
  await expect(heading(page, `Task: ${executable}`)).toBeVisible();
  await page.getByText("Command arguments", { exact: true }).press("Enter");
  await expect(page.locator("pre").filter({ hasText: "second-config" })).toBeVisible();
  await link(page, "Back to Execution").press("Enter");
  await expect(page).toHaveURL(resultsURL);
  await expect(secondLink).toBeFocused();
});

function elapsedMs(start: Timestamp | undefined, end: Timestamp | undefined) {
  if (!start || !end) throw new Error("The fixture did not record both timestamps");
  return Number(end.seconds - start.seconds) * 1000 + (end.nanos - start.nanos) / 1e6;
}

function displayedMs(label: string) {
  const match = /^(\d+(?:\.\d+)?) (ms|s)$/.exec(label);
  if (!match) throw new Error(`Unexpected duration: ${label}`);
  return Number(match[1]) * (match[2] === "ms" ? 1 : 1000);
}

test(
  "Execution: identify a Run outside the Task results and explain its real retry",
  {
    annotation: { type: "fixture limit", description: localSandbox },
  },
  async ({ page, consoleURL, operator }) => {
    const { tasks, runs } = operator.execution;
    const task = await tasks.create(unique("retry-task"), {
      workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
      argv: ["sdk-retry-once"],
      schedule: { kind: "manual" },
      retryDelay: { seconds: 0n, nanos: 300_000_000 },
      maxFailures: 2,
    });
    const run = await runs.startSummary(task.id, unique("retry-run"));
    await runs.wait(run.id, { deadline: Date.now() + 8_000 });
    const [summary, attempts] = await Promise.all([
      runs.summary(run.id),
      runs.listAttempts(run.id),
    ]);
    expect(summary.state).toBe("succeeded");
    expect(
      attempts.map(({ number, state, exitCode, retriedAsAttempt }) => ({
        number,
        state,
        exitCode,
        retriedAsAttempt,
      })),
    ).toEqual([
      { number: 1, state: "failed", exitCode: 23, retriedAsAttempt: 2 },
      { number: 2, state: "succeeded", exitCode: 0, retriedAsAttempt: 0 },
    ]);
    expect(attempts[0].reason).toBe(AttemptReason.ATTEMPT_REASON_NONZERO_EXIT);
    const [first, second] = attempts;
    const durations = attempts.map(({ startedAt, finishedAt }) => elapsedMs(startedAt, finishedAt));
    const retryGap = elapsedMs(first.finishedAt, second.startedAt);
    const runElapsed = elapsedMs(summary.createdAt, summary.finishedAt);
    expect(retryGap).toBeGreaterThanOrEqual(300);
    expect(runElapsed).toBeGreaterThan(durations[0] + durations[1]);

    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/", { executable: unique("not-matched") }));
    await expect(text(page, "No Tasks match these filters.")).toBeVisible();
    const runLink = page.locator(`[id="run-${run.id}"]`);
    const runRow = page.getByRole("row").filter({ has: runLink });
    await expect(link(runRow, "sdk-retry-once")).toHaveAttribute(
      "href",
      new RegExp(`runTask=${task.id}`),
    );
    const resultsURL = page.url();
    await runLink.press("Enter");
    await expect(heading(page, "Run: sdk-retry-once")).toBeVisible();
    const table = page.getByRole("region", { name: "Attempts" }).getByRole("table");
    const rows = table.getByRole("row");
    await expect(rows).toHaveCount(3);
    await expect(rows.nth(1)).toContainText(first.id);
    await expect(rows.nth(1)).toContainText("Nonzero exit");
    await expect(rows.nth(1)).toContainText("Retried as Attempt 2");
    await expect(rows.nth(2)).toContainText(second.id);
    await expect(rows.nth(2)).toContainText("Succeeded");
    for (const [index, duration] of durations.entries()) {
      expect(
        displayedMs(
          await rows
            .nth(index + 1)
            .getByRole("cell")
            .nth(4)
            .innerText(),
        ),
      ).toBeCloseTo(duration, 6);
    }
    expect(
      displayedMs(await page.locator("dt:has-text('Run elapsed since creation') + dd").innerText()),
    ).toBeCloseTo(runElapsed, 6);

    await page.setViewportSize({ width: 390, height: 844 });
    const viewport = page.getByRole("group", { name: "Run attempts", exact: true });
    const attemptIdentity = text(rows.nth(1), "Attempt 1");
    const exitCode = rows.nth(1).getByRole("cell", { name: "23", exact: true });
    const before = await exitCode.evaluate((el) => el.getBoundingClientRect().left);
    expect(before).toBeGreaterThan(390);
    await viewport.hover();
    await page.mouse.wheel(2000, 0);
    await expect
      .poll(() => viewport.evaluate((el) => el.scrollWidth - el.clientWidth - el.scrollLeft))
      .toBeLessThanOrEqual(1);
    await expect(attemptIdentity).toBeInViewport();
    await expect(exitCode).toBeInViewport();
    const bounds = await viewport.evaluate((el) => el.getBoundingClientRect().toJSON());
    const identity = await attemptIdentity.evaluate((el) => el.getBoundingClientRect().toJSON());
    const exit = await exitCode.evaluate((el) => el.getBoundingClientRect().toJSON());
    expect(identity.left).toBeGreaterThanOrEqual(bounds.left);
    expect(identity.right).toBeLessThanOrEqual(exit.left);
    expect(exit.right).toBeLessThanOrEqual(bounds.right + 1);
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(
      391,
    );

    await link(page, "Back to runs").press("Enter");
    await expect(page).toHaveURL(resultsURL);
    await expect(runLink).toBeFocused();

    for (const filtered of [false, true]) {
      if (filtered) await page.goto(consolePath(consoleURL, "/", { runTask: task.id }));
      await runLink.focus();
      const returnURL = page.url();
      const scrollBox = page
        .getByRole("region", { name: "Runs", exact: true })
        .getByRole("group")
        .filter({ has: runLink });
      await scrollBox.hover();
      await page.mouse.wheel(2000, 0);
      await expect
        .poll(() => scrollBox.evaluate((el) => el.scrollWidth - el.clientWidth - el.scrollLeft))
        .toBeLessThanOrEqual(1);
      const position = await scrollBox.evaluate((el) => el.scrollLeft);
      if (!filtered) expect(position).toBeGreaterThan(0);

      await page.keyboard.press("Enter");
      await expect(heading(page, "Run: sdk-retry-once")).toBeVisible();
      await link(page, "Back to runs").press("Enter");
      await expect(page).toHaveURL(returnURL);
      await expect(runLink).toBeFocused();
      await expect(runLink).toBeInViewport({ ratio: 1 });
      await expect.poll(() => scrollBox.evaluate((el) => el.scrollLeft)).toBe(position);
      const clip = await scrollBox.evaluate((el) => el.getBoundingClientRect().toJSON());
      const outline = await runLink.evaluate((el) => {
        const { left, right } = el.getBoundingClientRect();
        const style = getComputedStyle(el);
        const outset = parseFloat(style.outlineWidth) + parseFloat(style.outlineOffset);
        return { left: left - outset, right: right + outset };
      });
      expect(outline.left).toBeGreaterThanOrEqual(clip.left);
      expect(outline.right).toBeLessThanOrEqual(clip.right);
    }
  },
);
