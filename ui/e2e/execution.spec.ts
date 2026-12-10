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
    await link(page, "Back to Task").click();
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
  const actualParent = link(detail, "sdk-finish");
  await expect(actualParent).toHaveAttribute(
    "href",
    new RegExp(`task=${fixtureValue("AGENT_BOARD_SDK_TASK")}`),
  );
  await link(detail, "Back to runs").click();
  await expect(heading(page, "Runs for other-command")).toBeVisible();
});
