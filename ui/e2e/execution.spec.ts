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
  "Execution: open a Task's completed Runs and inspect an Attempt",
  {
    annotation: { type: "fixture limit", description: localSandbox },
  },
  async ({ page, consoleURL, operator }) => {
    const taskId = fixtureValue("AGENT_BOARD_SDK_TASK");
    const first = fixtureValue("AGENT_BOARD_SDK_FIRST");
    const second = fixtureValue("AGENT_BOARD_SDK_SECOND");
    const deadline = Date.now() + 8_000;
    await Promise.all([first, second].map((id) => operator.execution.runs.wait(id, { deadline })));
    await signIn(page, consoleURL);
    const tasks = page.getByRole("region", { name: "Tasks", exact: true });
    await link(tasks, "sdk-finish").click();
    await expect(page).toHaveURL((url) => url.searchParams.get("task") === taskId);
    await link(page, "Runs for this Task").click();
    await expect(page).toHaveURL((url) => url.searchParams.get("runTask") === taskId);
    const runs = page.getByRole("region", { name: "Runs", exact: true });
    await expect(link(runs, first)).toBeVisible();
    await expect(link(runs, second)).toBeVisible();
    await link(runs, first).click();
    await expect(page).toHaveURL((url) => url.searchParams.get("run") === first);
    await page.reload();
    const detail = page.getByRole("region", { name: "Run", exact: true });
    await expect(text(detail, first)).toBeVisible();
    await expect(text(detail, "Succeeded").and(detail.getByRole("definition"))).toBeVisible();
    const attempts = detail.getByRole("region", { name: "Attempts" });
    await expect(
      attempts
        .getByRole("row")
        .filter({ hasText: "Succeeded" })
        .getByRole("cell", { name: "0", exact: true }),
    ).toBeVisible();
    await link(detail, taskId).click();
    await expect(page).toHaveURL(
      (url) =>
        url.searchParams.get("namespace") === namespace &&
        url.searchParams.get("task") === taskId &&
        !url.searchParams.has("run"),
    );
    await expect(heading(page, "Task")).toBeVisible();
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
