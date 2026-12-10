import type { AgentBoard } from "@agent-board/sdk";
import {
  button,
  consolePath,
  expect,
  fixtureValue,
  providerWitness,
  signIn,
  test,
  text,
  unique,
} from "./console";

type StopWitness = {
  handle: string;
  interrupts: number;
  exit_code: number | null;
  finished_at: string | null;
  status_drops: number;
  background_held: boolean;
};

const fixtureLimit = {
  annotation: {
    type: "fixture limit",
    description:
      "Uses the OpenSandbox-compatible HTTP boundary and a supervised local child, not a container.",
  },
};

async function startStopFixture(operator: AgentBoard) {
  const { tasks, runs } = operator.execution;
  const task = await tasks.create(unique("stop-recovery"), {
    workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
    argv: ["sdk-stop-recovery"],
    schedule: { kind: "manual" },
  });
  const { id } = await runs.start(task.id, unique("stop"), Buffer.alloc(0));
  const started = await providerWitness("run-started", { run_id: id });
  expect(started.status, "the selected Run reached the provider").toBe(204);
  const attempts = await runs.listAttempts(id);
  expect(attempts.map((attempt) => attempt.state)).toEqual(["running"]);
  const attemptId = attempts[0].id;
  const query = { run_id: id, attempt_id: attemptId };
  const witness = async (): Promise<StopWitness> => {
    const response = await providerWitness("stop-recovery", query);
    expect(response.status, "provider witness for this Run and Attempt").toBe(200);
    return response.json();
  };
  const control = async (
    mode: "interrupt" | "observe" | "hold-background" | "release-background",
  ) => {
    const response = await providerWitness("stop-recovery", query, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ mode }),
    });
    expect(response.status, `set ${mode} for this Run and Attempt`).toBe(200);
    await response.body?.cancel();
  };
  const initial = await witness();
  expect(initial).toMatchObject({ interrupts: 0, exit_code: null, finished_at: null });
  expect(initial.handle).not.toBe("");
  return { id, attemptId, initial, witness, control };
}

for (const delivery of ["received", "lost"] as const) {
  test(
    `Execution: manual retry keeps an unconfirmed stop pending (${delivery} reply)`,
    fixtureLimit,
    async ({ page, consoleURL, operator }) => {
      const { runs } = operator.execution;
      const target = await startStopFixture(operator);
      await target.control("hold-background");
      const runId = target.id;
      await signIn(page, consoleURL);
      await page.goto(consolePath(consoleURL, "/", { run: runId }));
      const detail = page.getByRole("region", { name: "Run", exact: true });
      const definition = (value: string) => text(detail, value).and(detail.getByRole("definition"));
      const retry = button(detail, "Retry remote stop");
      await expect(retry).toHaveCount(0);
      await button(detail, "Cancel Run").click();
      await button(detail, "Confirm cancellation").click();
      await expect(definition("Canceled")).toBeVisible();
      await expect(definition("Confirmation pending")).toBeVisible();
      const afterCancel = await target.witness();
      expect(afterCancel).toMatchObject({ handle: target.initial.handle, background_held: true });
      expect(afterCancel.interrupts).toBeGreaterThan(0);
      const canceled = await runs.summary(runId);
      const canceledAttempts = await runs.listAttempts(runId);
      expect(canceled).toMatchObject({ state: "canceled", commandStop: "pending" });
      expect(canceledAttempts.map(({ id, state }) => ({ id, state }))).toEqual([
        { id: target.attemptId, state: "canceled" },
      ]);

      await page.reload();
      await expect(text(detail, runId)).toBeVisible();
      await expect(definition("Confirmation pending")).toBeVisible();
      await expect(retry).toBeVisible();
      await expect(button(detail, "Cancel Run")).toHaveCount(0);
      const refresh = button(detail, "Refresh Run");
      const read = page.waitForResponse(
        (response) =>
          response.request().method() === "GET" &&
          new URL(response.url()).pathname.includes("/_serverFn/"),
      );
      await refresh.click();
      expect(await (await read).finished()).toBeNull();
      await expect(definition("Confirmation pending")).toBeVisible();
      // Only the browser's manual retry can now claim this exact pending stop.
      expect(await target.witness()).toEqual(afterCancel);

      const lostNotice = detail.getByRole("alert").filter({ hasText: "stop retry response" });
      if (delivery === "lost") {
        await page.route("**/_serverFn/**", async (route) => {
          const request = route.request();
          if (request.method() !== "POST" || !request.postData()?.includes(runId)) {
            return route.continue();
          }
          const response = await route.fetch();
          expect(response.ok()).toBe(true);
          await route.abort("failed");
        });
      }
      await retry.press("Enter");
      if (delivery === "lost") {
        await expect(lostNotice).toBeVisible();
      } else {
        await expect(
          text(detail, "Stop retry request completed. See Remote command stop for the result."),
        ).toBeVisible();
      }
      // The exact provider saw this action while automatic dispatch was held,
      // but it still cannot confirm termination.
      await expect(definition("Confirmation pending")).toBeVisible();
      expect(await target.witness()).toMatchObject({
        handle: target.initial.handle,
        interrupts: afterCancel.interrupts + 1,
        background_held: true,
        exit_code: null,
        finished_at: null,
      });
      expect(await runs.summary(runId)).toEqual(canceled);

      await target.control("observe");
      await target.control("release-background");
      await expect.poll(async () => (await runs.summary(runId)).commandStop).toBe("confirmed");
      await refresh.click();
      await expect(lostNotice).toHaveCount(0);
      await expect(definition("Confirmed")).toBeVisible();
      await expect(definition("Canceled")).toBeVisible();
      await expect(retry).toHaveCount(0);
      expect(await runs.summary(runId)).toEqual({ ...canceled, commandStop: "confirmed" });
      expect(await runs.listAttempts(runId)).toEqual(canceledAttempts);
    },
  );
}

test(
  "Execution: reconcile a pending stop in the background without stopping another Run",
  fixtureLimit,
  async ({ page, consoleURL, operator }) => {
    const { runs } = operator.execution;
    const target = await startStopFixture(operator);
    const unrelated = await startStopFixture(operator);
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/", { run: target.id }));
    const detail = page.getByRole("region", { name: "Run", exact: true });
    const definition = (value: string) => text(detail, value).and(detail.getByRole("definition"));
    await button(detail, "Cancel Run").click();
    await button(detail, "Confirm cancellation").click();
    await expect(definition("Confirmation pending")).toBeVisible();

    // No Retry or second Cancel after the first cancellation returns.
    await target.control("interrupt");
    await expect.poll(async () => (await target.witness()).exit_code).not.toBeNull();
    await expect.poll(async () => (await target.witness()).status_drops).toBeGreaterThan(0);
    expect(await runs.summary(target.id)).toMatchObject({
      state: "canceled",
      commandStop: "pending",
    });
    const stopped = await target.witness();
    expect(stopped.handle).toBe(target.initial.handle);
    expect(stopped.background_held).toBe(false);
    expect(stopped.finished_at).toEqual(expect.any(String));
    await target.control("observe");
    await expect.poll(async () => (await runs.summary(target.id)).commandStop).toBe("confirmed");
    await page.reload();
    await expect(definition("Confirmed")).toBeVisible();
    await expect(button(detail, "Retry remote stop")).toHaveCount(0);
    expect(await target.witness()).toMatchObject({
      handle: stopped.handle,
      exit_code: stopped.exit_code,
      finished_at: stopped.finished_at,
    });
    expect(await unrelated.witness()).toEqual(unrelated.initial);
    expect(await runs.summary(unrelated.id)).toMatchObject({ state: "running" });
    await unrelated.control("observe");
    await runs.cancel(unrelated.id);
  },
);

test("Execution: a terminal Run without a recorded stop cannot retry it", async ({
  page,
  consoleURL,
  operator,
}) => {
  const run = fixtureValue("AGENT_BOARD_SDK_FIRST");
  await operator.execution.runs.wait(run, { deadline: Date.now() + 8_000 });
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/", { run }));
  const detail = page.getByRole("region", { name: "Run", exact: true });
  await expect(text(detail, "Succeeded").and(detail.getByRole("definition"))).toBeVisible();
  await expect(text(detail, "Remote command stop")).toHaveCount(0);
  await expect(button(detail, "Retry remote stop")).toHaveCount(0);
});
