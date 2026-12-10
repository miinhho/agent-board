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
};

for (const delivery of ["received", "lost"] as const) {
  test(
    `Execution: retry a terminal Run's pending remote stop after reload (${delivery} reply)`,
    {
      annotation: {
        type: "fixture limit",
        description:
          "Exercises the OpenSandbox-compatible HTTP boundary and a supervised local child, not a real container.",
      },
    },
    async ({ page, consoleURL, operator }) => {
      const { tasks, runs } = operator.execution;
      const task = await tasks.create(unique("stop-recovery"), {
        workspaceId: fixtureValue("AGENT_BOARD_SDK_WORKSPACE"),
        argv: ["sdk-stop-recovery"],
        schedule: { kind: "manual" },
      });
      await signIn(page, consoleURL);
      const { id: runId } = await runs.start(task.id, unique("stop"), Buffer.alloc(0));
      const started = await providerWitness("run-started", { run_id: runId });
      expect(started.status, "the selected Run reached the provider").toBe(204);
      const attempts = await runs.listAttempts(runId);
      expect(attempts.map((attempt) => attempt.state)).toEqual(["running"]);
      const attemptId = attempts[0].id;
      const query = { run_id: runId, attempt_id: attemptId };
      const witness = async (): Promise<StopWitness> => {
        const response = await providerWitness("stop-recovery", query);
        expect(response.status, "provider witness for this Run and Attempt").toBe(200);
        return response.json();
      };
      const initial = await witness();
      expect(initial).toMatchObject({ interrupts: 0, exit_code: null, finished_at: null });
      expect(initial.handle).not.toBe("");

      await page.goto(consolePath(consoleURL, "/", { run: runId }));
      const detail = page.getByRole("region", { name: "Run", exact: true });
      const definition = (value: string) => text(detail, value).and(detail.getByRole("definition"));
      const retry = button(detail, "Retry remote stop");
      await expect(retry).toHaveCount(0);
      await button(detail, "Cancel Run").click();
      await button(detail, "Confirm cancellation").click();
      await expect(definition("Canceled")).toBeVisible();
      await expect(definition("Confirmation pending")).toBeVisible();
      await expect.poll(async () => (await witness()).interrupts).toBe(1);
      expect(await witness()).toEqual({ ...initial, interrupts: 1 });
      const canceled = await runs.summary(runId);
      const canceledAttempts = await runs.listAttempts(runId);
      expect(canceled).toMatchObject({ state: "canceled", commandStop: "pending" });
      expect(canceledAttempts.map(({ id, state }) => ({ id, state }))).toEqual([
        { id: attemptId, state: "canceled" },
      ]);

      await page.reload();
      await expect(text(detail, runId)).toBeVisible();
      await expect(definition("Canceled")).toBeVisible();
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
      expect(await witness()).toEqual({ ...initial, interrupts: 1 });

      await retry.press("Enter");
      await expect(
        text(detail, "Stop retry request completed. See Remote command stop for the result."),
      ).toBeVisible();
      const stopped = await witness();
      expect(stopped).toMatchObject({ handle: initial.handle, interrupts: 2 });
      expect(stopped.exit_code).toEqual(expect.any(Number));
      expect(stopped.finished_at).toEqual(expect.any(String));
      await expect(definition("Confirmation pending")).toBeVisible();
      expect(await runs.summary(runId)).toEqual(canceled);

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
        await expect(definition("Confirmation pending")).toBeVisible();
        await refresh.click();
        await expect(lostNotice).toHaveCount(0);
      } else {
        await expect(detail.getByRole("region", { name: "Run actions" })).toBeFocused();
      }
      await expect(definition("Confirmed")).toBeVisible();
      await expect(definition("Canceled")).toBeVisible();
      await expect(retry).toHaveCount(0);
      expect(await witness()).toEqual({ ...stopped, interrupts: 3 });

      await page.reload();
      await expect(definition("Confirmed")).toBeVisible();
      await expect(retry).toHaveCount(0);
      expect(await runs.summary(runId)).toEqual({ ...canceled, commandStop: "confirmed" });
      expect(await runs.listAttempts(runId)).toEqual(canceledAttempts);
      expect(await witness()).toEqual({ ...stopped, interrupts: 3 });
    },
  );
}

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
