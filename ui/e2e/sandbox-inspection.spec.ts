import {
  button,
  consolePath,
  expect,
  fixtureImage,
  fixtureValue,
  heading,
  providerWitness,
  signIn,
  test as consoleTest,
  text,
  unique,
} from "./console";
import { type RestartableWorkspace, withRestartableWorkspace } from "./workspace-restart";

const test = consoleTest.extend<{ workspace: RestartableWorkspace }>({
  // oxlint-disable-next-line eslint/no-empty-pattern -- Playwright requires fixture destructuring.
  workspace: async ({}, provide) => withRestartableWorkspace(provide),
});

type LifecycleWitness = { provider_id: string; gets: number; deletes: number };

async function lifecycle(workspace: string): Promise<LifecycleWitness> {
  const response = await providerWitness("sandbox-lifecycle", { workspace_id: workspace });
  expect(response.ok, `provider witness for ${workspace}`).toBe(true);
  return response.json();
}

async function setMode(workspace: string, mode: "retain" | "offline" | "normal" | "absent") {
  const endpoint = new URL(
    "/__verify/sandbox-lifecycle",
    fixtureValue("AGENT_BOARD_SDK_COMMAND_STARTED_URL"),
  );
  endpoint.searchParams.set("workspace_id", workspace);
  const response = await fetch(endpoint, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ mode }),
    signal: AbortSignal.timeout(5_500),
  });
  expect(response.ok, `set provider fixture for ${workspace} to ${mode}`).toBe(true);
}

test(
  "Sandbox: recover a dropped delete reply after restarting Workspace at the exact URL",
  {
    annotation: {
      type: "fixture limit",
      description:
        "Workspace restarts on the same database. The loopback provider retains the sandbox after DELETE; this does not prove process exit.",
    },
  },
  async ({ page, workspace }) => {
    const { consoleURL, workspaces } = workspace;
    const { id } = await workspaces.create({
      operationId: unique("inspect-delete"),
      image: fixtureImage,
    });
    const initial = await lifecycle(id);
    await signIn(page, consoleURL);
    // A client clock ahead of the recorded lease must not label a current binding expired.
    await page.clock.setFixedTime(new Date("2100-01-01T00:00:00Z"));
    const url = consolePath(consoleURL, "/sandbox", { workspace: id });
    await page.goto(url);
    const details = page.getByRole("region", { name: "Sandbox details", exact: true });
    const binding = details.getByRole("region", { name: "Recorded binding", exact: true });
    const observation = details.getByRole("region", { name: "Provider observation", exact: true });
    await expect(heading(details, id)).toBeVisible();
    await expect(text(binding, "Not expired at read")).toBeVisible();
    await expect(text(observation, "Not checked")).toBeVisible();
    expect(await lifecycle(id), "opening the exact URL is a DB-only read").toEqual(initial);

    const checkProvider = button(observation, "Check provider");
    await checkProvider.click();
    await expect(text(observation, "Present")).toBeVisible();
    await expect(text(observation, "Running")).toBeVisible();
    const checked = await lifecycle(id);
    expect(checked).toEqual({ ...initial, gets: initial.gets + 1 });
    const readAt = binding.locator("time").last();
    const priorRead = await readAt.innerText();

    await button(details, "Refresh details").click();
    await expect(readAt).not.toHaveText(priorRead);
    await expect(text(observation, "Not checked")).toBeVisible();
    await expect(observation.locator("time")).toHaveCount(0);
    expect(
      await lifecycle(id),
      "a fresh read clears the observation without another provider GET",
    ).toEqual(checked);

    await setMode(id, "retain");
    const serverFunctions = "**/_serverFn/**";
    let deleteReplyStatus: number | undefined;
    await page.route(serverFunctions, async (route) => {
      if (route.request().method() !== "POST" || deleteReplyStatus !== undefined) {
        return route.continue();
      }
      const reply = await route.fetch();
      deleteReplyStatus = reply.status();
      return route.abort("connectionreset");
    });
    await details.getByRole("checkbox", { name: "I reviewed the Task references above." }).check();
    await button(details, "Delete sandbox").click();
    await expect(details.getByRole("alert")).toHaveText(
      "Delete outcome is unknown. Refresh details before retrying.",
    );
    expect(deleteReplyStatus, "the browser lost a reply after the console handled the POST").toBe(
      200,
    );
    await page.unroute(serverFunctions);
    const deleted = await lifecycle(id);
    expect(deleted).toEqual({ ...checked, deletes: checked.deletes + 1 });

    await setMode(id, "offline");
    await workspace.restart();
    await page.reload();
    await expect(page).toHaveURL(url);
    await expect(heading(details, id)).toBeVisible();
    await expect(text(binding, "Deletion recorded")).toBeVisible();
    await expect(text(observation, "Not checked")).toBeVisible();
    const deleteActions = details.getByRole("button", { name: /^(Delete sandbox|Retry delete)$/ });
    await expect(deleteActions).toHaveCount(0);
    expect(
      await lifecycle(id),
      "restart and reload neither query the offline provider nor retry DELETE",
    ).toEqual(deleted);

    await checkProvider.click();
    await expect(text(observation, "Unavailable")).toBeVisible();
    await expect(observation.locator("time")).toBeVisible();
    const unavailable = await lifecycle(id);
    expect(unavailable.gets).toBeGreaterThan(deleted.gets);
    expect(unavailable.deletes).toBe(deleted.deletes);

    await setMode(id, "normal");
    await checkProvider.click();
    await expect(text(observation, "Present")).toBeVisible();
    await expect(text(binding, "Deletion recorded")).toBeVisible();
    await expect(
      text(observation, "A provider check does not confirm process exit or cleanup."),
    ).toBeVisible();
    const retained = await lifecycle(id);
    expect(retained).toEqual({ ...unavailable, gets: unavailable.gets + 1 });

    await setMode(id, "absent");
    await checkProvider.click();
    await expect(text(observation, "Absent")).toBeVisible();
    await expect(observation.locator("time")).toBeVisible();
    await expect(text(binding, "Deletion recorded")).toBeVisible();
    await expect(deleteActions).toHaveCount(0);
    expect(await lifecycle(id)).toEqual({ ...retained, gets: retained.gets + 1 });
  },
);
