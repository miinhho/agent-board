import type { APIResponse, Page, Route } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  fixtureImage,
  link,
  providerWitness,
  signIn,
  test,
  text,
  unique,
} from "./console";

const serverFunctions = "**/_serverFn/**";

function targetsWorkspace(payload: string | null, workspace: string) {
  return payload?.includes('"workspace"') && payload.includes(JSON.stringify(workspace));
}

async function holdDetailRead(page: Page, workspace: string) {
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let read!: (reply: APIResponse) => void;
  const ready = new Promise<APIResponse>((resolve) => {
    read = resolve;
  });
  let matchedReads = 0;
  let held: Promise<void> | undefined;
  const handle = (route: Route) => {
    const request = route.request();
    const payload = new URL(request.url()).searchParams.get("payload");
    if (
      request.method() !== "GET" ||
      !targetsWorkspace(payload, workspace) ||
      ++matchedReads !== 1
    ) {
      return route.continue();
    }
    held = route.fetch().then(async (response) => {
      read(response);
      await gate;
      await route.fulfill({ response });
    });
    return held;
  };
  await page.route(serverFunctions, handle);
  return {
    ready,
    finish: async () => {
      release();
      try {
        // Unrouting first can resume the browser request before we fulfill the held reply.
        await held;
      } finally {
        await page.unroute(serverFunctions, handle);
      }
      expect(matchedReads, "one selected Workspace read per refresh").toBe(1);
    },
  };
}

async function lifecycle(workspace: string): Promise<{ gets: number; deletes: number }> {
  const response = await providerWitness("sandbox-lifecycle", { workspace_id: workspace });
  expect(response.ok).toBe(true);
  return response.json();
}

test("Sandbox: block deletion during refresh and require a fresh read for retry", async ({
  page,
  consoleURL,
  operator,
}) => {
  const { id } = await operator.workspaces.create({
    operationId: unique("delete-refresh"),
    image: fixtureImage,
  });
  const initial = await lifecycle(id);
  const url = consolePath(consoleURL, "/sandbox", { workspace: id });
  await signIn(page, consoleURL);
  await link(page, "Sandbox").click();
  await text(page, "Open by exact Workspace ID").press("Enter");
  const lookup = page.getByRole("textbox", { name: "Workspace ID", exact: true });
  await lookup.fill(id);
  await lookup.press("Enter");
  await expect(page).toHaveURL(url);

  const details = page.getByRole("region", { name: "Sandbox details", exact: true });
  const refresh = button(details, "Refresh details");
  const reviewed = details.getByRole("checkbox", { name: "I reviewed the Task references above." });
  const remove = button(details, "Delete sandbox");
  const retry = button(details, "Retry delete");
  const alert = details.getByRole("alert");
  await reviewed.check();
  await expect(remove).toBeEnabled();

  const beforeDelete = await holdDetailRead(page, id);
  try {
    await refresh.click();
    expect((await beforeDelete.ready).ok(), "the selected binding was read before any delete").toBe(
      true,
    );
    await expect(text(details, fixtureImage)).toBeVisible();
    await expect(reviewed).toBeDisabled();
    await expect(reviewed).not.toBeChecked();
    await expect(remove).toBeDisabled();
  } finally {
    await beforeDelete.finish();
  }
  await expect(reviewed).toBeEnabled();
  await expect(remove).toBeDisabled();
  expect(
    await lifecycle(id),
    "refresh did not query or delete the sandbox at its provider",
  ).toEqual(initial);

  let interrupted = false;
  const dropDelete = async (route: Route) => {
    const request = route.request();
    const body = request.postData();
    if (
      interrupted ||
      request.method() !== "POST" ||
      !targetsWorkspace(body, id) ||
      !body?.includes('"review"')
    ) {
      return route.continue();
    }
    interrupted = true;
    await route.abort("connectionreset");
  };
  await page.route(serverFunctions, dropDelete);
  await reviewed.check();
  await remove.click();
  await expect(alert).toHaveText("Delete outcome is unknown. Refresh details before retrying.");
  expect(interrupted, "only the selected binding's reviewed delete was interrupted").toBe(true);
  await page.unroute(serverFunctions, dropDelete);
  await expect(reviewed).toBeDisabled();
  await expect(remove).toBeDisabled();
  await expect(retry).toHaveCount(0);
  expect(await lifecycle(id)).toEqual(initial);

  const reference = await operator.execution.tasks.create(unique("delete-refresh-reference"), {
    workspaceId: id,
    argv: ["sandbox-reference"],
    schedule: { kind: "manual" },
  });
  const afterFailure = await holdDetailRead(page, id);
  try {
    await refresh.click();
    expect((await afterFailure.ready).ok(), "a distinct read started after the failed delete").toBe(
      true,
    );
    await expect(link(details, reference.id)).toHaveCount(0);
    await expect(reviewed).toBeDisabled();
    await expect(retry).toHaveCount(0);
  } finally {
    await afterFailure.finish();
  }
  await expect(link(details, reference.id)).toBeVisible();
  await expect(retry).toBeDisabled();
  await reviewed.check();
  await retry.click();
  await expect(text(details, "Deletion recorded")).toBeVisible();
  const deleted = { ...initial, deletes: initial.deletes + 1 };
  expect(await lifecycle(id)).toEqual(deleted);

  await page.reload();
  await expect(page).toHaveURL(url);
  await expect(text(details, "Deletion recorded")).toBeVisible();
  await expect(remove).toHaveCount(0);
  await expect(retry).toHaveCount(0);
  expect(await lifecycle(id), "reload did not repeat the delete or check the provider").toEqual(
    deleted,
  );
});
