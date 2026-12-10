import type { Page } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  fixtureImage,
  fixtureValue,
  link,
  providerWitness,
  signIn,
  test,
  text,
  unique,
} from "./console";

const sandboxFixture = {
  type: "fixture limit",
  description:
    "The provider is a loopback OpenSandbox-compatible fixture; no real container is allocated or stopped.",
};

function sandboxDetails(page: Page) {
  return page.getByRole("region", { name: "Sandbox details", exact: true });
}

function reviewReferences(page: Page) {
  return page.getByRole("checkbox", { name: "I reviewed the Task references above." });
}

async function allocations(): Promise<string[]> {
  const response = await providerWitness("recovery-allocations");
  expect(response.ok, "fixture exposes allocations made through the create-then-502 path").toBe(
    true,
  );
  return response.json();
}

test(
  "Sandbox: recover an ambiguous create after reloading the same tab",
  { annotation: sandboxFixture },
  async ({ page, consoleURL, operator }) => {
    const lostImage = "sdk:lost-create-reply";
    const before = await allocations();
    await signIn(page, consoleURL);
    await link(page, "Sandbox").click();
    await link(page, "Create sandbox").click();
    const form = page.getByRole("form", { name: "Create sandbox" });
    const image = form.getByRole("textbox", { name: /^Image/ });
    const ttl = form.getByRole("textbox", { name: /^TTL/ });
    await image.fill(lostImage);
    await ttl.fill("120");
    await button(form, "Create sandbox").click();
    await expect(button(form, "Retry same create")).toBeEnabled();
    const created = await allocations();
    expect(created.filter((id) => !before.includes(id))).toHaveLength(1);

    await page.reload();
    await expect(image).toHaveValue(lostImage);
    await expect(ttl).toHaveValue("120");
    await button(form, "Retry same create").click();
    const detail = sandboxDetails(page);
    await expect(detail).toBeVisible();
    const workspace = new URL(page.url()).searchParams.get("workspace");
    if (!workspace) throw new Error("The retry did not select the recovered Workspace");
    await expect(text(detail, "Running")).toBeVisible();
    expect((await operator.workspaces.get(workspace)).image).toBe(lostImage);
    expect(await allocations(), "the retry reused the original provider allocation").toEqual(
      created,
    );
  },
);

test(
  "Sandbox: block stale deletion until changed Task references are reviewed",
  { annotation: sandboxFixture },
  async ({ page, consoleURL, operator }) => {
    const { id } = await operator.workspaces.create({
      operationId: unique("delete"),
      image: fixtureImage,
    });
    await signIn(page, consoleURL);
    await page.goto(consolePath(consoleURL, "/sandbox", { workspace: id }));
    await expect(text(page, "No configured Task references found for this sandbox.")).toBeVisible();
    const reviewed = reviewReferences(page);
    await reviewed.check();
    const reference = await operator.execution.tasks.create(unique("reference"), {
      workspaceId: id,
      argv: ["sandbox-reference"],
      schedule: { kind: "manual" },
    });

    await button(page, "Delete sandbox").click();
    await expect(
      page.getByRole("alert").filter({ hasText: /Task references changed/ }),
    ).toBeVisible();
    await expect(link(page, reference.id)).toBeVisible();
    await expect(reviewed).not.toBeChecked();
    expect((await operator.workspaces.get(id)).id).toBe(id);

    await reviewed.check();
    await button(page, "Delete sandbox").click();
    await expect(
      page.getByText(/Delete acknowledged.*does not confirm process exit/),
    ).toBeVisible();
    expect(
      (await operator.workspaces.list()).workspaces.map((workspace) => workspace.id),
    ).not.toContain(id);
    expect((await operator.execution.tasks.get(reference.id)).spec.workspaceId).toBe(id);
  },
);

test(
  "Sandbox: block deletion when the Execution reference scan is unavailable",
  {
    annotation: {
      type: "fixture limit",
      description:
        "Execution is unavailable when the page loads; Workspace remains reachable over TLS.",
    },
  },
  async ({ page, degradedURL }) => {
    const workspace = fixtureValue("AGENT_BOARD_SDK_WORKSPACE");
    await signIn(page, degradedURL);
    await page.goto(consolePath(degradedURL, "/sandbox", { workspace }));
    const detail = sandboxDetails(page);
    await expect(text(detail, workspace)).toBeVisible();
    await expect(text(detail, "Running")).toBeVisible();
    await expect(
      detail
        .getByRole("alert")
        .filter({ hasText: /Task reference scan incomplete\. Delete is blocked/ }),
    ).toBeVisible();
    await expect(reviewReferences(page)).toBeDisabled();
    await expect(button(page, "Delete sandbox")).toBeDisabled();
  },
);
