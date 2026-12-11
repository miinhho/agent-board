import type { Page, Request } from "@playwright/test";
import {
  button,
  consolePath,
  expect,
  foreignNamespace,
  guest,
  heading,
  link,
  namespace,
  owner,
  signIn,
  signOut as revokeSession,
  signOutOriginNamespace,
  test,
  text,
  unique,
} from "./console";

async function openManaged(page: Page, base: string, publication: string) {
  await page.goto(consolePath(base, "/gateway", { area: "publications", publication }));
  await expect(heading(page, publication)).toBeVisible();
}

async function answerDiscard(
  page: Page,
  confirm: boolean,
  trigger: () => Promise<unknown>,
  message = "Discard unsaved changes to this publication?",
) {
  const waiting = page.waitForEvent("dialog");
  const action = trigger();
  const dialog = await waiting;
  try {
    expect(dialog.type()).toBe("confirm");
    expect(dialog.message()).toBe(message);
  } finally {
    if (confirm) await dialog.accept();
    else await dialog.dismiss();
  }
  await action;
}

async function holdRequest(
  page: Page,
  method: "GET" | "POST",
  outcome: "pass" | "fail" | "lost-reply" = "pass",
  matches?: (request: Request) => boolean,
) {
  let arrived!: () => void;
  const waiting = new Promise<void>((resolve) => {
    arrived = resolve;
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let started = false;
  await page.route("**/_serverFn/**", async (route) => {
    const request = route.request();
    if (started || request.method() !== method || (matches && !matches(request))) {
      return route.fallback();
    }
    started = true;
    arrived();
    await gate;
    if (outcome === "pass") return route.continue();
    if (outcome === "lost-reply") expect((await route.fetch()).ok()).toBe(true);
    await route.abort("failed");
  });
  return { waiting, release };
}

test("Gateway: quarantine the exact draft when cancelling Back triggers an unavailable read", async ({
  page,
  consoleURL,
}) => {
  const publication = "console-mcp-legacy";
  const list = consolePath(consoleURL, "/gateway", { area: "publications" });
  const detail = consolePath(consoleURL, "/gateway", { area: "publications", publication });
  await signIn(page, consoleURL);
  await page.goto(list);
  const detailRead = page.waitForRequest((request) => {
    const url = new URL(request.url());
    const payload = url.searchParams.get("payload");
    return (
      request.method() === "GET" &&
      url.pathname.startsWith("/_serverFn/") &&
      payload !== null &&
      payload.includes('"area"') &&
      payload.includes('"publications"') &&
      payload.includes(JSON.stringify(publication)) &&
      payload.includes(JSON.stringify(namespace))
    );
  });
  await link(page, publication).click();
  const detailReadURL = (await detailRead).url();
  await expect(heading(page, publication)).toBeVisible();
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await alias.fill("kept-through-unavailable");
  await button(page, "Remove hidden-probe").click();

  const check = await holdRequest(
    page,
    "GET",
    "fail",
    (request) => request.url() === detailReadURL,
  );
  try {
    await answerDiscard(page, false, () => page.evaluate(() => history.back()));
    await check.waiting;
  } finally {
    check.release();
  }
  await expect(page.getByRole("alert")).toHaveText("Gateway did not return a response.");
  await expect(page).toHaveURL(detail);
  await expect(alias).toHaveCount(0);
  await expect(page.getByRole("list", { name: "Publication bindings" })).toHaveCount(0);
  await button(page, "Try again").click();
  await expect(alias).toHaveValue("kept-through-unavailable");
  await expect(button(page, "Keep hidden-probe")).toBeVisible();
  await expect(alias).toBeEditable();
});

test("Gateway: disable the old editor while an accepted area navigation is loading", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, "console-mcp-legacy");
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await alias.fill("discard-on-area-change");
  const destination = await holdRequest(page, "GET");
  try {
    await answerDiscard(page, true, () => link(page, "Tool catalog").click());
    await destination.waiting;
    await expect(alias).toBeDisabled();
    await expect(button(page, "Replace publication")).toBeDisabled();
  } finally {
    destination.release();
  }
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));
  await expect(alias).toHaveCount(0);
});

test("Gateway: lock an editor opened from the list while sign-out is pending", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  const publication = "console-mcp-legacy";
  await page.goto(consolePath(consoleURL, "/gateway", { area: "publications" }));
  await expect(heading(page, "Managed publications")).toBeVisible();
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  const signOut = await holdRequest(page, "POST");
  const prompts: string[] = [];
  page.on("dialog", async (dialog) => {
    prompts.push(dialog.type());
    await dialog.dismiss();
  });
  try {
    await revokeSession(page);
    await signOut.waiting;
    await button(page, "Close account").click();
    await link(page, publication).click();
    await expect(heading(page, publication)).toBeVisible();
    await expect(alias).toBeDisabled();
    await expect(button(page, "Replace publication")).toBeDisabled();
    await expect(button(page, "Remove hidden-probe")).toBeDisabled();
  } finally {
    signOut.release();
  }
  await expect(page.getByLabel("User token")).toBeVisible();
  expect(prompts).toEqual([]);
});

for (const outcome of ["fail", "lost-reply"] as const) {
  test(`Gateway: keep a different publication locked through sign-out verification (${outcome})`, async ({
    page,
    consoleURL,
    operator,
  }) => {
    const destination = "console-mcp";
    const servers = operator.gateway.admin.virtualServers;
    const before = await servers.getManaged(destination);
    await signIn(page, consoleURL);
    await openManaged(page, consoleURL, "console-mcp-legacy");
    const alias = page.getByRole("textbox", { name: /^Alias\b/ });
    await alias.fill("draft-from-the-first-publication");

    const signOut = await holdRequest(page, "POST", outcome);
    try {
      await answerDiscard(page, true, () => revokeSession(page));
      await signOut.waiting;
      await button(page, "Close account").click();
      await answerDiscard(page, true, () => link(page, "All managed publications").click());
      await link(page, destination).click();
      await expect(heading(page, destination)).toBeVisible();
      await expect(alias).toHaveValue("");
      await expect(alias).toBeDisabled();
      await expect(button(page, "Replace publication")).toBeDisabled();

      const check = await holdRequest(page, "GET");
      try {
        signOut.release();
        await check.waiting;
        await expect(text(page, "Checking session…")).toBeVisible();
        await expect(alias).toHaveCount(0);
        await expect(button(page, "Replace publication")).toHaveCount(0);
      } finally {
        check.release();
      }

      if (outcome === "lost-reply") {
        await expect(page.getByLabel("User token")).toBeVisible();
        await expect(heading(page, destination)).toHaveCount(0);
      } else {
        await expect(page.getByRole("alert")).toHaveText(
          "Sign-out failed. Try again from Account.",
        );
        await expect(heading(page, destination)).toBeVisible();
        await expect(alias).toHaveValue("");
        await expect(alias).toBeEditable();
        await expect(button(page, "Replace publication")).toBeEnabled();
      }
      expect(await servers.getManaged(destination)).toEqual(before);
    } finally {
      signOut.release();
    }
  });
}

test("Gateway: verify the current namespace when the originating namespace loses admission", async ({
  page,
  changingAdmissionConsole,
  operator,
}) => {
  const { url, admittedCaller, removeOriginAdmission } = changingAdmissionConsole;
  const originPublication = unique("sign-out-origin");
  const destination = "console-mcp";
  const servers = operator.gateway.admin.virtualServers;
  const before = await servers.getManaged(destination);
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  const origin = { namespace: signOutOriginNamespace, area: "publications" };

  expect(await admittedCaller()).toMatchObject({
    subjectId: owner,
    namespaces: expect.arrayContaining([signOutOriginNamespace, namespace]),
  });
  await signIn(page, url);
  await page.goto(consolePath(url, "/gateway", origin));
  await link(page, "Create publication").click();
  await page.getByRole("textbox", { name: "Publication ID" }).fill(originPublication);
  await button(page, "Create publication").click();
  await expect(heading(page, originPublication)).toBeVisible();
  await alias.fill("discarded-origin-draft");

  const signOut = await holdRequest(page, "POST", "fail");
  try {
    await answerDiscard(page, true, () => revokeSession(page));
    await signOut.waiting;
    await button(page, "Close account").click();
    await page.getByRole("combobox", { name: "Namespace", exact: true }).click();
    await answerDiscard(page, true, () =>
      page.getByRole("option", { name: namespace, exact: true }).click(),
    );
    await link(page, destination).click();
    await expect(heading(page, destination)).toBeVisible();
    await expect(alias).toHaveValue("");
    await expect(alias).toBeDisabled();

    removeOriginAdmission();
    const verified = await admittedCaller();
    expect(verified.subjectId).toBe(owner);
    expect(verified.namespaces).toContain(namespace);
    expect(verified.namespaces).not.toContain(signOutOriginNamespace);
    const check = await holdRequest(page, "GET");
    try {
      signOut.release();
      await check.waiting;
      await expect(text(page, "Checking session…")).toBeVisible();
      await expect(alias).toHaveCount(0);
    } finally {
      check.release();
    }

    await expect(page.getByRole("alert")).toHaveText("Sign-out failed. Try again from Account.");
    await expect(alias).toHaveValue("");
    await expect(alias).toBeEditable();
    await button(page, "Remove published-echo").click();
    await button(page, "Replace publication").click();
    await expect(button(page, "Re-read configuration")).toBeVisible();
    const saved = await servers.getManaged(destination);
    expect(saved.virtualServer.tools).toEqual(
      before.virtualServer.tools.filter((binding) => binding.alias !== "published-echo"),
    );

    await page.goto(consolePath(url, "/gateway", { ...origin, publication: originPublication }));
    await expect(page.getByRole("alert")).toHaveText(
      "This account does not have permission for this request.",
    );
    await expect(heading(page, originPublication)).toHaveCount(0);
    await expect(alias).toHaveCount(0);
  } finally {
    signOut.release();
    const current = await servers.getManaged(destination);
    if (before.contentTag !== current.contentTag) {
      await servers.replace(before.virtualServer, current.contentTag);
    }
  }
});

test("Gateway: keep an exact publication draft when cancelling scope, Back, or reload", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp-legacy";
  const servers = operator.gateway.admin.virtualServers;
  const before = await servers.getManaged(publication);
  const list = consolePath(consoleURL, "/gateway", { area: "publications" });
  const detail = consolePath(consoleURL, "/gateway", { area: "publications", publication });
  await signIn(page, consoleURL);
  await page.goto(list);
  await link(page, publication).click();
  await expect(heading(page, publication)).toBeVisible();

  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await button(page, "Remove hidden-probe").click();
  await alias.fill("unstaged-alias");
  await answerDiscard(
    page,
    false,
    () => button(page, "Edit replaceable-echo").click(),
    "Discard unstaged changes to the binding fields?",
  );
  await expect(alias).toHaveValue("unstaged-alias");
  const selecting = page.getByRole("combobox", { name: "Namespace", exact: true });
  await selecting.click();
  await answerDiscard(page, false, () =>
    page.getByRole("option", { name: foreignNamespace, exact: true }).click(),
  );
  await expect(page).toHaveURL(detail);
  await expect(alias).toHaveValue("unstaged-alias");
  await expect(button(page, "Keep hidden-probe")).toBeVisible();

  await answerDiscard(page, false, () => link(page, "Tool catalog").click());
  await expect(page).toHaveURL(detail);
  await answerDiscard(page, false, () => page.evaluate(() => history.back()));
  await expect(page).toHaveURL(detail);
  await expect(alias).toHaveValue("unstaged-alias");

  const reloading = page.waitForEvent("dialog");
  await page.evaluate(() => setTimeout(() => location.reload(), 0));
  const dialog = await reloading;
  try {
    expect(dialog.type()).toBe("beforeunload");
  } finally {
    await dialog.dismiss();
  }
  await expect(alias).toHaveValue("unstaged-alias");
  await expect(button(page, "Keep hidden-probe")).toBeVisible();

  await answerDiscard(page, true, () => page.evaluate(() => history.back()));
  await expect(page).toHaveURL(list);
  await link(page, publication).click();
  await expect(alias).toHaveValue("");
  await expect(button(page, "Remove hidden-probe")).toBeVisible();
  expect(await servers.getManaged(publication)).toEqual(before);

  await button(page, "Remove hidden-probe").click();
  await button(page, "Keep hidden-probe").click();
  const prompts: string[] = [];
  page.on("dialog", async (unexpected) => {
    prompts.push(unexpected.type());
    await unexpected.dismiss();
  });
  await link(page, "All managed publications").click();
  await expect(page).toHaveURL(list);
  expect(prompts).toEqual([]);
});

test("Gateway: confirm sign-out before losing the session and its draft", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, "console-mcp-legacy");
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await alias.fill("unsaved-at-sign-out");
  await answerDiscard(page, false, () => revokeSession(page));
  await button(page, "Close account").click();
  await expect(alias).toHaveValue("unsaved-at-sign-out");
  await expect(link(page, "All managed publications")).toBeVisible();
  const sameSession = await page.context().newPage();
  try {
    await openManaged(sameSession, consoleURL, "console-mcp-legacy");
  } finally {
    await sameSession.close();
  }

  const signOut = await holdRequest(page, "POST", "fail");
  try {
    await answerDiscard(page, true, () => revokeSession(page));
    await signOut.waiting;
    await expect(alias).toBeDisabled();
    await expect(button(page, "Replace publication")).toBeDisabled();
  } finally {
    signOut.release();
  }
  await expect(page.getByRole("alert")).toHaveText("Sign-out failed. Try again from Account.");
  await expect(alias).toHaveValue("unsaved-at-sign-out");
  await expect(alias).toBeEditable();
  await answerDiscard(page, true, () => revokeSession(page));
  await expect(page.getByLabel("User token")).toBeVisible();
});

test("Gateway: verify admission before unlocking a failed sign-out after an outage", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp-legacy";
  const servers = operator.gateway.admin.virtualServers;
  const before = await servers.getManaged(publication);
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, publication);
  const alias = page.getByRole("textbox", { name: /^Alias\b/ });
  await alias.fill("unsaved-during-sign-out");
  await button(page, "Remove hidden-probe").click();

  const signOut = await holdRequest(page, "POST", "fail");
  const check = await holdRequest(page, "GET", "fail");
  try {
    await answerDiscard(page, true, () => revokeSession(page));
    await signOut.waiting;
    signOut.release();
    await check.waiting;
    await expect(alias).toHaveCount(0);
  } finally {
    signOut.release();
    check.release();
  }

  await expect(page.getByRole("alert")).toHaveText("Sign-out status is unconfirmed.");
  await expect(alias).toHaveCount(0);
  const recertification = await holdRequest(page, "GET");
  try {
    await button(page, "Check session").click();
    await recertification.waiting;
    await expect(alias).toHaveCount(0);
  } finally {
    recertification.release();
  }

  await expect(alias).toHaveValue("unsaved-during-sign-out");
  await expect(alias).toBeEditable();
  await expect(button(page, "Keep hidden-probe")).toBeVisible();
  expect(await servers.getManaged(publication)).toEqual(before);
  try {
    await alias.fill("");
    await button(page, "Remove replaceable-echo").click();
    await button(page, "Replace publication").click();
    await expect(button(page, "Re-read configuration")).toBeVisible();
    const saved = await servers.getManaged(publication);
    expect(saved.virtualServer.tools).toEqual(
      before.virtualServer.tools.filter(
        (binding) => binding.alias !== "hidden-probe" && binding.alias !== "replaceable-echo",
      ),
    );
    const sameSession = await page.context().newPage();
    try {
      await openManaged(sameSession, consoleURL, publication);
    } finally {
      await sameSession.close();
    }
  } finally {
    const current = await servers.getManaged(publication);
    if (current.contentTag !== before.contentTag) {
      await servers.replace(before.virtualServer, current.contentTag);
    }
  }
});

test("Gateway: an expired session drops the protected draft rather than offering to keep it", async ({
  page,
  consoleURL,
}) => {
  const publication = "console-mcp-legacy";
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, publication);
  await button(page, "Remove hidden-probe").click();
  await page.context().clearCookies();
  const prompts: string[] = [];
  page.on("dialog", async (dialog) => {
    prompts.push(dialog.type());
    await dialog.dismiss();
  });
  await button(page, "Replace publication").click();
  await expect(page.getByRole("alert")).toHaveText("Sign in to continue.");
  await expect(page.getByRole("list", { name: "Publication bindings" })).toHaveCount(0);
  await link(page, "All managed publications").click();
  await expect(link(page, "Sign in to Agent Board")).toBeVisible();
  expect(prompts).toEqual([]);
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, publication);
  await expect(button(page, "Remove hidden-probe")).toBeVisible();
});

test("Gateway: a late create reply cannot take over a different draft at the same URL", async ({
  page,
  consoleURL,
  operator,
}) => {
  await signIn(page, consoleURL);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "publications" }));
  await link(page, "Create publication").click();
  const id = page.getByRole("textbox", { name: "Publication ID" });
  const first = unique("draft-first");
  const second = unique("draft-second");
  await id.fill(first);

  let requestHeld!: () => void;
  const held = new Promise<void>((resolve) => {
    requestHeld = resolve;
  });
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  const reply = page.waitForResponse(
    (response) => response.url().includes("/_serverFn/") && response.request().method() === "POST",
  );
  let holding = false;
  await page.route("**/_serverFn/**", async (route) => {
    if (holding || route.request().method() !== "POST") return route.continue();
    holding = true;
    const response = await route.fetch();
    requestHeld();
    await gate;
    await route.fulfill({ response });
  });
  try {
    await button(page, "Create publication").click();
    await held;
    await answerDiscard(page, true, () => link(page, "All managed publications").click());
    await link(page, "Create publication").click();
    await id.fill(second);
  } finally {
    release();
  }
  await (await reply).finished();
  await answerDiscard(page, false, () => link(page, "All managed publications").click());
  await expect(id).toHaveValue(second);
  const created = await operator.gateway.admin.virtualServers.getManaged(first);
  expect(created.virtualServer.tools).toEqual([]);
});

test("Gateway: retain a conflicting draft until the operator confirms a re-read", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp-legacy";
  const servers = operator.gateway.admin.virtualServers;
  const before = await servers.getManaged(publication);
  const sibling = { alias: "concurrent-alias", capabilityId: "console-probe", revision: "r1" };
  await signIn(page, consoleURL);
  await openManaged(page, consoleURL, publication);
  await button(page, "Remove hidden-probe").click();
  await servers.replace(
    { ...before.virtualServer, tools: [...before.virtualServer.tools, sibling] },
    before.contentTag,
  );
  try {
    await button(page, "Replace publication").click();
    await expect(text(page, "The publication changed. This draft was not saved.")).toBeVisible();
    await answerDiscard(page, false, () => button(page, "Re-read configuration").click());
    await expect(button(page, "Keep hidden-probe")).toBeVisible();
    await expect(button(page, "Remove concurrent-alias")).toHaveCount(0);
    await answerDiscard(page, true, () => button(page, "Re-read configuration").click());
    await expect(button(page, "Remove concurrent-alias")).toBeVisible();
    await expect(button(page, "Remove hidden-probe")).toBeVisible();

    await button(page, "Remove concurrent-alias").click();
    await button(page, "Replace publication").click();
    await expect(
      text(page, "Publication replaced. Re-read its current configuration before editing again."),
    ).toBeVisible();
    await button(page, "Re-read configuration").click();
    await expect(text(page, "Current complete configuration loaded.")).toBeVisible();
    expect((await servers.getManaged(publication)).virtualServer).toEqual(before.virtualServer);
  } finally {
    const { contentTag } = await servers.getManaged(publication);
    await servers.replace(before.virtualServer, contentTag);
  }
});

async function invoke(page: Page, input: string, expected: string) {
  await page.getByRole("textbox", { name: /^Arguments/ }).fill(JSON.stringify({ text: input }));
  await button(page, "Invoke tool").click();
  const result = page.getByRole("region", { name: "Invocation result" });
  await expect(text(result, "Tool completed")).toBeVisible();
  await text(result, "Raw result").click();
  const raw = result.locator('pre[aria-label="Raw result"]');
  await expect(raw).toBeVisible();
  expect(JSON.parse(await raw.innerText())).toMatchObject({
    content: [{ type: "text", text: expected }],
  });
}

test("Gateway: replace one alias without losing an unversioned sibling", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp-legacy";
  const servers = operator.gateway.admin.virtualServers;
  const { virtualServer: before } = await servers.getManaged(publication);
  await signIn(page, consoleURL);
  try {
    const managedURL = consolePath(consoleURL, "/gateway", {
      area: "publications",
      publication,
      tool: "replaceable-echo",
    });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication }));
    await expect(link(page, "hidden-probe")).toHaveCount(0);
    await link(page, "replaceable-echo").click();
    await invoke(page, "before replacement", "before replacement");
    await link(page, "Open managed binding").click();
    await expect(page).toHaveURL(managedURL);
    const bindings = page.getByRole("list", { name: "Publication bindings" });
    const old = bindings.getByRole("listitem").filter({ hasText: "legacy-echo" });
    await expect(text(old, "Unversioned")).toBeVisible();
    const hidden = bindings.getByRole("listitem").filter({ hasText: "hidden-probe" });
    await expect(text(hidden, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    const current = bindings.getByRole("listitem").filter({ hasText: "replaceable-echo" });
    await expect(text(current, "MCP upstream sdk-upstream / echo")).toBeVisible();
    await expect(page.getByRole("textbox", { name: /^Alias\b/ })).toHaveValue("replaceable-echo");
    await page.getByRole("combobox", { name: "Binding target" }).click();
    await text(page, "console-probe / r2").click();
    await expect(
      text(
        page.getByRole("form", { name: "Set a binding" }),
        "Selected target: MCP upstream sdk-upstream / echo-v2",
      ),
    ).toBeVisible();
    await button(page, "Stage binding").click();
    await expect(text(current, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    await expect(link(current, "Check live alias")).toHaveCount(0);
    await button(page, "Replace publication").click();
    await button(page, "Re-read configuration").click();
    await expect(text(current, "MCP upstream sdk-upstream / echo-v2")).toBeVisible();
    const { virtualServer: saved } = await servers.getManaged(publication);
    expect(saved.tools).toContainEqual({
      alias: "legacy-echo",
      capabilityId: "console-legacy-echo",
      revision: "",
    });

    expect(saved.tools).toContainEqual({
      alias: "hidden-probe",
      capabilityId: "console-hidden-probe",
      revision: "r1",
    });
    await link(current, "Check live alias").click();
    await invoke(page, "after replacement", "revision two: after replacement");
    await link(page, `Back to tools in ${publication}`).click();
    await expect(link(page, "hidden-probe")).toHaveCount(0);
    await link(page, "legacy-echo").click();
    await invoke(page, "unversioned sibling", "unversioned sibling");
  } finally {
    const { contentTag } = await servers.getManaged(publication);
    await servers.replace(before, contentTag);
  }
});

test("Gateway: distinguish an empty live endpoint from an unmapped route", async ({
  page,
  consoleURL,
  operator,
}) => {
  const publication = "console-mcp";
  const alias = "published-echo";
  const servers = operator.gateway.admin.virtualServers;
  const { virtualServer: before } = await servers.getManaged(publication);
  const empty = "The live MCP endpoint returned no tools for this account.";
  await signIn(page, consoleURL, guest);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication }));
  await expect(text(page, empty)).toBeVisible();
  await expect(link(page, alias)).toHaveCount(0);
  await expect(link(page, "Managed MCP publications")).toHaveCount(0);
  await page.goto(consolePath(consoleURL, "/gateway", { area: "mcp", publication: "sdk-tools" }));
  await expect(page.getByRole("alert")).toContainText("no live MCP route configured");
  await revokeSession(page);
  await signIn(page, consoleURL);
  try {
    await openManaged(page, consoleURL, publication);
    await link(page, "Inspect live endpoint").click();
    await expect(link(page, alias)).toBeVisible();
    await openManaged(page, consoleURL, publication);
    await button(page, `Remove ${alias}`).click();
    await button(page, "Replace publication").click();
    await button(page, "Re-read configuration").click();
    await expect(text(page, "No bindings in this draft.")).toBeVisible();
    expect(await servers.list()).not.toContain(publication);
    await link(page, "Inspect live endpoint").click();
    await expect(text(page, empty)).toBeVisible();
  } finally {
    const { contentTag } = await servers.getManaged(publication);
    await servers.replace(before, contentTag);
  }
});
