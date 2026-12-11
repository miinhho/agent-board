import { once } from "node:events";
import {
  button,
  consolePath,
  expect,
  expectAccount,
  foreignNamespace,
  guest,
  heading,
  link,
  namespace,
  owner,
  signIn,
  signOut,
  test,
  text,
} from "./console";

test("Shell: keyboard drawer navigation preserves scope and focuses each destination", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const toggle = button(page, "Open navigation");
  const drawer = page.getByRole("dialog", { name: "Agent Board", exact: true });
  const scope = page.getByRole("combobox", { name: "Namespace", exact: true });
  await expect
    .poll(() =>
      page
        .getByText("Namespace", { exact: true })
        .evaluateAll((elements) =>
          elements.some((element) => element.getBoundingClientRect().width > 1),
        ),
    )
    .toBe(false);
  await toggle.press("Enter");
  await expect(drawer).toBeVisible();
  await expect(drawer.locator(":focus")).toBeInViewport();
  await expect(link(drawer, "Execution")).toHaveAttribute("aria-current", "page");
  await page.keyboard.press("Escape");
  await expect(toggle).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(scope).toBeFocused();

  await toggle.press("Enter");
  await link(drawer, "Execution").press("Enter");
  await expect(drawer).toBeHidden();
  await expect(heading(page, "Execution")).toBeFocused();
  await expect(page).toHaveURL(consolePath(consoleURL, "/"));

  await toggle.press("Enter");
  await button(drawer, "Gateway").press("Space");
  await expect(button(drawer, "Gateway")).toHaveAttribute("aria-expanded", "true");
  await expect(button(drawer, "Gateway")).not.toHaveAttribute("aria-current", "page");
  await link(drawer, "Tool catalog").press("Enter");
  await expect(drawer).toBeHidden();
  await expect(heading(page, "Tool catalog")).toBeFocused();
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));

  await toggle.press("Enter");
  await expect(link(drawer, "Tool catalog")).toHaveAttribute("aria-current", "page");
  await link(drawer, "Live MCP").press("Enter");
  await expect(drawer).toBeHidden();
  await expect(heading(page, "Live MCP publications")).toBeFocused();
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway", { area: "mcp" }));

  for (const [title, path] of [
    ["Inbox", "/inbox"],
    ["Sandbox", "/sandbox"],
  ] as const) {
    await toggle.press("Enter");
    await link(drawer, title).press("Enter");
    await expect(page).toHaveURL(consolePath(consoleURL, path));
    await expect(heading(page, title)).toBeFocused();
    await expect(drawer).toBeHidden();
    await expect(toggle).toBeVisible();
    await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
  }
  await page.goBack();
  await expect(page).toHaveURL(consolePath(consoleURL, "/inbox"));
  await page.reload();
  await toggle.press("Enter");
  await expect(link(drawer, "Inbox")).toHaveAttribute("aria-current", "page");
});

test("Shell: desktop collapse reclaims results width and stays independent of drawer resize", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 1920, height: 1000 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const records = page.getByRole("region", { name: "Execution records", exact: true });
  const collapse = button(page, "Collapse navigation");
  const expand = button(page, "Expand navigation");
  const drawerToggle = button(page, "Open navigation");
  const drawer = page.getByRole("dialog", { name: "Agent Board", exact: true });
  const expandedWidth = (await records.boundingBox())!.width;
  await collapse.press("Enter");
  await expect(expand).toBeFocused();
  await expect
    .poll(async () => (await records.boundingBox())!.width)
    .toBeGreaterThan(expandedWidth + 100);
  await button(page, "Gateway").press("Space");
  await expect(link(page, "Tool catalog")).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(button(page, "Gateway")).toBeFocused();
  await page.reload();
  await expect(expand).toBeVisible();
  await expand.click();
  await expect.poll(async () => (await records.boundingBox())!.width).toBe(expandedWidth);

  await page.setViewportSize({ width: 767, height: 900 });
  await drawerToggle.press("Enter");
  await link(drawer, "Inbox").focus();
  await expect(link(drawer, "Inbox")).toBeFocused();
  await page.setViewportSize({ width: 768, height: 900 });
  await expect(drawer).toBeHidden();
  await expect(link(page, "Inbox")).toBeFocused();
  await expect(link(page, "Inbox")).toBeInViewport();
  await page.setViewportSize({ width: 767, height: 900 });
  await expect(drawerToggle).toBeFocused();
  await expect(drawer).toBeHidden();

  const refresh = button(page, "Refresh lists");
  await refresh.focus();
  await page.setViewportSize({ width: 769, height: 900 });
  await expect(collapse).toBeVisible();
  await expect(refresh).toBeFocused();
  await expect(page).toHaveURL(consolePath(consoleURL, "/"));
});

test("Shell: toolbar focus and open panels survive breakpoint resize", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 1024, height: 768 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const workspace = consolePath(consoleURL, "/gateway", { area: "mcp" });
  await page.goto(workspace);
  await expect(heading(page, "Live MCP publications")).toBeVisible();

  const context = page.getByRole("region", { name: "Work context", exact: true });
  const scope = context.getByRole("combobox", { name: "Namespace", exact: true });
  const account = button(page, "Account");
  const appearance = button(page, "Appearance");
  await page.keyboard.press("Tab");
  await expect(link(page, "Skip to content")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(scope).toBeFocused();
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(button(page, "Open navigation")).toBeVisible();
  await expect(scope).toBeFocused();
  await expect(scope).toBeInViewport();
  await expect(scope).toContainText(namespace);

  await appearance.press("Tab");
  await expect(account).toBeFocused();
  await page.setViewportSize({ width: 1024, height: 768 });
  await expect(button(page, "Collapse navigation")).toBeVisible();
  await expect(account).toBeFocused();
  await expect(account).toBeInViewport();

  await page.keyboard.press("Shift+Tab");
  await expect(appearance).toBeFocused();
  await page.setViewportSize({ width: 767, height: 844 });
  await expect(button(page, "Open navigation")).toBeVisible();
  await expect(appearance).toBeFocused();
  await page.keyboard.press("Enter");
  const appearanceOptions = page.getByRole("group", { name: "Appearance", exact: true });
  const themeOption = appearanceOptions.getByRole("menuitemradio", { name: "Light", exact: true });
  await expect(
    appearanceOptions.getByRole("menuitemradio", { name: "System", exact: true }),
  ).toBeFocused();
  await page.keyboard.press("ArrowDown");
  await expect(themeOption).toBeFocused();
  await page.setViewportSize({ width: 768, height: 844 });
  await expect(button(page, "Collapse navigation")).toBeVisible();
  await expect(themeOption).toBeFocused();
  await expect(themeOption).toBeInViewport();
  await page.keyboard.press("Escape");
  await expect(appearance).toBeFocused();
  await expect(themeOption).toBeHidden();

  await page.keyboard.press("Tab");
  await expect(account).toBeFocused();
  await page.keyboard.press("Enter");
  const accountPanel = page.getByRole("dialog", { name: "Account", exact: true });
  const signOutButton = button(accountPanel, "Sign out");
  await expect(signOutButton).toBeFocused();
  await page.setViewportSize({ width: 767, height: 844 });
  await expect(button(page, "Open navigation")).toBeVisible();
  await expect(signOutButton).toBeFocused();
  await expect(signOutButton).toBeInViewport();
  await page.keyboard.press("Escape");
  await expect(accountPanel).toBeHidden();
  await expect(account).toBeFocused();

  await scope.press("ArrowDown");
  const currentScope = page.getByRole("option", { name: namespace, exact: true, selected: true });
  await expect(currentScope).toBeVisible();
  await expect(scope).toBeFocused();
  await expect(scope).toHaveAttribute("aria-activedescendant", /.+/);
  const highlight = await scope.getAttribute("aria-activedescendant");
  await page.setViewportSize({ width: 768, height: 844 });
  await expect(button(page, "Collapse navigation")).toBeVisible();
  await expect(currentScope).toBeVisible();
  await expect(scope).toBeFocused();
  await expect(scope).toHaveAttribute("aria-activedescendant", highlight!);
  await page.keyboard.press("Escape");
  await expect(currentScope).toBeHidden();
  await expect(scope).toBeFocused();
  await expect(scope).toContainText(namespace);
  await expect(page).toHaveURL(workspace);
  await expect(heading(page, "Live MCP publications")).toBeVisible();
});

test("Shell: Gateway operator workspaces are scoped to fresh, authorized Gateway reads", async ({
  page,
  guestPage,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await button(page, "Gateway").click();
  await expect(link(page, "Tool catalog")).toBeVisible();
  await expect(link(page, "Managed MCP publications")).toHaveCount(0);

  const managed = consolePath(consoleURL, "/gateway", {
    area: "publications",
    publication: "console-mcp",
  });
  await page.goto(managed);
  const disclosures = button(page, "Gateway");
  await expect(disclosures).toHaveAttribute("aria-expanded", "true");
  await expect(link(page, "Managed MCP publications")).toHaveAttribute("aria-current", "page");
  await link(page, "Upstreams").click();
  const upstreams = consolePath(consoleURL, "/gateway", { area: "upstreams" });
  await expect(page).toHaveURL(upstreams);
  await expect(heading(page, "Upstreams")).toBeVisible();

  const hold = new AbortController();
  const request = page.waitForRequest(
    (next) => next.method() === "GET" && next.url().includes("/_serverFn/"),
  );
  await page.route(
    "**/_serverFn/**",
    async (route) => {
      if (!hold.signal.aborted) await once(hold.signal, "abort");
      await route.continue();
    },
    { times: 1 },
  );
  try {
    await link(page, "Upstreams").press("Enter");
    await request;
    await expect(link(page, "Managed MCP publications")).toHaveCount(0);
    await expect(disclosures).toBeFocused();
    await expect(page).toHaveURL(upstreams);
  } finally {
    hold.abort();
  }
  await expect(link(page, "Upstreams")).toHaveAttribute("aria-current", "page");
  await expect(disclosures).toBeFocused();
  await page.goBack();
  await expect(page).toHaveURL(managed);
  await expect(link(page, "Managed MCP publications")).toHaveAttribute("aria-current", "page");
  await link(page, "Inbox").click();
  await expect(page).toHaveURL(consolePath(consoleURL, "/inbox"));
  await expect(heading(page, "Inbox")).toBeVisible();
  await expect(page.getByRole("combobox", { name: "Namespace", exact: true })).toContainText(
    namespace,
  );
  await button(page, "Gateway").click();
  await expect(link(page, "Live MCP")).toBeVisible();
  await expect(link(page, "Upstreams")).toHaveCount(0);

  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(managed);
  await expect(guestPage.getByRole("alert")).toContainText("does not have permission");
  await expect(heading(guestPage, "Managed MCP publications")).toBeVisible();
  await expect(link(guestPage, "Managed MCP publications")).toHaveCount(0);
  await expect(link(guestPage, "Tool catalog")).toBeVisible();
  await expect(guestPage).toHaveURL(managed);
});

test("Shell: revalidation of the same URL removes a focused operator link after access is lost", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  const upstreams = consolePath(consoleURL, "/gateway", { area: "upstreams" });
  await page.goto(upstreams);
  await expect(link(page, "Upstreams")).toHaveAttribute("aria-current", "page");

  // Change the actual session from a second tab without navigating the original tab.
  const sessionPage = await page.context().newPage();
  try {
    await sessionPage.goto(upstreams);
    await signOut(sessionPage);
    await expect(heading(sessionPage, "Sign in to Agent Board")).toBeVisible();
    await signIn(sessionPage, consoleURL, guest);
  } finally {
    await sessionPage.close();
  }

  await link(page, "Upstreams").press("Enter");
  await expect(page.getByRole("alert")).toContainText("does not have permission");
  await expect(link(page, "Upstreams")).toHaveCount(0);
  await expect(button(page, "Gateway")).toBeFocused();
  await expect(link(page, "Tool catalog")).toBeVisible();
  await expect(page).toHaveURL(upstreams);
});

test("Shell: an unconfirmed sign-out locks work until an authoritative session check", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await signIn(page, consoleURL);
  const gatewayURL = consolePath(consoleURL, "/gateway");
  await page.goto(gatewayURL);
  await expect(heading(page, "Tool catalog")).toBeVisible();
  const hold = new AbortController();
  const revocation = page.waitForRequest(
    (request) => request.method() === "POST" && request.url().includes("/_serverFn/"),
  );
  let interrupted = 0;
  await page.route("**/_serverFn/**", async (route) => {
    interrupted++;
    if (interrupted === 1 && !hold.signal.aborted) await once(hold.signal, "abort");
    if (interrupted <= 2) await route.abort("failed");
    else await route.continue();
  });
  const account = page.getByRole("dialog", { name: "Account", exact: true });
  try {
    await signOut(page);
    await revocation;
    await expect(button(account, "Sign out")).toBeDisabled();
    await page.keyboard.press("Escape");
    await expect(account).toBeHidden();
    await expect(heading(page, "Tool catalog")).toBeVisible();
  } finally {
    hold.abort();
  }
  await expect(account.getByRole("alert")).toHaveText("Sign-out status is unconfirmed.");
  await expect(heading(page, "Tool catalog")).toBeHidden();
  await expect(button(page, "Open navigation")).toHaveCount(0);
  await expect(button(account, "Check session")).toBeFocused();
  await button(account, "Check session").press("Enter");
  await expect(account).toBeHidden();
  await expect(button(page, "Account")).toBeFocused();
  await expect(heading(page, "Tool catalog")).toBeVisible();
  await expect(page.getByRole("alert")).toHaveText("Sign-out failed. Try again from Account.");
  await expect(page).toHaveURL(gatewayURL);
  await signOut(page);
  await expect(heading(page, "Sign in to Agent Board")).toBeFocused();
  await page.goto(gatewayURL);
  await expect(link(page, "Sign in to Agent Board")).toBeVisible();
  await expect(heading(page, "Tool catalog")).toHaveCount(0);
});

test("Shell: a lost sign-out response after revocation still removes protected data", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  const gatewayURL = consolePath(consoleURL, "/gateway", { area: "upstreams" });
  await page.goto(gatewayURL);
  await expect(link(page, "Upstreams")).toHaveAttribute("aria-current", "page");
  let serverRevoked = false;
  await page.route(
    "**/_serverFn/**",
    async (route) => {
      if (route.request().method() !== "POST") return route.continue();
      serverRevoked = (await route.fetch()).ok();
      await route.abort("failed");
    },
    { times: 1 },
  );
  await signOut(page);
  await expect(heading(page, "Sign in to Agent Board")).toBeFocused();
  expect(serverRevoked).toBe(true);
  await page.goto(gatewayURL);
  await expect(link(page, "Sign in to Agent Board")).toBeVisible();
  await expect(link(page, "Upstreams")).toHaveCount(0);
});

test("Shell: a held sign-out cannot revoke a new session for the same account", async ({
  page,
  consoleURL,
  context,
}) => {
  await signIn(page, consoleURL);
  const gatewayURL = consolePath(consoleURL, "/gateway", { area: "upstreams" });
  const currentURL = consolePath(consoleURL, "/inbox");
  await page.goto(gatewayURL);
  const documentStart = await page.evaluate(() => performance.timeOrigin);
  const hold = new AbortController();
  const posted = page.waitForRequest(
    (request) => request.method() === "POST" && request.url().includes("/_serverFn/"),
  );
  await page.route("**/_serverFn/**", async (route) => {
    const request = route.request();
    if (request.method() !== "POST") return route.fallback();
    if (!hold.signal.aborted) await once(hold.signal, "abort");
    const headers = request.headers();
    delete headers.cookie;
    const response = await context.request.post(request.url(), {
      data: request.postData() ?? undefined,
      headers,
    });
    await route.fulfill({ response });
  });

  const replacement = await context.newPage();
  try {
    await signOut(page);
    const request = await posted;
    await button(page, "Close account").click();
    await link(page, "Inbox").click();
    await expect(page).toHaveURL(currentURL);
    await replacement.goto(currentURL);
    await signOut(replacement);
    await expect(heading(replacement, "Sign in to Agent Board")).toBeVisible();
    await signIn(replacement, consoleURL);

    const refreshed = page.waitForResponse(
      (response) => response.request().method() === "GET" && response.url().includes("/_serverFn/"),
    );
    const completed = request.response();
    hold.abort();
    expect((await completed)?.ok()).toBe(true);
    expect((await refreshed).ok()).toBe(true);
    await expect(page).toHaveURL(currentURL);
    await expect(heading(page, "Inbox")).toBeVisible();
    await expectAccount(page, owner);
    await replacement.goto(currentURL);
    await expect(heading(replacement, "Inbox")).toBeVisible();
  } finally {
    hold.abort();
    await replacement.close();
  }
  expect(await page.evaluate(() => performance.timeOrigin)).toBe(documentStart);
});

test("Shell: a late refresh cannot replace the next namespace's results", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  await expect(link(page, "View runs for sdk-finish")).toBeVisible();
  let release!: () => void;
  const gate = new Promise<void>((resolve) => {
    release = resolve;
  });
  let waiting!: () => void;
  const held = new Promise<void>((resolve) => {
    waiting = resolve;
  });
  let handled!: () => void;
  const finished = new Promise<void>((resolve) => {
    handled = resolve;
  });
  let first = true;
  await page.route("**/_serverFn/**", async (route) => {
    if (!first || route.request().method() !== "GET") return route.continue();
    first = false;
    const response = await route.fetch();
    waiting();
    await gate;
    try {
      await route.fulfill({ response });
    } finally {
      handled();
    }
  });
  try {
    await button(page, "Refresh lists").click();
    await held;
    await page.getByRole("combobox", { name: "Namespace", exact: true }).click();
    await page.getByRole("option", { name: foreignNamespace, exact: true }).click();
    await expect(page).toHaveURL(consolePath(consoleURL, "/", { namespace: foreignNamespace }));
    await expect(text(page, "No Tasks yet.")).toBeVisible();
  } finally {
    release();
  }
  await finished;
  await expect(text(page, "No Tasks yet.")).toBeVisible();
  await expect(link(page, "View runs for sdk-finish")).toHaveCount(0);
  await link(page, "Sandbox").click();
  await expect(page).toHaveURL(
    consolePath(consoleURL, "/sandbox", { namespace: foreignNamespace }),
  );
  await expect(heading(page, "Sandbox inventory")).toBeVisible();
});
