import {
  button,
  consolePath,
  expect,
  foreignNamespace,
  heading,
  link,
  signIn,
  test,
  text,
} from "./console";

test("Console shell: navigate areas by keyboard at narrow width without losing scope", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const toggle = button(page, "Open console navigation");
  await toggle.focus();
  const firstDrawerFocus = await page.evaluateHandle(() => {
    const position = { inViewport: false };
    document.addEventListener(
      "focusin",
      ({ target }) => {
        if (!(target instanceof HTMLElement) || !target.closest("dialog")) return;
        const { left, right } = target.getBoundingClientRect();
        position.inViewport = left >= 0 && right <= window.innerWidth;
      },
      { once: true },
    );
    return position;
  });
  await page.keyboard.press("Enter");
  await expect(page.getByRole("dialog", { name: "Agent Board" })).toBeVisible();
  expect(await firstDrawerFocus.jsonValue()).toEqual({ inViewport: true });
  await firstDrawerFocus.dispose();
  await expect(link(page, "Execution")).toHaveAttribute("aria-current", "page");
  await page.keyboard.press("Escape");
  await expect(toggle).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(page.getByRole("combobox", { name: "Namespace", exact: true })).toBeFocused();
  for (const [title, path] of [
    ["Gateway", "/gateway"],
    ["Inbox", "/inbox"],
    ["Sandbox", "/sandbox"],
  ] as const) {
    await toggle.press("Enter");
    const destination = link(page, title);
    await destination.press("Enter");
    await expect(heading(page, title)).toBeVisible();
    await expect(page).toHaveURL(consolePath(consoleURL, path));
    await expect(page.getByRole("main")).toBeFocused();
    await expect(destination).toBeHidden();
    await expect(toggle).toBeVisible();
    await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
  }
  await page.goBack();
  await expect(page).toHaveURL(consolePath(consoleURL, "/inbox"));
  await page.reload();
  await expect(heading(page, "Inbox")).toBeVisible();
  await toggle.press("Enter");
  await expect(link(page, "Inbox")).toHaveAttribute("aria-current", "page");
});

test("Console shell: a late refresh cannot replace the next namespace's results", async ({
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
