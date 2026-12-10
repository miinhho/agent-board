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

test("Console shell: open another area at narrow width without losing scope", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const toggle = button(page, "Open console navigation");
  await toggle.press("Enter");
  await expect(link(page, "Execution")).toHaveAttribute("aria-current", "page");
  await page.keyboard.press("Escape");
  await expect(toggle).toBeFocused();
  await toggle.press("Enter");
  await link(page, "Gateway").press("Enter");
  await expect(heading(page, "Gateway")).toBeVisible();
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));
  await expect(page.getByRole("main")).toHaveCount(1);
  await expect(toggle).toBeVisible();
  await expect.poll(() => page.evaluate(() => document.documentElement.scrollWidth)).toBe(390);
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
