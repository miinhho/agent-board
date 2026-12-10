import { consolePath, expect, gatewayWorkspace, signIn, test } from "./console";

const appearanceCookie = "agent_board_appearance";

test.describe("Appearance before hydration", () => {
  test.use({ javaScriptEnabled: false });

  test("renders explicit preferences and private headers on sign-in and root 404", async ({
    page,
    consoleURL,
  }) => {
    await page.emulateMedia({ colorScheme: "light" });
    await page.context().addCookies([{ name: appearanceCookie, value: "dark", url: consoleURL }]);
    const signInResponse = await page.goto(consoleURL);
    expect(signInResponse?.status()).toBe(200);
    expect(signInResponse?.headers()["cache-control"]).toBe("private, no-store");
    await expect(page.getByRole("heading", { name: "Sign in to Agent Board" })).toBeVisible();
    await expect(page.locator("html")).toHaveAttribute("data-astryx-theme", "agent-board");
    await expect(page.locator("html")).toHaveAttribute("data-theme", "dark");
    await expect(page.locator("body")).toHaveCSS("background-color", "rgb(29, 38, 52)");

    await page.emulateMedia({ colorScheme: "dark" });
    await page.context().addCookies([{ name: appearanceCookie, value: "light", url: consoleURL }]);
    const notFoundResponse = await page.goto(consolePath(consoleURL, "/appearance-test-not-found"));
    expect(notFoundResponse?.status()).toBe(404);
    expect(notFoundResponse?.headers()["cache-control"]).toBe("private, no-store");
    await expect(page.getByRole("heading", { name: "Page not found" })).toBeVisible();
    await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
    await expect(page.locator("body")).toHaveCSS("background-color", "rgb(243, 245, 248)");
  });

  test("missing and invalid preferences follow live OS appearance without JavaScript", async ({
    page,
    consoleURL,
  }) => {
    const html = page.locator("html");
    const body = page.locator("body");
    await page.emulateMedia({ colorScheme: "light" });
    await page.goto(consoleURL);
    await expect(html).not.toHaveAttribute("data-theme", /./);
    await expect(body).toHaveCSS("background-color", "rgb(243, 245, 248)");

    await page.context().addCookies([{ name: appearanceCookie, value: "Dark", url: consoleURL }]);
    await page.reload();
    await expect(html).not.toHaveAttribute("data-theme", /./);
    await expect(body).toHaveCSS("background-color", "rgb(243, 245, 248)");
    await page.emulateMedia({ colorScheme: "dark" });
    await expect(body).toHaveCSS("background-color", "rgb(29, 38, 52)");
  });
});

test("Appearance menu changes and persists the preference independently of account", async ({
  page,
  consoleURL,
}) => {
  await page.emulateMedia({ colorScheme: "light", reducedMotion: "reduce" });
  await signIn(page, consoleURL);
  const trigger = page.getByRole("button", { name: "Appearance", exact: true });
  const group = page.getByRole("group", { name: "Appearance", exact: true });
  const option = (name: string) => group.getByRole("menuitemradio", { name, exact: true });
  const html = page.locator("html");

  await expect(trigger).toHaveAccessibleDescription("Appearance: System");
  await trigger.press("Enter");
  await expect(option("System")).toBeFocused();
  await expect(option("System")).toHaveAttribute("aria-checked", "true");
  await page.keyboard.press("ArrowDown");
  await expect(option("Light")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(group).toBeHidden();
  await expect(trigger).toBeFocused();
  await expect(trigger).toHaveAccessibleDescription("Appearance: System");

  await trigger.press("ArrowUp");
  await expect(option("Dark")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(group).toBeHidden();
  await expect(trigger).toBeFocused();
  await expect(html).toHaveAttribute("data-theme", "dark");
  await expect(trigger).toHaveAccessibleDescription("Appearance: Dark");

  await (await gatewayWorkspace(page, "Tool catalog")).click();
  await expect(page).toHaveURL(consolePath(consoleURL, "/gateway"));
  await expect(html).toHaveAttribute("data-theme", "dark");
  await page.reload();
  await expect(trigger).toHaveAccessibleDescription("Appearance: Dark");
  await trigger.click();
  await expect(page.locator(".astryx-popover").filter({ has: group })).toHaveCSS(
    "background-color",
    "rgb(38, 49, 67)",
  );
  await expect(group.getByRole("menuitemradio", { checked: true })).toHaveText("Dark");
  await option("System").click();
  await expect(group).toBeHidden();
  await expect(html).not.toHaveAttribute("data-theme", /./);
  await page.reload();
  await expect(trigger).toHaveAccessibleDescription("Appearance: System");
});

test("Run comparison keeps a visible keyboard outline in both themes", async ({
  page,
  consoleURL,
}) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ colorScheme: "light" });
  await signIn(page, consoleURL);
  await page.getByRole("link", { name: "View runs for sdk-finish", exact: true }).press("Enter");
  await expect(
    page.getByRole("heading", { name: "Runs for sdk-finish", exact: true }),
  ).toBeVisible();
  const run = page
    .getByRole("table", { name: "Run comparison", exact: true })
    .getByRole("link")
    .first();
  await run.press("Tab");
  await page.keyboard.press("Shift+Tab");
  await expect(run.and(page.locator(":focus-visible"))).toBeFocused();
  await expect(run).toBeInViewport({ ratio: 1 });
  await expect(run).toHaveCSS("outline-style", "solid");
  await expect(run).toHaveCSS("outline-width", "2px");
  await expect(run).toHaveCSS("outline-offset", "3px");
  await expect(run).toHaveCSS("outline-color", "rgb(63, 85, 168)");
  await page.emulateMedia({ colorScheme: "dark" });
  await expect(run).toBeFocused();
  await expect(run).toBeInViewport({ ratio: 1 });
  await expect(run).toHaveCSS("outline-color", "rgb(174, 188, 255)");
});
