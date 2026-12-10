import {
  button,
  consolePath,
  expect,
  fixtureValue,
  foreignNamespace,
  guest,
  heading,
  link,
  signIn,
  test,
  text,
} from "./console";

test("Access: deny a member of another namespace the same existing Sandbox deep link", async ({
  page,
  guestPage,
  consoleURL,
}) => {
  const workspace = fixtureValue("AGENT_BOARD_VERIFY_FOREIGN_WORKSPACE");
  const detail = consolePath(consoleURL, "/sandbox", { namespace: foreignNamespace, workspace });
  await signIn(page, consoleURL);
  await page.goto(detail);
  const allowed = page.getByRole("region", { name: "Sandbox details", exact: true });
  await expect(heading(allowed, workspace)).toBeVisible();
  await expect(text(allowed, "Not checked")).toBeVisible();
  await button(allowed, "Check provider").press("Enter");
  await expect(text(allowed, "Running")).toBeVisible();

  await signIn(guestPage, consoleURL, guest);
  await guestPage.goto(detail);
  await expect(
    guestPage.getByRole("alert").filter({ hasText: /do not have access to this namespace/i }),
  ).toBeVisible();
  await expect(guestPage.getByRole("region", { name: "Sandbox details" })).toHaveCount(0);
  await expect(text(guestPage, workspace)).toHaveCount(0);
});

test("Access: signing out removes access to a previously opened protected deep link", async ({
  page,
  consoleURL,
}) => {
  const workspace = fixtureValue("AGENT_BOARD_SDK_WORKSPACE");
  await signIn(page, consoleURL);
  const detail = consolePath(consoleURL, "/sandbox", { workspace });
  await page.goto(detail);
  await expect(text(page, workspace)).toBeVisible();
  await button(page, "Sign out").click();
  await expect(page.getByLabel("User token")).toBeVisible();

  await page.goto(detail);
  await expect(link(page, "Sign in to Agent Board")).toBeVisible();
  await expect(page.getByRole("region", { name: "Sandbox details" })).toHaveCount(0);
  await expect(text(page, workspace)).toHaveCount(0);
});
