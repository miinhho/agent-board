import { EventEmitter, once } from "node:events";
import { button, consolePath, expect, signIn, test, text } from "./console";

test("Gateway: exact invocation waits for hydration before accepting arguments", async ({
  page,
  consoleURL,
}) => {
  await signIn(page, consoleURL);
  const scripts = new EventEmitter();
  const requested = once(scripts, "requested");
  const release = once(scripts, "release");
  await page.route("**/assets/*.js", async (route) => {
    scripts.emit("requested");
    await release;
    await route.continue();
  });
  let writes = 0;
  page.on("request", (request) => {
    if (request.method() === "POST" && request.url().includes("/_serverFn/")) writes++;
  });
  const args = page.getByRole("textbox", { name: "Arguments (JSON object)" });
  const invoke = button(page, "Invoke tool");
  try {
    await page.goto(consolePath(consoleURL, "/gateway", { capability: "echo", revision: "r1" }), {
      waitUntil: "commit",
    });
    await requested;
    await expect(args).toBeVisible();
    await expect(args).toHaveValue("{}");
    await expect(args).toBeDisabled();
    await expect(invoke).toBeVisible();
    await expect(invoke).toBeDisabled();
    expect(writes).toBe(0);
  } finally {
    scripts.emit("release");
  }

  await expect(args).toBeEditable();
  await expect(invoke).toBeEnabled();
  const input = '{"text":"first after hydration"}';
  await args.fill(input);
  await page.keyboard.press("Tab");
  await expect(invoke).toBeFocused();
  await page.keyboard.press("Enter");
  const result = page.getByRole("region", { name: "Invocation result" });
  await expect(text(result, "Tool completed")).toBeVisible();
  await text(result, "Raw result").press("Enter");
  await expect(result.locator('pre[aria-label="Raw result"]')).toHaveText(input);
  expect(writes).toBe(1);

  await args.fill("{");
  await invoke.press("Enter");
  await expect(page.getByRole("alert")).toContainText("Arguments must be a JSON object");
  await expect(text(result, "Tool completed")).toHaveCount(0);
  await expect(text(result, "Raw result")).toHaveCount(0);
  expect(writes).toBe(1);
});
