import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "./e2e",
  // One invocation shares role stores and the loopback provider fixture.
  workers: 1,
  retries: 0,
  maxFailures: 0,
  timeout: 30_000,
  expect: { timeout: 8_000 },
  reporter: "list",
  use: {
    browserName: "chromium",
    actionTimeout: 8_000,
    navigationTimeout: 8_000,
    // Never record the credential entered into the sign-in form.
    trace: "off",
    screenshot: "off",
    video: "off",
  },
});
