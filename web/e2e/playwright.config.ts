// Playwright configuration for the UI end-to-end tests (Phase 2 part 2.0b1, ADR 0029).
// Runs inside mcr.microsoft.com/playwright (pinned in scripts/ui_test.sh) against the test stack; fictional data only.
import { defineConfig, devices } from "@playwright/test";

export default defineConfig({
  testDir: "tests",
  // Never re-run to get green (owner rule): a failure is a failure.
  retries: 0,
  forbidOnly: true,
  workers: 2,
  timeout: 60_000,
  reporter: [["list"], ["html", { open: "never", outputFolder: "playwright-report" }]],
  // One baseline per name: the tests always run in the same container image, locally and in CI.
  snapshotPathTemplate: "{testDir}/__screenshots__/{arg}{ext}",
  expect: { toHaveScreenshot: { maxDiffPixelRatio: 0.002, animations: "disabled", caret: "hide" } },
  use: {
    baseURL: process.env.UI_BASE_URL ?? "http://nginx:8080",
    // Traces and videos stay off: test output never leaves the machine unless reviewed (leak rule).
    trace: "off",
    video: "off",
    screenshot: "only-on-failure",
    locale: "en-GB",
    timezoneId: "UTC",
  },
  projects: [{ name: "chromium", use: { ...devices["Desktop Chrome"] } }],
});
