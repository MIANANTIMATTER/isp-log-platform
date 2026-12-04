// UI smoke tests (Phase 2 part 2.0b1). Until isp-api exists (2.4) they run against the static mockups served by
// nginx with the product's security headers. Each check here stays when the pages become real.
import { test, expect, type Page } from "@playwright/test";
import AxeBuilder from "@axe-core/playwright";

const PAGES = [
  { name: "search", path: "/mockups/search.html", heading: "CGNAT search" },
  { name: "devices", path: "/mockups/devices.html", heading: "Device status" },
  { name: "alerts", path: "/mockups/alerts.html", heading: "Alerts" },
  { name: "overview", path: "/mockups/overview.html", heading: "Overview" },
];
const SIZES = [
  { name: "1366x768", width: 1366, height: 768 },
  { name: "1920x1080", width: 1920, height: 1080 },
  { name: "820x1180", width: 820, height: 1180 },
];
// Page-weight budget (ADR 0029): script and style per page, and fonts in total.
const SCRIPT_STYLE_BUDGET = 150 * 1024;
const FONT_BUDGET = 250 * 1024;

// Over plain HTTP (the test stack until TLS arrives in part 2.10a) Chrome ignores Cross-Origin-Opener-Policy and logs
// it as an error. That one message is accepted only when the stack is HTTP; over HTTPS it fails the test.
const COOP_OVER_HTTP = "The Cross-Origin-Opener-Policy header has been ignored, because the URL's origin was untrustworthy.";

type Watch = { foreign: string[]; errors: string[]; scriptStyle: number; fonts: number; pending: Promise<void>[] };

function watch(page: Page, origin: string): Watch {
  const w: Watch = { foreign: [], errors: [], scriptStyle: 0, fonts: 0, pending: [] };
  page.on("request", (r) => {
    if (new URL(r.url()).origin !== origin) w.foreign.push(r.url());
  });
  page.on("console", (m) => {
    if (m.type() !== "error") return;
    if (origin.startsWith("http:") && m.text().startsWith(COOP_OVER_HTTP)) return;
    w.errors.push(m.text());
  });
  page.on("pageerror", (e) => w.errors.push(String(e)));
  page.on("response", (r) => {
    const kind = r.request().resourceType();
    if (kind === "script" || kind === "stylesheet" || kind === "font") {
      w.pending.push(
        r.body().then((b) => {
          if (kind === "font") w.fonts += b.length;
          else w.scriptStyle += b.length;
        }),
      );
    }
  });
  return w;
}

async function settle(page: Page) {
  await page.waitForLoadState("networkidle");
  await page.evaluate(() => document.fonts.ready.then(() => undefined));
  // app.js marks the page ready once the charts are drawn with the bundled fonts.
  await page.locator("html[data-ready='1']").waitFor({ state: "attached" });
}

for (const p of PAGES) {
  test.describe(p.name, () => {
    test("loads with the security headers, no other origin, no CSP violation and no script error", async ({ page, baseURL }) => {
      const w = watch(page, new URL(baseURL!).origin);
      const response = await page.goto(p.path);
      await settle(page);
      expect(response?.status()).toBe(200);
      const headers = response!.headers();
      expect(headers["content-security-policy"]).toContain("default-src 'none'");
      expect(headers["content-security-policy"]).toContain("frame-ancestors 'none'");
      expect(headers["content-security-policy"]).not.toContain("unsafe-inline");
      expect(headers["x-content-type-options"]).toBe("nosniff");
      expect(headers["referrer-policy"]).toBe("no-referrer");
      expect(headers["cache-control"]).toBe("no-store");
      await expect(page.locator(".crumbs strong")).toHaveText(p.heading);
      await expect(page.locator("#csp-count")).toHaveText("0");
      expect(w.foreign, "requests to another origin").toEqual([]);
      expect(w.errors, "console or page errors").toEqual([]);
    });

    test("stays within the page-weight budget", async ({ page, baseURL }) => {
      const w = watch(page, new URL(baseURL!).origin);
      await page.goto(p.path);
      await settle(page);
      await Promise.all(w.pending);
      expect(w.scriptStyle, "script and style bytes").toBeLessThanOrEqual(SCRIPT_STYLE_BUDGET);
      expect(w.fonts, "font bytes").toBeLessThanOrEqual(FONT_BUDGET);
    });

    for (const theme of ["dark", "light"]) {
      test(`has no WCAG 2.1 AA violation found by axe (${theme} theme)`, async ({ page }) => {
        await page.goto(theme === "light" ? `${p.path}?theme=light` : p.path);
        await settle(page);
        const result = await new AxeBuilder({ page }).withTags(["wcag2a", "wcag2aa", "wcag21a", "wcag21aa"]).analyze();
        const found = result.violations.map((v) => `${v.id} (${v.impact}): ${v.nodes.length} element(s): ${v.nodes[0]?.target.join(" ")}`);
        expect(found).toEqual([]);
      });
    }

    for (const size of SIZES) {
      test(`looks like its baseline at ${size.name}`, async ({ page }) => {
        await page.setViewportSize({ width: size.width, height: size.height });
        await page.goto(p.path);
        await settle(page);
        await expect(page).toHaveScreenshot(`${p.name}-${size.name}.png`);
      });
    }
  });
}

test("the server refuses paths outside the pages and assets", async ({ request }) => {
  for (const path of ["/mockups/generate.py", "/mockups/README.md", "/e2e/package.json", "/static/vendor/SOURCES.md", "/etc/passwd"]) {
    const r = await request.get(path);
    expect(r.status(), path).toBe(404);
  }
});
