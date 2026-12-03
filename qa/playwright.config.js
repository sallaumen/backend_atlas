import { defineConfig } from "playwright/test";

export default defineConfig({
  testDir: ".",
  testMatch: "*.spec.js",
  workers: 1,
  retries: 0,
  timeout: 90_000,
  expect: { timeout: 6_000 },
  reporter: "list",
  use: {
    baseURL: process.env.ATLAS_URL || "http://127.0.0.1:4127",
    actionTimeout: 8_000,
    viewport: { width: 1366, height: 768 },
    trace: "retain-on-failure",
  },
  projects: [
    { name: "Chromium", use: { browserName: "chromium" } },
    { name: "WebKit", use: { browserName: "webkit" } },
  ],
});
