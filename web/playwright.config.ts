import { defineConfig } from '@playwright/test'
import { existsSync } from 'node:fs'

// Dashboard smoke tests only (CLAUDE.md: Playwright never verifies engine
// concurrency or recovery). The config starts the embedded-UI binary built
// by `make studio-bin` on a dedicated port.
const PORT = 7471
const chromium = '/opt/pw-browsers/chromium-1243/chrome-linux64/chrome'

export default defineConfig({
  testDir: './e2e',
  timeout: 30_000,
  use: {
    baseURL: `http://127.0.0.1:${PORT}`,
    viewport: { width: 1440, height: 900 },
    launchOptions: existsSync(chromium) ? { executablePath: chromium } : {},
  },
  webServer: {
    command: `../bin/msdb --studio --addr 127.0.0.1:${PORT}`,
    url: `http://127.0.0.1:${PORT}/api/snapshot`,
    reuseExistingServer: false,
  },
})
