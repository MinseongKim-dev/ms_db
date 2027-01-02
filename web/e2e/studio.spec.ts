import { expect, test, type Page } from '@playwright/test'

// Studio v0 completion criterion, browser side: after running a workload,
// the frames, tree shape and events on screen match the engine's real state
// within one second, and the view recovers after the stream drops.

async function snapshot(page: Page) {
  const res = await page.request.get('/api/snapshot')
  return (await res.json()) as {
    pool: unknown[]
    tree: { height: number; nodes: unknown[]; truncated: boolean }
    stats: { keys: number }
  }
}

test.beforeEach(async ({ page }) => {
  await page.request.post('/api/workload', { data: { op: 'reset' } })
  await page.goto('/')
  await expect(page.getByTestId('conn')).toHaveAttribute('data-state', 'live')
})

test('screen matches engine state within a second of a workload', async ({ page }) => {
  await page.getByTestId('console-input').fill('insert 1..200')
  await page.getByTestId('console-run').click()

  await expect
    .poll(async () => (await snapshot(page)).stats.keys, { timeout: 5_000 })
    .toBe(200)
  const s = await snapshot(page)

  const within = { timeout: 1_000 }
  await expect(page.getByTestId('key-count')).toHaveText('200', within)
  await expect(page.getByTestId('tree-height')).toHaveText(String(s.tree.height), within)
  await expect(page.getByTestId('tree-node-count')).toHaveText(String(s.tree.nodes.length) + (s.tree.truncated ? '+' : ''), within)
  await expect(page.getByTestId('tree-node')).toHaveCount(s.tree.nodes.length, within)
  await expect(page.getByTestId('buffer-grid')).toHaveAttribute('data-frames', String(s.pool.length), within)
  await expect(page.getByTestId('event-log')).toContainText('split', within)

  // Let the view settle (fit animation, no pulses) before the screenshot.
  await page.waitForTimeout(1_500)
  await page.screenshot({ path: 'test-results/studio.png', fullPage: true })
})

test('view recovers after the event stream is interrupted', async ({ page, context }) => {
  await context.setOffline(true)
  await page.evaluate(() => window.dispatchEvent(new Event('offline')))
  await page.request.post('/api/workload', { data: { op: 'insert_range', from: 1, to: 50 } })
  await context.setOffline(false)

  await expect(page.getByTestId('conn')).toHaveAttribute('data-state', 'live', { timeout: 5_000 })
  await expect(page.getByTestId('key-count')).toHaveText('50', { timeout: 2_000 })
})

test('command palette runs a workload from the keyboard', async ({ page }) => {
  await page.keyboard.press('Control+k')
  await page.getByPlaceholder('Run a workload…').fill('insert random 100')
  await page.keyboard.press('Enter')
  await expect(page.getByTestId('key-count')).toHaveText('100', { timeout: 3_000 })
})

test('no uncaught page errors while the engine churns', async ({ page }) => {
  const errors: string[] = []
  page.on('pageerror', (e) => errors.push(e.message))
  await page.getByText('Random churn').click()
  await page.waitForTimeout(2_500)
  await page.getByText('Random churn').click()
  expect(errors).toEqual([])
  await expect(page.getByTestId('zone-error')).toHaveCount(0)
  // The stopped-engine banner appears only when the engine refuses work.
  await expect(page.getByTestId('engine-banner')).toHaveCount(0)
})

test('SQL console runs real SQL in a session and shows the access path', async ({ page }) => {
  await page.request.post('/api/workload', { data: { op: 'insert_range', from: 1, to: 100 } })
  const input = page.getByTestId('console-input')
  const run = async (sql: string) => {
    await input.fill(sql)
    await page.getByTestId('console-run').click()
  }

  await run('SELECT k, v FROM demo WHERE k = 42')
  await expect(page.getByTestId('sql-result')).toContainText('42')
  await expect(page.getByTestId('console-status')).toContainText('index demo_k [42, 42]')

  const committed = Number(await page.getByTestId('txn-committed').textContent())
  await run('BEGIN')
  await expect(page.getByTestId('in-txn')).toBeVisible()
  await expect(page.getByTestId('txn-active')).toHaveText('1', { timeout: 2_000 })
  await run('DELETE FROM demo WHERE k <= 10')
  await run('COMMIT')
  await expect(page.getByTestId('in-txn')).toHaveCount(0)
  await expect(page.getByTestId('console-status')).toContainText('committed as CSN')
  await expect(page.getByTestId('key-count')).toHaveText('90', { timeout: 2_000 })
  await expect(page.getByTestId('txn-committed')).not.toHaveText(String(committed), { timeout: 2_000 })
  // MVCC: the deleted rows' versions keep their index entries.
  await expect(page.getByTestId('index-entries')).toHaveText('100', { timeout: 2_000 })
  await expect(page.getByTestId('event-log')).toContainText('commit')
})

test('checkpoint empties the log and the time-travel tab reads the past', async ({ page }) => {
  await page.request.post('/api/workload', { data: { op: 'insert_range', from: 1, to: 60 } })
  await expect(page.getByTestId('wal-flushes')).not.toHaveText('0', { timeout: 2_000 })
  await page.getByTestId('checkpoint').click()
  await expect(page.getByTestId('wal-checkpoints')).toHaveText('1', { timeout: 2_000 })
  await expect(page.getByTestId('wal-bytes')).toHaveText('0 B', { timeout: 2_000 })

  await page.getByRole('tab', { name: 'Time travel' }).click()
  await expect(page.getByTestId('asof-result')).toContainText('60', { timeout: 2_000 })
  // At commit 1 only the first INSERT chunk (50 rows) existed, not all 60.
  const slider = page.getByTestId('asof-slider')
  await slider.focus()
  await page.keyboard.press('Home')
  await expect(page.getByTestId('asof-csn')).toContainText('AS OF 1 /')
  await expect(page.getByTestId('asof-result')).not.toContainText('60', { timeout: 2_000 })
})
