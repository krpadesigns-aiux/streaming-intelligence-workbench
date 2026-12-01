import assert from 'node:assert/strict';
import { mkdir } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';
import AxeBuilder from '@axe-core/playwright';

const base = process.env.WORKBENCH_URL || 'http://127.0.0.1:5173';
const screenshotDir = process.env.WORKBENCH_SCREENSHOT_DIR || fileURLToPath(new URL('../../evidence/frontend/', import.meta.url));
const browser = await chromium.launch({ channel: process.env.CHROME_CHANNEL || 'chrome', args: ['--no-first-run'] });
const tests = [];
const pass = message => { tests.push(message); console.log('PASS', message); };
const check = async (locator, text) => {
  await locator.waitFor({ state: 'visible', timeout: 12000 });
  if (text) assert.match(await locator.innerText(), text);
};
async function focusIs(page, locator) {
  await page.waitForFunction(selector => document.activeElement?.id === selector, await locator.getAttribute('id'));
}
const errors = [];
const useDeterministic = context => context.route('**/api/investigation/provider',
  route => route.fulfill({ json: { mode: 'deterministic', model: null } }));
try {
  const context = await browser.newContext({ viewport: { width: 1440, height: 1120 } });
  await useDeterministic(context);
  const page = await context.newPage();
  page.on('pageerror', error => errors.push(error.message));
  page.on('console', message => { if (message.type() === 'error') errors.push(message.text()); });
  const raw = await context.request.get(base + '/api/snapshot');
  assert.equal(raw.status(), 200);
  const snapshot = await raw.json();
  await page.goto(base);
  await check(page.getByText('Feed connected', { exact: true }));
  await check(page.getByText('Captured run', { exact: true }));
  await check(page.locator('.metrics'), /65 units[\s\S]*95 units[\s\S]*−30 units/);
  await check(page.locator('.job-meta'), /CANCELED/);
  assert.equal(await page.getByRole('table', { name: 'Kafka event timeline' }).getByRole('row').count(), 6);
  assert.equal(await page.getByRole('button', { name: 'Inspect ORD-101, offset 3', exact: true }).getAttribute('aria-pressed'), 'true');
  pass('Actual Python API, archived job and continuous balance; five distinct records');

  const colors = await page.evaluate(() => [document.querySelector('.cds--g10'), document.querySelector('.cds--g100')]
    .map(element => getComputedStyle(element).getPropertyValue('--cds-background').trim()));
  assert.deepEqual(colors, ['#f4f4f4', '#161616']);
  const original = page.getByRole('button', { name: 'Inspect ORD-101, offset 1', exact: true });
  await original.focus();
  await page.keyboard.press('Enter');
  assert.equal(await original.getAttribute('aria-pressed'), 'true');
  await check(page.locator('.inspector'), /partition 0, offset 1/);
  await check(page.locator('.assistant-context'), /ORD-101 · offset 1/);
  await page.getByRole('button', { name: 'Captured JSON', exact: true }).click();
  await check(page.locator('.json-block'), /"fixture_sequence": 2/);
  await page.getByRole('button', { name: 'Hide captured JSON' }).click();
  await page.getByRole('button', { name: 'Inspect duplicate evidence' }).click();
  await focusIs(page, page.locator('#record-inspector'));
  await check(page.locator('.inspector'), /partition 0, offset 3/);
  pass('Keyboard activation, Carbon themes, record identity, synchronized selection and evidence focus');

  const assistant = page.getByRole('complementary', { name: 'Investigation assistant' });
  await assistant.getByRole('button', { name: 'Why did the balance diverge?' }).click();
  await check(assistant.locator('.assistant-answer').last(), /ORD-101 appears at offsets 1 and 3/);
  await check(assistant.getByRole('heading', { name: 'Why did the balance diverge?', exact: true }));
  await assistant.getByRole('button', { name: 'Inspect original event' }).click();
  await check(page.locator('.inspector'), /partition 0, offset 1/);
  const prompt = assistant.getByRole('textbox', { name: 'Write your prompt' });
  await prompt.fill('What about that?');
  await assistant.getByRole('button', { name: 'Send message' }).click();
  await assistant.locator('.assistant-answer').nth(1).waitFor();
  await check(assistant.getByRole('heading', { name: 'What about that?', exact: true }));
  await check(assistant.locator('.assistant-answer').last(), /appears at offsets 1 and 3/);
  await prompt.fill('Which production cluster was affected?');
  await assistant.getByRole('button', { name: 'Send message' }).click();
  await check(assistant.locator('.assistant-answer').last(), /selected capture does not support/);
  await page.getByRole('tab', { name: 'Resolution' }).click();
  await check(page.locator('.replay-values'), /60 units[\s\S]*90 units/);
  await page.getByRole('button', { name: 'Corrected', exact: true }).click();
  await prompt.fill('Explain the current SQL');
  await assistant.getByRole('button', { name: 'Send message' }).click();
  await check(assistant.locator('.assistant-answer').last(), /ranks rows per SKU and event ID/);
  await assistant.getByRole('button', { name: 'Open captured SQL comparison' }).click();
  await focusIs(page, page.locator('#sql-comparison'));
  await check(page.getByLabel('deduplicated SQL insert'), /ROW_NUMBER/);
  await check(page.getByText('Verified archive', { exact: true }));
  await page.getByRole('tab', { name: 'Impact' }).click();
  await check(page.getByText('Synthetic dependency', { exact: true }));
  pass('Official Carbon chat, evidence links, follow-up, unsupported prompt, selected SQL, historical replay and synthetic dependency');

  await assistant.getByRole('button', { name: 'Close assistant', exact: true }).click();
  await page.getByRole('button', { name: 'Open investigation assistant' }).waitFor();
  assert.equal(await page.getByRole('button', { name: 'Open investigation assistant' }).evaluate(element => element === document.activeElement), true);
  await page.keyboard.press('Enter');
  await focusIs(page, page.locator('#assistant-title'));
  await page.keyboard.press('Escape');
  await page.getByRole('button', { name: 'Open investigation assistant' }).waitFor();
  await page.getByRole('button', { name: 'Open investigation assistant' }).click();
  const sizing = page.getByRole('separator', { name: 'Resize assistant' });
  await sizing.focus();
  await page.keyboard.press('ArrowLeft');
  assert.equal(await sizing.getAttribute('aria-valuenow'), '376');
  await page.keyboard.press('Escape');
  pass('Assistant keyboard open, close, resize, Escape and trigger focus restoration');

  let reconnectGet = 0;
  page.on('request', request => { if (request.url().endsWith('/api/snapshot')) reconnectGet++; });
  await context.setOffline(true);
  await check(page.getByText('Disconnected', { exact: true }));
  await check(page.locator('.metrics'), /65 units/);
  await context.setOffline(false);
  await check(page.getByText('Feed connected', { exact: true }));
  await page.waitForFunction(() => performance.getEntriesByName(location.origin + '/api/snapshot').length >= 2);
  assert.ok(reconnectGet > 0);
  pass('Actual SSE offline/online reconnect, snapshot refetch and retained pinned data');

  const simulated = await browser.newPage({ viewport: { width: 1440, height: 1050 } });
  await useDeterministic(simulated.context());
  const live = { ...snapshot, status: 'running', revision: snapshot.revision + 1 };
  await simulated.route('**/api/snapshot', route => route.fulfill({ json: snapshot }));
  let releaseStream;
  const ready = new Promise(resolve => { releaseStream = resolve; });
  await simulated.route('**/api/events', async route => {
    await ready;
    await route.fulfill({
    status: 200, contentType: 'text/event-stream',
    body: `retry: 30000\nid: ${live.run_id}:${live.revision}\nevent: snapshot\ndata: ${JSON.stringify(live)}\n\n`,
    });
  });
  await simulated.goto(base);
  await check(simulated.getByText(new RegExp(`Revision ${snapshot.revision} pinned`)));
  await simulated.getByRole('button', { name: 'Inspect ORD-101, offset 1', exact: true }).click();
  await simulated.getByRole('button', { name: 'Why did the balance diverge?' }).click();
  await check(simulated.getByRole('button', { name: 'Inspect repeated event' }));
  releaseStream();
  await check(simulated.getByText(/This investigation remains pinned/));
  await check(simulated.getByText('Captured run', { exact: true }));
  await check(simulated.locator('.inspector'), /offset 1/);
  await simulated.getByRole('button', { name: 'Load newer capture' }).click();
  await check(simulated.getByText('Active capture as reported'));
  await check(simulated.getByText(new RegExp(`Revision ${live.revision} pinned`)));
  await check(simulated.getByText(/This answer belongs to an earlier capture/));
  assert.equal(await simulated.getByRole('button', { name: 'Inspect repeated event' }).count(), 0);
  await simulated.close();
  pass('Simulated newer SSE revision preserves selection until adoption and marks preceding assistant evidence stale');

  const missing = await browser.newPage();
  await missing.route('**/api/snapshot', route => route.fulfill({ status: 404, json: { error: 'no_streaming_capture' } }));
  await missing.route('**/api/events', route => route.fulfill({ contentType: 'text/event-stream', body: ': heartbeat\n\n' }));
  await missing.goto(base);
  await check(missing.getByText('No streaming evidence is available.', { exact: true }));
  assert.equal(await missing.locator('.metrics').count(), 0);
  await missing.close();
  pass('Simulated missing snapshot renders evidence-empty state without fabricated numbers');

  const narrow = await browser.newPage({ viewport: { width: 720, height: 560 }, deviceScaleFactor: 2 });
  await narrow.goto(base);
  await check(narrow.getByRole('heading', { name: 'Event timeline' }));
  assert.ok(await narrow.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await narrow.getByRole('button', { name: 'Toggle navigation' }).click();
  await narrow.getByRole('navigation').getByRole('link', { name: 'Investigations' }).click();
  await narrow.getByRole('tab', { name: 'Resolution' }).click();
  await check(narrow.locator('.replay-values'), /60 units[\s\S]*90 units/);
  assert.ok(await narrow.evaluate(() => document.documentElement.scrollWidth <= innerWidth));
  await narrow.close();
  pass('200% zoom-equivalent CSS viewport reflow, no page-level horizontal overflow');

  await page.reload();
  await check(page.getByRole('heading', { name: 'Event timeline' }));
  await check(page.getByRole('button', { name: 'Why did the balance diverge?' }));
  const contrast = await new AxeBuilder({ page }).withRules(['color-contrast']).analyze();
  assert.deepEqual(contrast.violations.map(rule => ({ id: rule.id, targets: rule.nodes.map(node => node.target) })), []);
  pass('Automated desktop color-contrast scan');

  await mkdir(screenshotDir, { recursive: true });
  const capture = async name => {
    await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
    await page.screenshot({ path: join(screenshotDir, name + '.png'), animations: 'disabled' });
  };
  const nav = page.getByRole('navigation', { name: 'Investigation navigation' });
  await nav.getByRole('link', { name: 'Overview' }).click();
  await check(page.getByRole('heading', { name: 'Processing overview' }));
  await check(page.locator('.metrics'), /65 units[\s\S]*95 units/);
  await check(page.getByRole('heading', { name: 'Capture provenance' }));
  assert.equal(await page.getByRole('tab', { name: 'Evidence' }).count(), 0);
  await capture('overview');
  await page.getByRole('button', { name: 'Open investigation' }).click();
  await check(page.getByRole('heading', { name: 'Inventory balance discrepancy' }));
  await nav.getByRole('link', { name: 'Pipelines' }).click();
  await check(page.getByRole('heading', { name: 'Pipeline explorer' }));
  const corrected = page.getByRole('button', { name: /Corrected Flink/ });
  await corrected.click();
  assert.equal(await corrected.getAttribute('aria-pressed'), 'true');
  await check(page.locator('.topology-details'), /Corrected Flink[\s\S]*CANCELED/);
  await check(page.locator('.assistant-context'), /Corrected Flink/);
  await page.getByRole('button', { name: 'Explain the selected resource' }).click();
  await check(page.locator('.assistant-answer').last(), /recorded state is CANCELED/);
  await capture('pipeline-explorer');
  await nav.getByRole('link', { name: 'Activity' }).click();
  await check(page.getByRole('heading', { name: 'Capture activity' }));
  await check(page.getByText('Historical bounded replay verified', { exact: true }));
  await nav.getByRole('link', { name: 'Investigations' }).click();
  await check(page.getByRole('heading', { name: 'Inventory by Kafka offset' }));
  const firstChart = page.getByRole('button', { name: 'Chart offset 1, ORD-101' });
  await firstChart.focus();
  await page.keyboard.press('Enter');
  await check(page.locator('.inspector'), /offset 1/);
  assert.equal(await page.getByRole('button', { name: 'Inspect ORD-101, offset 1' }).getAttribute('aria-pressed'), 'true');
  await check(page.locator('.assistant-context'), /offset 1/);
  await page.getByRole('button', { name: 'Chart offset 3, ORD-101' }).click();
  await check(page.locator('.chart-detail'), /carried forward/);
  await page.locator('#investigation-title').scrollIntoViewIfNeeded();
  await capture('investigation');
  await page.getByRole('button', { name: 'Why did the balance diverge?' }).click();
  await check(page.getByRole('button', { name: 'Inspect repeated event' }));
  const chatMessages = page.getByRole('region', { name: 'Chat messages' });
  assert.match(await chatMessages.ariaSnapshot(), /heading "Why did the balance diverge\?"/);
  await page.getByRole('button', { name: 'Inspect repeated event' }).click();
  await focusIs(page, page.locator('#record-inspector'));
  await page.locator('.inspector').scrollIntoViewIfNeeded();
  await capture('record-and-assistant');
  await page.getByRole('button', { name: 'Compare remediation' }).click();
  await check(page.getByLabel('Added and removed SQL lines'), /ROW_NUMBER/);
  await focusIs(page, page.locator('#sql-comparison'));
  await capture('sql-comparison');
  await page.getByText('Event-time or versioned deduplication', { exact: true }).click();
  assert.equal(await page.getByRole('radio', { name: 'Event-time or versioned deduplication' }).isChecked(), true);
  await check(page.getByText('Future option · unavailable', { exact: true }));
  await page.locator('#historical-replay').scrollIntoViewIfNeeded();
  await capture('historical-validation');
  assert.deepEqual(errors, []);
  pass('Four evidence-backed destinations, topology and resource context, chart keyboard selection, rendered user prompt, and SQL alternatives');
  pass('Six desktop screenshots captured; no browser page or console errors in actual journey');
  console.log(`${tests.length} browser checks passed.`);
} finally {
  await browser.close();
}
