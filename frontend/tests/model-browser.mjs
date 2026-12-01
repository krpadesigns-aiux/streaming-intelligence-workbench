import assert from 'node:assert/strict';
import { mkdir, writeFile } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const base = process.env.WORKBENCH_URL || 'http://127.0.0.1:5173';
const evidence = fileURLToPath(new URL('../../evidence/ai/', import.meta.url));
const browser = await chromium.launch({ channel: process.env.CHROME_CHANNEL || 'chrome' });
try {
  const page = await browser.newPage({ viewport: { width: 1440, height: 1120 } });
  const result = await page.request.get(base + '/api/investigation/provider');
  const provider = await result.json();
  assert.equal(provider.mode, 'model');
  const snapshot = await (await page.request.get(base + '/api/snapshot')).json();
  const stale = await page.request.post(base + '/api/investigation', { data: {
    question: 'Inspect this capture.', run_id: snapshot.run_id, revision: snapshot.revision + 1,
    pipeline: 'faulty', section: 'evidence',
  } });
  assert.equal(stale.status(), 409);
  assert.equal((await stale.json()).error, 'stale_revision');
  await page.goto(base);
  await page.getByRole('button', { name: 'Local model · ' + provider.model, exact: true }).waitFor();
  const prompt = page.getByRole('textbox', { name: 'Write your prompt' });
  await prompt.fill('What caused the discrepancy? Identify the duplicate order and both Kafka offsets.');
  await page.getByRole('button', { name: 'Send message' }).click();
  await page.getByText('Selecting read-only evidence tools…').waitFor();
  await page.getByText('Reviewing retrieved evidence…').waitFor({ timeout: 100000 });
  const response = page.locator('.assistant-answer').last();
  await response.waitFor({ timeout: 120000 });
  const text = await response.innerText();
  assert.match(text, /ORD-101/);
  assert.match(text, /Model-assisted interpretation/);
  assert.match(text, /Supporting evidence/);
  await response.getByRole('button', { name: 'Kafka record at offset 3' }).click();
  await page.waitForFunction(() => document.activeElement?.id === 'record-inspector');
  await page.locator('.inspector').scrollIntoViewIfNeeded();
  await mkdir(evidence, { recursive: true });
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await page.screenshot({ path: evidence + 'model-investigation.png', animations: 'disabled' });

  await page.route('**/api/investigation', route => route.fulfill({ status: 503, json: { error: 'provider_unavailable' } }));
  await prompt.fill('What happened to the corrected SQL?');
  await page.getByRole('button', { name: 'Send message' }).click();
  await page.locator('.assistant-progress').filter({ hasText: 'The model could not return a validated answer' }).waitFor();
  await page.unroute('**/api/investigation');
  await page.getByLabel('Investigation mode').selectOption('deterministic');
  await page.getByRole('button', { name: 'Deterministic development mode', exact: true }).waitFor();
  await page.getByRole('button', { name: 'Compare the bounded replay' }).click();
  await page.locator('.assistant-answer').last().getByRole('button', { name: 'Open historical replay' }).waitFor();
  await page.screenshot({ path: evidence + 'deterministic-fallback.png', animations: 'disabled' });
  await writeFile(evidence + 'model-browser.json', JSON.stringify({
    model: provider.model, run_id: snapshot.run_id, revision: snapshot.revision, response: text,
    passed: ['HTTP stale revision rejected', 'real tool progress', 'local model response',
      'validated link and focus', 'simulated provider failure', 'explicit deterministic fallback'],
  }, null, 2) + '\n');
  console.log('Confirmed real local model response and evidence navigation in Carbon Chat. Simulated provider failure and explicit fallback passed.');
} finally {
  await browser.close();
}
