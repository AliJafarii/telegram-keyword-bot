const test = require('node:test');
const assert = require('node:assert/strict');
require('ts-node/register/transpile-only');
test('link worker exposes one-item processing without executing a CLI or consuming global runtime budget', () => {
  const fs = require('node:fs');
  const text = fs.readFileSync(require('node:path').join(__dirname, '../src/tools/import-telegram-links.ts'),'utf8');
  assert.match(text, /export async function processQueuedLink/, 'one-item resumable link seam is missing');
  assert.doesNotMatch(text, /maxRuntimeMs.*reached before input link/);
});
