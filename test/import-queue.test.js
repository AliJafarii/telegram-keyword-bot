const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
require('ts-node/register/transpile-only');

test('cooldown begins when a slow RPC returns its flood error, not when it started', async () => {
  const { ImportQueue } = require('../src/imports/import-queue.ts');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'import-slow-test-'));
  let now = 1000;
  const q = new ImportQueue(path.join(dir, 'queue.sqlite'), () => now);
  try {
    const id = q.createJob('links', 0, {});
    q.addItem(id, 'slow', {}); q.ready(id);
    await q.step(async () => { now += 180000; return {status:'flood_wait', error:'FLOOD_WAIT_60'}; });
    const row = q.db.prepare('SELECT due FROM items WHERE job=?').get(id);
    assert.equal(row.due, 242000);
    let called = false;
    await q.step(async () => { called = true; });
    assert.equal(called, false);
  } finally { q.close(); fs.rmSync(dir, {recursive:true, force:true}); }
});

test('FLOOD_WAIT_125 keeps the current input pending across restart and retries only after its deadline', async () => {
  const source = path.join(__dirname, '../src/imports/import-queue.ts');
  assert.ok(fs.existsSync(source), 'durable import queue is missing; current loop discards flood waits');
  const { ImportQueue } = require(source);
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'import-test-'));
  try {
    let q = new ImportQueue(path.join(dir, 'queue.sqlite'), () => 0, 1);
    const id = q.createJob('links', 123, {});
    q.addItem(id, 'one', { link: 'one' });
    q.addItem(id, 'two', { link: 'two' });
    q.ready(id);
    let calls = 0;
    await q.step(async () => { calls++; return { status: 'flood_wait', error: 'FLOOD_WAIT_125' }; }, 1000);
    assert.equal(q.job(id).completed, 0);
    q.close();
    q = new ImportQueue(path.join(dir, 'queue.sqlite'), () => 0, 1);
    await q.step(async () => { calls++; }, 125999);
    assert.equal(calls, 1);
    await q.step(async item => { calls++; return { status: 'joined', link: item.payload.link }; }, 127001);
    assert.equal(q.job(id).completed, 1);
    await q.step(async () => ({ status: 'joined' }), 128001);
    assert.equal(q.job(id).state, 'done');
    assert.equal(q.job(id).completed, 2);
    q.close();
  } finally { fs.rmSync(dir, { recursive: true, force: true }); }
});
