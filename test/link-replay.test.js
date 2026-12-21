const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
require('ts-node/register/transpile-only');
const {processQueuedLink} = require('../src/tools/import-telegram-links');
const {AppDataSource} = require('../src/database/data-source');
const {ImportQueue} = require('../src/imports/import-queue');

test('accepted bot start replays against the durable original history boundary', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'link-replay-'));
  const q = new ImportQueue(path.join(dir, 'queue.sqlite'));
  const original = AppDataSource.getRepository;
  AppDataSource.getRepository = () => ({findOne: async () => null, create: x => x, save: async x => ({id: 1, ...x})});
  try {
    const job = q.createJob('links', 0, {startBots: true, botPollCount: 1, botPollIntervalMs: 500});
    q.addItem(job, 'bot', {link: 'https://t.me/examplebot?start=abc', depth: 0});
    q.ready(job);
    let accepted = false, preReads = 0;
    const randomIds = [];
    const client = {getInputEntity: async () => ({}), invoke: async req => {
      if (req.className === 'messages.SendMessage') {
        randomIds.push(String(req.randomId));
        if (!accepted) { accepted = true; throw new Error('ECONNRESET after acceptance'); }
        return {};
      }
      if (req.limit === 1) { preReads++; return {messages: [{id: accepted ? 12 : 10}]}; }
      return {messages: [{id: 12, message: 'https://t.me/new_channel'}, {id: 9, message: 'https://t.me/old_channel'}]};
    }};
    const run = item => processQueuedLink(client, item, payload => q.db.prepare('UPDATE items SET payload=? WHERE id=?').run(JSON.stringify(payload), item.id));
    await q.step(run, 1000);
    await q.step(run, 100000);
    assert.equal(preReads, 1, 'restart must not move the pre-start history boundary');
    assert.equal(randomIds.length, 2);
    assert.equal(randomIds[0], randomIds[1]);
    assert.deepEqual(q.db.prepare("SELECT key FROM items WHERE key!='bot'").all().map(x => x.key), ['https://t.me/new_channel']);
  } finally { AppDataSource.getRepository = original; q.close(); fs.rmSync(dir, {recursive: true, force: true}); }
});
