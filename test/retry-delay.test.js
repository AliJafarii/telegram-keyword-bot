const test=require('node:test');
const assert=require('node:assert/strict');
require('ts-node/register/transpile-only');
const {retryDelay}=require('../src/imports/import-queue.ts');
test('Telegram cooldown parser respects exact slowmode and wrapped auth flood seconds',()=>{
 assert.equal(retryDelay(new Error('SLOWMODE_WAIT_125')),126000);
 assert.equal(retryDelay(new Error('Telegram flood wait (125s) during auth.')),126000);
 assert.equal(retryDelay({response:{parameters:{retry_after:125}}}),126000);
});
