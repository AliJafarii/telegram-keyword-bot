const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs'); const os = require('node:os'); const path = require('node:path');
require('ts-node/register/transpile-only');
test('keyword document handler durably queues file identity and returns before crawling/downloading', async () => {
 const {BotService} = require('../src/bot/bot.service');
 const {ImportQueue} = require('../src/imports/import-queue');
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'bot-queue-test-'));
 const q=new ImportQueue(path.join(dir,'queue.sqlite'));
 try {
  const bot=Object.create(BotService.prototype);
  Object.assign(bot,{importQueue:q,importRoot:dir,bot:{telegram:{getFileLink:async()=>{throw new Error('must not download in handler');},sendMessage:async()=>{}}},searchService:{clearRuntimeCaches:()=>{}},runningChats:new Set(),pendingInputMode:new Map(),config:{get:()=>1}, userRepo:{findOne:async()=>({id:5})},mainMenuKeyboard:{}});
  let replied='';
  const ctx={chat:{id:9},from:{id:4},message:{document:{file_id:'fixture-file-id',file_name:'../unsafe.xlsx',file_size:100}},reply:async t=>{replied=t;}};
  await bot.handleKeywordFile(ctx);
  const jobs=q.db.prepare('SELECT * FROM jobs').all();
  assert.equal(jobs.length,1,'old synchronous Excel path does not enqueue');
  assert.equal(jobs[0].kind,'keywords');
  assert.equal(JSON.parse(jobs[0].options).fileId,'fixture-file-id');
  assert.match(replied,/صف/);
 } finally {q.close();fs.rmSync(dir,{recursive:true,force:true});}
});
