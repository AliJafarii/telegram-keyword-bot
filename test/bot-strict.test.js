const test=require('node:test');const assert=require('node:assert/strict');require('ts-node/register/transpile-only');
const {BotService}=require('../src/bot/bot.service.ts');
test('durable keyword failures do not become successful partial Redis results',async()=>{
 const s=Object.create(BotService.prototype);const error=new Error('network failure');
 s.config={get:()=>undefined};s.logger={log:()=>{},warn:()=>{},error:()=>{}};
 s.createSearchRowOrThrow=async()=>({id:1});s.withTimeout=async p=>p;
 s.searchService={crawlKeywordIterative:async()=>{throw error;},persistMatchesToOracle:async()=>({})};
 s.redisStore={getClientLinks:async()=>['https://example.invalid/partial'],getAllMatches:async()=>[],completeSearchRun:async()=>{}};
 s.filterClientMessageLinks=x=>x;s.setInMemoryLinks=()=>{};s.toNumericSearchId=()=>null;
 await assert.rejects(s.runCrawlAndPersist({chatId:1,userId:1,keyword:'test',maxIterations:1,durable:true}),e=>e===error);
});
