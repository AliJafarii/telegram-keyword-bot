const test=require('node:test');const assert=require('node:assert/strict');require('ts-node/register/transpile-only');
const {SearchService}=require('../src/search/search.service.ts');
test('durable bot-send identity is stable across retry and distinct across jobs',async()=>{
 const s=Object.create(SearchService.prototype);
 const one=await s.withDurableRetry(async()=>s.randomLong('bot:start'), 'job-one');
 const again=await s.withDurableRetry(async()=>s.randomLong('bot:start'), 'job-one');
 const other=await s.withDurableRetry(async()=>s.randomLong('bot:start'), 'job-two');
 assert.equal(one,again);assert.notEqual(one,other);
});

test('durable crawl unwinds immediately at swallowed bot-start flood instead of advancing to another phase',async()=>{
 const s=Object.create(SearchService.prototype);const error=Object.assign(new Error('FLOOD_WAIT_125'),{code:420,seconds:125});
 s.client={getInputEntity:()=>Promise.reject(error)};s.apiRateLimiter={wait:async()=>{}};s.logger={warn:()=>{}};s.logStep=async()=>{};
 let advanced=false;
 await assert.rejects(s.withDurableRetry(async()=>{await s.startBotIfNeeded('offline_test',undefined,0);advanced=true;}),e=>e===error);
 assert.equal(advanced,false);
});
