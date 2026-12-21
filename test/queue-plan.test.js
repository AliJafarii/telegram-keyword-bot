const test=require('node:test');const assert=require('node:assert/strict');const fs=require('node:fs');const os=require('node:os');const path=require('node:path');
require('ts-node/register/transpile-only');const {ImportQueue}=require('../src/imports/import-queue.ts');
test('worker selection uses the queue index without sorting all remaining 100k items',()=>{
 const dir=fs.mkdtempSync(path.join(os.tmpdir(),'plan-test-'));const q=new ImportQueue(path.join(dir,'q.sqlite'));
 try {
  const source=fs.readFileSync(path.join(__dirname,'../src/imports/import-queue.ts'),'utf8');
  const sql=source.match(/`(SELECT i\.\*,j\.kind[\s\S]*?LIMIT 1)`/)[1];
  const plan=q.db.prepare('EXPLAIN QUERY PLAN '+sql).all(Date.now());
  assert.ok(!plan.some(row=>/TEMP B-TREE/.test(row.detail)),JSON.stringify(plan));
 }finally{q.close();fs.rmSync(dir,{recursive:true,force:true});}
});
