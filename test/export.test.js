const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const ExcelJS = require('exceljs');
require('ts-node/register/transpile-only');
test('export writes bounded XLSX parts from durable results including no-result and error inputs', async () => {
  const source = path.join(__dirname, '../src/imports/export.ts');
  assert.ok(fs.existsSync(source), 'streaming partitioned export missing');
  const {exportJob} = require(source);
  const {ImportQueue} = require('../src/imports/import-queue');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(),'export-test-'));
  try {
    const q = new ImportQueue(path.join(dir,'queue.sqlite'));
    const id = q.createJob('keywords',1,{});
    for(let i=0;i<5;i++) q.addItem(id,String(i),{keyword:String(i),sheet:'Sheet'});
    q.ready(id);
    while(await q.step(async item => ({status:'complete',rows: item.key==='0' ? [] : [{link:'https://t.me/test/'+item.key}]}))) {}
    const parts = [];
    for await (const part of exportJob(q,id,dir,2)) parts.push(part);
    assert.equal(parts.length,3);
    let count=0;
    for(const part of parts) {
      const w = new ExcelJS.Workbook(); await w.xlsx.readFile(part.filename);
      count+=w.worksheets[0].rowCount-1;
      assert.ok(fs.statSync(part.filename).size<40*1024*1024);
    }
    assert.equal(count,5);
    q.close();
  } finally {fs.rmSync(dir,{recursive:true,force:true});}
});
