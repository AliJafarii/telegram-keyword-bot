const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const ExcelJS = require('exceljs');
require('ts-node/register/transpile-only');
test('streaming ingestion retains all cells including hyperlink targets, rich text and cached formula values', async () => {
  const source = path.join(__dirname, '../src/imports/spreadsheet.ts');
  assert.ok(fs.existsSync(source), 'bounded spreadsheet ingester missing');
  const { ingestSpreadsheet } = require(source);
  const { ImportQueue } = require('../src/imports/import-queue');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'xlsx-test-'));
  try {
    const filename = path.join(dir, 'fixture.xlsx');
    const w = new ExcelJS.Workbook();
    const s = w.addWorksheet('فارسی');
    s.addRow(['keyword']);
    s.addRow([{ text: 'نمایش', hyperlink: 'https://t.me/target_bot' }]);
    s.addRow([{ richText: [{text:'دو'}, {text:' کلمه'}] }]);
    s.addRow([{ formula: '"cached"', result: 'cached' }]);
    await w.xlsx.writeFile(filename);
    const q = new ImportQueue(path.join(dir, 'queue.sqlite'));
    const keywords = q.createJob('keywords', 1, {});
    await ingestSpreadsheet(q, keywords, filename, 'keywords');
    const rows = q.db.prepare('SELECT payload FROM items WHERE job=? ORDER BY id').all(keywords).map(r=>JSON.parse(r.payload));
    assert.deepEqual(rows.map(r=>r.keyword), ['نمایش','دو کلمه','cached']);
    assert.ok(rows.every(r=>r.sheet==='فارسی'));
    const links = q.createJob('links', 1, {});
    await ingestSpreadsheet(q, links, filename, 'links');
    assert.equal(q.job(links).total, 1);
    assert.equal(JSON.parse(q.db.prepare('SELECT payload FROM items WHERE job=?').get(links).payload).link, 'https://t.me/target_bot');
    q.close();
  } finally { fs.rmSync(dir, {recursive:true,force:true}); }
});
