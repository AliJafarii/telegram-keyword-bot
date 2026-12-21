import './excel-utf8';
import ExcelJS from 'exceljs';
import { createReadStream } from 'fs';
import { createInterface } from 'readline';
import { ImportQueue } from './import-queue';

const headers = new Set(['keyword', 'keywords', 'final keyword', 'final keywords', 'کلمه', 'کلمات', 'کلیدواژه', 'کلید واژه', 'عبارت', 'عبارات']);
export function telegramLinks(text: string): string[] {
  return (text.match(/(?:https?:\/\/)?(?:t|telegram)\.me\/[^\s<>)\]]+/gi) || []).map(link =>
    link.replace(/[)\],.;!?،؛]+$/g, '').replace(/^(?:https?:\/\/)?(?:t|telegram)\.me\//i, 'https://t.me/'));
}
function valueText(value: any): string {
  if (value == null) return '';
  if (value instanceof Date) return value.toISOString();
  if (typeof value !== 'object') return String(value).trim();
  if (Array.isArray(value.richText)) return value.richText.map((p: any) => p.text || '').join('').trim();
  if (value.result !== undefined) return valueText(value.result);
  if (value.text !== undefined) return valueText(value.text);
  return '';
}

export async function ingestSpreadsheet(queue: ImportQueue, job: string, filename: string, kind: string): Promise<void> {
  queue.db.exec('CREATE TABLE IF NOT EXISTS shared_strings(job TEXT,n INTEGER,value TEXT,PRIMARY KEY(job,n))');
  queue.db.prepare('DELETE FROM shared_strings WHERE job=?').run(job);
  const put = queue.db.prepare('INSERT OR REPLACE INTO shared_strings VALUES(?,?,?)');
  const get = queue.db.prepare('SELECT value FROM shared_strings WHERE job=? AND n=?');
  let strings: any[] = [];
  let items: Array<{key: string; payload: any}> = [];
  const flush = () => {
    queue.transaction(() => {
      for (const s of strings) put.run(job, s.index, JSON.stringify(s.text));
      for (const item of items) queue.addItem(job, item.key, item.payload);
    });
    strings = []; items = [];
  };
  const addText = (text: string, sheet: string) => {
    if (kind === 'links') {
      for (const link of telegramLinks(text)) items.push({key: link, payload: {link, sheet, depth: 0}});
    } else if (text && !headers.has(text.replace(/\s+/g, ' ').toLowerCase())) {
      items.push({key: JSON.stringify([sheet, text]), payload: {keyword: text, sheet}});
    }
    if (items.length >= 500) flush();
  };
  const reader: any = new ExcelJS.stream.xlsx.WorkbookReader(filename, {
    sharedStrings: 'emit', worksheets: 'emit', hyperlinks: 'emit', styles: 'ignore'
  });
  try {
    // ExcelJS 4.4 emits shared string entries as {index,text}, not eventType/value.
    for await (const event of reader.parse()) {
      if (event.index !== undefined) {
        strings.push(event);
        if (strings.length >= 500) flush();
      } else if (event.eventType === 'hyperlinks') {
        const hyperlinks = event.value;
        hyperlinks.on('hyperlink', (rel: any) => { if (kind === 'links') addText(String(rel.target || ''), String(hyperlinks.id)); });
        let failure: Error | undefined;
        hyperlinks.on('error', (err: Error) => { failure = err; });
        await hyperlinks.read();
        if (failure) throw failure;
      } else if (event.eventType === 'worksheet') {
        flush();
        const sheet = event.value;
        for await (const row of sheet) {
          row.eachCell({includeEmpty: false}, (cell: ExcelJS.Cell) => {
            let value: any = cell.value;
            if (value?.sharedString !== undefined) {
              const stored = get.get(job, value.sharedString);
              if (!stored) throw new Error('Spreadsheet references a missing shared string');
              value = JSON.parse(stored.value);
            }
            addText(valueText(value), sheet.name || String(sheet.id));
          });
        }
      }
    }
    flush();
  } finally { queue.db.prepare('DELETE FROM shared_strings WHERE job=?').run(job); }
}

export async function ingestText(queue: ImportQueue, job: string, filename: string): Promise<void> {
  const lines = createInterface({input: createReadStream(filename), crlfDelay: Infinity});
  let batch: string[] = [];
  const flush = () => { queue.transaction(() => { for (const link of batch) queue.addItem(job, link, {link, depth: 0}); }); batch = []; };
  for await (const line of lines) {
    batch.push(...telegramLinks(line));
    if (batch.length >= 500) flush();
  }
  flush();
}
