import './excel-utf8';
import ExcelJS from 'exceljs';
import { mkdir, rename, stat } from 'fs/promises';
import { join } from 'path';
import { ImportQueue } from './import-queue';

export interface ExportPart { filename: string; part: number; rows: number; }
export async function* exportJob(queue: ImportQueue, job: string, directory: string, rowLimit = 10000): AsyncGenerator<ExportPart> {
  if (!/^[a-f0-9-]{36}$/.test(job)) throw new Error('Invalid job identifier');
  await mkdir(directory, {recursive: true, mode: 0o700});
  let part = 0, rows = 0, bytes = 0;
  let workbook: ExcelJS.stream.xlsx.WorkbookWriter | undefined;
  let sheet: ExcelJS.Worksheet;
  let filename = '';
  const open = () => {
    part++; rows = 0; bytes = 0;
    filename = join(directory, `${job}-part-${part}.xlsx`);
    workbook = new ExcelJS.stream.xlsx.WorkbookWriter({filename: filename + '.tmp', useSharedStrings: false, useStyles: false});
    sheet = workbook.addWorksheet('results');
    sheet.addRow(['input_id', 'sheet', 'keyword', 'input_link', 'status', 'type', 'channel', 'uid', 'result_link', 'error', 'continuation']).commit();
  };
  const finish = async (): Promise<ExportPart> => {
    await workbook!.commit();
    if ((await stat(filename + '.tmp')).size > 40 * 1024 * 1024) throw new Error('Export part exceeds safe Telegram upload size; files retained');
    await rename(filename + '.tmp', filename);
    workbook = undefined;
    return {filename, part, rows};
  };
  // Keyset batches avoid a long SQLite read transaction while writes/delivery occur.
  let cursor = 0;
  while (true) {
    const batch = queue.db.prepare("SELECT id,payload,result FROM items WHERE job=? AND state='done' AND id>? ORDER BY id LIMIT 100").all(job, cursor);
    if (!batch.length) break;
    for (const item of batch) {
      cursor = item.id;
      const input = JSON.parse(item.payload);
      const result = JSON.parse(item.result || '{}');
      const outputRows = result.rows?.length ? result.rows : [result];
      for (const row of outputRows) {
        const values = [item.id, input.sheet || '', input.keyword || '', input.link || '', result.status || '',
          row.type || result.type || '', row.channel || result.title || '', row.uid || result.chatKey || '',
          row.link || result.link || '', result.error || ''].map(String);
        // Excel cells have a 32767-character limit: continuation rows preserve all text.
        const count = Math.max(1, ...values.map(v => Math.ceil(v.length / 30000)));
        for (let c = 0; c < count; c++) {
          const cells = values.map(v => v.slice(c * 30000, (c + 1) * 30000));
          const size = Buffer.byteLength(JSON.stringify(cells));
          if (workbook && (rows >= rowLimit || bytes + size > 4 * 1024 * 1024)) yield await finish();
          if (!workbook) open();
          sheet!.addRow([...cells, c + 1]).commit(); rows++; bytes += size;
        }
      }
      for (const link of result.extractedLinks || []) {
        if (workbook && (rows >= rowLimit || bytes + Buffer.byteLength(link) > 4 * 1024 * 1024)) yield await finish();
        if (!workbook) open();
        sheet!.addRow([item.id, input.sheet || '', '', input.link || '', 'extracted', '', '', '', link, '', 1]).commit();
        rows++; bytes += Buffer.byteLength(link);
      }
    }
  }
  if (!workbook && part === 0) open();
  if (workbook) yield await finish();
}
