import * as ExcelJS from 'exceljs';
import {createRequire} from 'module';
const requireNode = createRequire(__filename);
const {DatabaseSync} = requireNode('node:sqlite') as any;

type Row = {
  keyword: string; url: string; text: string; date: number; msg_id: number;
  title: string; username: string; kind: string; depth: number; joined: number;
};

const kindLabel = (r: Row): string => {
  const k = String(r.kind || '').toLowerCase();
  if (r.joined || k.includes('private') || k === 'chat') return 'خصوصی';
  if (k.includes('group') || k.includes('megagroup')) return 'گروه عمومی';
  return 'کانال عمومی';
};

const jalali = (ts: number): string => {
  if (!ts) return '';
  const d = new Date(Number(ts) * (Number(ts) < 1e12 ? 1000 : 1));
  try {
    return new Intl.DateTimeFormat('fa-IR-u-ca-persian', {dateStyle: 'short'}).format(d);
  } catch {
    return d.toISOString().slice(0, 10);
  }
};

export async function exportCrawlExcel(dbPath: string, outPath: string, keywords?: string[]): Promise<{rows: number; file: string}> {
  const db = new DatabaseSync(dbPath, {readOnly: true});
  let sql = `SELECT m.keyword, m.url, m.text, m.date, m.msg_id,
                    c.title, c.username, c.kind, c.depth, c.joined
             FROM messages m LEFT JOIN chats c ON c.chat_id = m.chat_id`;
  const params: string[] = [];
  if (keywords && keywords.length) {
    sql += ` WHERE m.keyword IN (${keywords.map(() => '?').join(',')})`;
    params.push(...keywords);
  }
  sql += ' ORDER BY m.keyword, c.title, m.date';
  const rows = db.prepare(sql).all(...params) as unknown as Row[];
  db.close();

  const wb = new ExcelJS.Workbook();
  wb.creator = 'searchkeyword crawler';

  const summary = wb.addWorksheet('خلاصه');
  summary.columns = [
    {header: 'کلیدواژه', key: 'kw', width: 26},
    {header: 'تعداد پیام', key: 'n', width: 12},
    {header: 'تعداد چت', key: 'c', width: 12},
    {header: 'لینک یکتا', key: 'u', width: 12}
  ];
  const byKw = new Map<string, {n: number; chats: Set<string>; urls: Set<string>}>();
  for (const r of rows) {
    const item = byKw.get(r.keyword || '') || {n: 0, chats: new Set<string>(), urls: new Set<string>()};
    item.n += 1;
    item.chats.add(r.title || '');
    item.urls.add(r.url);
    byKw.set(r.keyword || '', item);
  }
  for (const [kw, item] of [...byKw.entries()].sort((a, b) => a[0].localeCompare(b[0], 'fa'))) {
    summary.addRow({kw, n: item.n, c: item.chats.size, u: item.urls.size});
  }
  summary.getRow(1).font = {bold: true};
  summary.views = [{state: 'frozen', ySplit: 1}];

  const channels = wb.addWorksheet('بر اساس کانال');
  channels.columns = [
    {header: 'عنوان چت', key: 'title', width: 34},
    {header: 'دسته', key: 'kind', width: 14},
    {header: 'نام کاربری', key: 'username', width: 24},
    {header: 'لایه', key: 'depth', width: 8},
    {header: 'تعداد پیام', key: 'n', width: 12},
    {header: 'تعداد کلیدواژه', key: 'k', width: 16}
  ];
  const byChat = new Map<string, {title: string; kind: string; username: string; depth: number; n: number; kws: Set<string>}>();
  for (const r of rows) {
    const key = r.title || String(r.username || '');
    const item = byChat.get(key) || {title: r.title || '', kind: kindLabel(r), username: r.username ? '@' + String(r.username).replace(/^@/, '') : '', depth: r.depth ?? 0, n: 0, kws: new Set<string>()};
    item.n += 1;
    item.kws.add(r.keyword || '');
    byChat.set(key, item);
  }
  for (const item of [...byChat.values()].sort((a, b) => b.n - a.n)) {
    channels.addRow({title: item.title, kind: item.kind, username: item.username, depth: item.depth, n: item.n, k: item.kws.size});
  }
  channels.getRow(1).font = {bold: true};

  const sheet = wb.addWorksheet('لینک ها');
  sheet.columns = [
    {header: 'ردیف', key: 'i', width: 7},
    {header: 'کلیدواژه', key: 'kw', width: 22},
    {header: 'دسته', key: 'kind', width: 14},
    {header: 'عنوان چت', key: 'title', width: 32},
    {header: 'نام کاربری', key: 'username', width: 22},
    {header: 'لایه', key: 'depth', width: 8},
    {header: 'تاریخ', key: 'date', width: 14},
    {header: 'لینک پیام', key: 'url', width: 54},
    {header: 'متن', key: 'text', width: 70}
  ];
  const sorted = rows.slice().sort((a, b) =>
    String(a.keyword || '').localeCompare(String(b.keyword || ''), 'fa') ||
    kindLabel(a).localeCompare(kindLabel(b), 'fa') ||
    String(a.title || '').localeCompare(String(b.title || ''), 'fa')
  );
  let i = 0;
  for (const r of sorted) {
    i += 1;
    sheet.addRow({
      i,
      kw: r.keyword || '',
      kind: kindLabel(r),
      title: r.title || '',
      username: r.username ? '@' + String(r.username).replace(/^@/, '') : '',
      depth: r.depth ?? '',
      date: jalali(r.date),
      url: r.url || '',
      text: String(r.text || '').replace(/\s+/g, ' ').trim().slice(0, 500)
    });
  }
  sheet.getRow(1).font = {bold: true};
  sheet.views = [{state: 'frozen', ySplit: 1}];
  sheet.autoFilter = 'A1:I1';
  for (let n = 2; n <= sheet.rowCount; n += 1) {
    const cell = sheet.getCell(`H${n}`);
    if (cell.value) cell.value = {text: String(cell.value), hyperlink: String(cell.value)};
  }

  await wb.xlsx.writeFile(outPath);
  return {rows: i, file: outPath};
}
