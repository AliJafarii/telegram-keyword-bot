const path = require('path');
const root = '/root/telegram-keyword-bot';
const ExcelJS = require(path.join(root, 'node_modules/exceljs'));
const {DatabaseSync} = require('node:sqlite');

const db = new DatabaseSync(path.join(root, 'data/crawl.db'), {readOnly: true});
const rows = db.prepare(`
  SELECT m.keyword, m.url, m.text, m.date, m.msg_id,
         c.title, c.username, c.kind, c.depth, c.joined
  FROM messages m LEFT JOIN chats c ON c.chat_id = m.chat_id
  ORDER BY m.keyword, c.title, m.date
`).all();

const kindLabel = (r) => {
  const k = String(r.kind || '').toLowerCase();
  if (r.joined || k.includes('private') || k === 'chat') return 'خصوصی';
  if (k.includes('group') || k.includes('megagroup')) return 'گروه عمومی';
  return 'کانال عمومی';
};
const jalali = (ts) => {
  if (!ts) return '';
  const d = new Date(Number(ts) * (Number(ts) < 1e12 ? 1000 : 1));
  try {
    return new Intl.DateTimeFormat('fa-IR-u-ca-persian', {dateStyle: 'short'}).format(d);
  } catch { return d.toISOString().slice(0, 10); }
};

(async () => {
  const wb = new ExcelJS.Workbook();
  wb.creator = 'searchkeyword crawler';
  wb.created = new Date();

  const summary = wb.addWorksheet('خلاصه');
  summary.columns = [
    {header: 'کلیدواژه', key: 'kw', width: 26},
    {header: 'تعداد پیام', key: 'n', width: 12},
    {header: 'تعداد چت', key: 'c', width: 12},
    {header: 'لینک های یکتا', key: 'u', width: 14}
  ];
  const byKw = new Map();
  for (const r of rows) {
    const k = r.keyword || '';
    const item = byKw.get(k) || {kw: k, n: 0, chats: new Set(), urls: new Set()};
    item.n += 1; item.chats.add(r.title || ''); item.urls.add(r.url);
    byKw.set(k, item);
  }
  for (const item of byKw.values()) {
    summary.addRow({kw: item.kw, n: item.n, c: item.chats.size, u: item.urls.size});
  }
  summary.getRow(1).font = {bold: true};
  summary.views = [{state: 'frozen', ySplit: 1}];

  const sheet = wb.addWorksheet('لینک ها');
  sheet.columns = [
    {header: 'ردیف', key: 'i', width: 7},
    {header: 'کلیدواژه', key: 'kw', width: 22},
    {header: 'دسته', key: 'kind', width: 14},
    {header: 'عنوان چت', key: 'title', width: 32},
    {header: 'نام کاربری', key: 'username', width: 22},
    {header: 'لایه', key: 'depth', width: 8},
    {header: 'تاریخ', key: 'date', width: 14},
    {header: 'لینک پیام', key: 'url', width: 52},
    {header: 'متن', key: 'text', width: 70}
  ];
  let i = 0;
  const sorted = rows.slice().sort((a, b) => kindLabel(a).localeCompare(kindLabel(b), 'fa') || String(a.title || '').localeCompare(String(b.title || ''), 'fa'));
  for (const r of sorted) {
    i += 1;
    const text = String(r.text || '').replace(/\s+/g, ' ').trim().slice(0, 500);
    sheet.addRow({
      i,
      kw: r.keyword || '',
      kind: kindLabel(r),
      title: r.title || '',
      username: r.username ? '@' + String(r.username).replace(/^@/, '') : '',
      depth: r.depth ?? '',
      date: jalali(r.date),
      url: r.url || '',
      text
    });
  }
  sheet.getRow(1).font = {bold: true};
  sheet.views = [{state: 'frozen', ySplit: 1}];
  sheet.autoFilter = 'A1:I1';
  for (let n = 2; n <= sheet.rowCount; n += 1) {
    const cell = sheet.getCell(`H${n}`);
    if (cell.value) cell.value = {text: String(cell.value), hyperlink: String(cell.value)};
  }

  const out = process.argv[2] || '/root/crawl-links.xlsx';
  await wb.xlsx.writeFile(out);
  console.log('ROWS', i, 'FILE', out);
})();
