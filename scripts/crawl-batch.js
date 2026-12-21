const path = require('path');
const fs = require('fs');
const root = '/root/telegram-keyword-bot';
process.chdir(root);
require('dotenv').config({path: path.join(root, '.env.production')});

const ExcelJS = require(path.join(root, 'node_modules/exceljs'));
const {KeywordCrawlerService} = require('../dist/crawl/keyword-crawler.service');
const {exportCrawlExcel} = require('../dist/crawl/crawl-export');

const logger = {log: (...a) => console.log('[log]', ...a), warn: (...a) => console.log('[warn]', ...a), error: (...a) => console.log('[error]', ...a), debug: () => undefined};
const crawler = new KeywordCrawlerService(logger, () => undefined);

(async () => {
  const wb = new ExcelJS.Workbook();
  await wb.xlsx.readFile('/root/trending-keywords.xlsx');
  const ws = wb.getWorksheet('کلیدواژه ها');
  const rows = [];
  ws.eachRow((row, i) => {
    if (i === 1) return;
    rows.push({title: String(row.getCell(2).text), keyword: String(row.getCell(5).text), lang: String(row.getCell(6).text), variant: String(row.getCell(7).text)});
  });
  const titles = [...new Set(rows.filter(r => r.lang === 'فارسی' && r.variant === 'اصلی' && r.keyword).map(r => r.keyword))];
  const skip = new Set(['بامداد خمار', 'یل', 'تاسیان']);
  const queue = titles.filter(t => !skip.has(t));
  console.log('QUEUE', queue.length, queue.join(' | '));

  for (let i = 0; i < queue.length; i += 1) {
    const kw = queue[i];
    try {
      const s = await crawler.crawl(kw, {depth: 2, maxChatsPerLevel: 5, maxRuntimeMs: 40000, maxJoins: 0});
      console.log(`DONE ${i + 1}/${queue.length} ${kw} msgs=${s.messagesFound} chats=${s.chatsVisited} invites=${s.invitesSeen}`);
    } catch (err) {
      console.log(`FAIL ${kw} ${err && err.message ? err.message : String(err)}`);
    }
  }
  const out = await exportCrawlExcel(crawler.getDbPath(), '/root/crawl-links.xlsx');
  console.log('EXPORT', out.rows, out.file);
  await crawler.close();
  process.exit(0);
})().catch(e => { console.error('FATAL', e); process.exit(1); });
