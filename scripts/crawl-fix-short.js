const path = require('path');
const root = '/root/telegram-keyword-bot';
process.chdir(root);
require('dotenv').config({path: path.join(root, '.env.production')});
const {KeywordCrawlerService} = require('../dist/crawl/keyword-crawler.service');
const {exportCrawlExcel} = require('../dist/crawl/crawl-export');
const DatabaseSync = require('node:sqlite').DatabaseSync;
const logger = {log(){},warn(){},error(){}};
const crawler = new KeywordCrawlerService(logger, () => undefined);

(async () => {
  const db = new DatabaseSync(path.join(root, 'data', 'crawl.db'));
  const del = db.prepare("DELETE FROM messages WHERE keyword IN ('بت','خواب','احمد','21','یل')").run();
  db.close();
  console.log('DELETED', del.changes);
  for (const kw of ['فیلم بت', 'سریال یل', 'فیلم خواب', 'فیلم احمد', 'سریال 21']) {
    try {
      const s = await crawler.crawl(kw, {depth: 2, maxChatsPerLevel: 5, maxRuntimeMs: 45000, maxJoins: 0});
      console.log('DONE', kw, s.messagesFound, s.chatsVisited);
    } catch (e) { console.log('FAIL', kw, e.message); }
  }
  const out = await exportCrawlExcel(crawler.getDbPath(), '/root/crawl-links.xlsx');
  console.log('EXPORT', out.rows, out.file);
  await crawler.close();
  process.exit(0);
})();
