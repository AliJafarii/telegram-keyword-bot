/**
 * Live catalog smoke test for multiple queries in one process without sending bot messages.
 *
 * Operator runbook (uses the bot's Telegram session):
 *   1. npm run build
 *   2. systemctl stop telegram-keyword-bot.service
 *   3. timeout 1200s node scripts/live-smoke.js
 *   4. systemctl start telegram-keyword-bot.service
 *
 * Outer timeout note: each query caps crawl runtime with CRAWL_MAX_RUNTIME_MS
 * (E2E_RUNTIME_MS, default 240s), so the default four queries can take up to
 * about 16 minutes; keep an outer wall-clock timeout such as 1200s.
 * BotService lifecycle initialization (polling/import runner) is suppressed for
 * this script only, outgoing Telegram sends are mocked, and the GramJS client
 * is explicitly closed before the process exits.
 */
const path = require('path');
const root = path.resolve(__dirname, '..');
process.chdir(root);
require(path.join(root, 'node_modules/dotenv')).config({path: path.join(root, '.env.production')});
process.env.CRAWL_MAX_RUNTIME_MS = process.env.E2E_RUNTIME_MS || '240000';
// Smoke runs must never join channels/groups or send /start to bots.
process.env.CRAWL_AUTO_JOIN = 'false';
process.env.CRAWL_JOIN_PUBLIC = 'false';
process.env.CRAWL_START_BOTS = 'false';
process.env.CRAWL_LEAVE_JOINED_PRIVATE = 'false';

const {NestFactory} = require(path.join(root, 'node_modules/@nestjs/core'));
const {BotService} = require(path.join(root, 'dist/bot/bot.service'));
const {AppModule} = require(path.join(root, 'dist/app/app.module'));
const {SearchService} = require(path.join(root, 'dist/search/search.service'));

const DEFAULT_QUERIES = [
  'انیمیشن شاهزاده روم',
  'شاهزاده روم',
  'شاهزاده رومه',
  'shahzade rom'
];

function extractTitles(text) {
  const titles = [];
  const seen = new Set();
  const matches = text.matchAll(/^Title:\s*(.+)$/gm);
  for (const match of matches) {
    const title = String(match[1] || '').trim();
    if (!title || seen.has(title)) continue;
    seen.add(title);
    titles.push(title);
    if (titles.length >= 3) break;
  }
  return titles;
}

function findPromoLinks(text) {
  const links = text.match(/https?:\/\/t\.me\/[^\s]*[?&](?:start|startgroup|startapp)=[^\s]*/gi) || [];
  const botLinks = text.match(/https?:\/\/t\.me\/[A-Za-z0-9_]+bot(?:\/|\b)[^\s]*/gi) || [];
  return Array.from(new Set([...links, ...botLinks]));
}

(async () => {
  const queries = process.argv.slice(2).length ? process.argv.slice(2) : DEFAULT_QUERIES;
  const originalBotOnModuleInit = BotService.prototype.onModuleInit;
  BotService.prototype.onModuleInit = async () => {};
  let app;
  try {
    app = await NestFactory.createApplicationContext(AppModule, {logger: ['error', 'warn']});
  } finally {
    BotService.prototype.onModuleInit = originalBotOnModuleInit;
  }

  let failed = false;
  let searchService;
  try {
    const bot = app.get(BotService);
    searchService = app.get(SearchService);

    bot.bot.launch = async () => {};
    const sent = [];
    bot.bot.telegram.sendMessage = async (chatId, text) => {
      sent.push(String(text));
      return {message_id: 1};
    };
    bot.bot.telegram.editMessageText = async (chatId, mid, inline, text) => {
      sent.push(String(text));
      return true;
    };
    bot.bot.telegram.sendDocument = async (chatId, doc, opts) => {
      sent.push('[doc] ' + (opts && opts.caption));
      return true;
    };

    const originalCrawl = searchService.crawlKeywordIterative.bind(searchService);
    let lastCrawl = null;
    searchService.crawlKeywordIterative = async (...args) => {
      lastCrawl = await originalCrawl(...args);
      return lastCrawl;
    };

    for (const keyword of queries) {
      sent.length = 0;
      lastCrawl = null;
      const startedAt = Date.now();
      try {
        await bot['executeCrawlJob']({
          chatId: 5148047965,
          userId: 1,
          keyword,
          maxIterations: 5
        });
        const crawl = lastCrawl || {};
        const work = crawl.resolvedWork || {};
        const outputText = sent.join('\n');
        const promoLinks = findPromoLinks(outputText);
        if (promoLinks.length) failed = true;

        const wikiFallback = crawl.wikiFallback || {attempted: false, disposition: 'unknown'};
        const poolDiagnostics = Array.isArray(crawl.poolDiagnostics) ? crawl.poolDiagnostics : [];
        console.log(JSON.stringify({
          query: keyword,
          status: crawl.resolutionStatus || 'unknown',
          resolutionCacheHit: crawl.resolutionCacheHit === true,
          resolutionSource: crawl.resolutionSource || (crawl.resolutionCacheHit ? 'resolution-cache' : 'resolver'),
          incrementalCacheUsed: crawl.incrementalCacheUsed === true,
          cachedMatches: crawl.cachedMatches ?? 0,
          refreshedMatches: crawl.refreshedMatches ?? 0,
          wikiAttempted: wikiFallback.attempted === true,
          wikiDisposition: wikiFallback.disposition || 'unknown',
          wikiFallback,
          workId: work.id ?? work.qid ?? null,
          titleFa: work.title_fa ?? null,
          titleEn: work.title_en ?? null,
          year: work.year ?? null,
          scannedChannels: crawl.poolChannelsScanned ?? 0,
          poolRequests: crawl.poolRequests ?? 0,
          poolTotalRequests: crawl.poolTotalRequests ?? 0,
          poolRawCandidates: crawl.poolRawCandidates ?? 0,
          poolDiagnostics,
          verifiedMatches: crawl.verifiedMatches ?? 0,
          poolChannelsScanned: crawl.poolChannelsScanned ?? 0,
          globalChatsProcessed: crawl.chatsProcessed ?? 0,
          messagesStored: crawl.messagesStored ?? 0,
          smokeSafety: {
            autoJoin: false,
            joinPublic: false,
            startBots: false
          },
          top3LinkTitles: extractTitles(outputText),
          promoLinks,
          elapsedMs: Date.now() - startedAt
        }, null, 2));

        if (crawl.resolutionStatus === 'ambiguous') {
          console.log('AMBIGUOUS OPTIONS:\n' + outputText);
        }
        if (!outputText.trim()) {
          console.log('WARNING: no bot output captured for this query');
        }
      } catch (error) {
        failed = true;
        const message = error && error.message ? String(error.message) : String(error);
        console.log(JSON.stringify({
          query: keyword,
          error: message,
          elapsedMs: Date.now() - startedAt,
          smokeSafety: { autoJoin: false, joinPublic: false, startBots: false }
        }, null, 2));
      }
    }
  } finally {
    const telegramClient = searchService && searchService.client;
    if (telegramClient) {
      try {
        if (typeof telegramClient.destroy === 'function') {
          await telegramClient.destroy();
        } else if (typeof telegramClient.disconnect === 'function') {
          await telegramClient.disconnect();
        }
      } catch (error) {
        console.error('WARNING: failed to close Telegram client:', error && error.message ? error.message : error);
      }
    }
    try {
      await app.close();
    } catch (error) {
      failed = true;
      console.error('WARNING: failed to close Nest application:', error && error.message ? error.message : error);
    }
  }
  if (failed) process.exitCode = 1;
})().catch((error) => {
  console.error('FATAL', error);
  process.exit(1);
});
