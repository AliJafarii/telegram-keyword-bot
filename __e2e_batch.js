const path = require('path');
const root = '/root/telegram-keyword-bot';
process.chdir(root);
require('dotenv').config({path: path.join(root, '.env.production')});
process.env.CRAWL_BATCH_RUNTIME_MS='45000';
process.env.CRAWL_BATCH_CHATS='4';
process.env.CRAWL_BATCH_JOINS='0';
const {NestFactory} = require('@nestjs/core');
const {AppModule} = require('./dist/app/app.module');
const {BotService} = require('./dist/bot/bot.service');

(async () => {
  const app = await NestFactory.createApplicationContext(AppModule, {logger: ['error', 'warn']});
  const bot = app.get(BotService);
  bot.bot.launch = async () => {};
  const replies = [];
  const ctx = {
    chat: {id: 5148047965},
    reply: async (t) => { replies.push(['text', String(t).slice(0, 200)]); },
    replyWithDocument: async (doc, opts) => { replies.push(['doc', doc.source, opts?.caption]); }
  };
  const t0 = Date.now();
  await bot.runKeywordBatch(ctx, ['بامداد خمار', 'یل']);
  console.log('ELAPSED', Date.now() - t0);
  console.log(JSON.stringify(replies, null, 1));
  await app.close();
})().catch(e => { console.error('FATAL', e); process.exit(1); });
