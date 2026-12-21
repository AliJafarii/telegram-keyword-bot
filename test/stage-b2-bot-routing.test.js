const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { BotService } = require('../src/bot/bot.service');

function makeService({ plan, cachedRows = [] }) {
  const service = Object.create(BotService.prototype);
  service.config = { get: () => undefined };
  service.logger = { log() {}, warn() {}, error() {} };
  service.maxMessageLen = 4000;
  service.runningChats = new Set();
  service.mainMenuKeyboard = undefined;
  service.inMemoryResults = new Map();
  service.inMemoryTtlMs = 1000;
  service.userRepo = { findOne: async () => ({ id: 1 }) };
  service.redisStore = { getClientLinks: async () => [] };
  let resolveCalls = 0;
  service.searchService = {
    resolveCatalogPlanForKeyword: async () => {
      resolveCalls += 1;
      return plan;
    },
    getMessageGroupsBySearchId: async () => [{
      uid: 'ch',
      title: 'Channel',
      inviteLink: 'https://t.me/ch',
      messageLinks: ['https://t.me/ch/1']
    }],
    getSearchLinksBySearchId: async () => []
  };
  service.searchRepo = {
    createQueryBuilder: () => {
      const builder = {
        where: () => builder,
        andWhere: () => builder,
        orderBy: () => builder,
        limit: () => builder,
        getMany: async () => cachedRows
      };
      return builder;
    }
  };
  service.bot = {
    telegram: {
      sendMessage: async () => undefined,
      editMessageText: async () => undefined
    }
  };
  return { service, resolveCalls: () => resolveCalls };
}

function makeCtx() {
  const replies = [];
  return {
    replies,
    ctx: {
      chat: { id: 55 },
      from: { id: 77 },
      reply: async (text) => { replies.push(text); }
    }
  };
}

const cachedRow = {
  id: 9,
  keyword: 'شاهزاده روم',
  results_links: JSON.stringify(['https://t.me/old_loose/42'])
};

test('resolved catalog query skips legacy cache and reaches crawl path', async () => {
  const { service, resolveCalls } = makeService({
    plan: { status: 'resolved', resolvedWork: { id: 42 } },
    cachedRows: [cachedRow]
  });
  const calls = [];
  service.runCrawlAndPersist = async (params) => {
    calls.push(params);
    return {
      searchRef: '10',
      crawl: {
        seedPublics: [],
        links: [],
        clientLinks: [],
        invites: [],
        chatsProcessed: 0,
        messagesStored: 0,
        iterations: 1,
        resolutionStatus: 'resolved',
        resolvedWork: { id: 42, title_fa: 'شاهزاده روم' }
      },
      resultLinks: [],
      displayLinks: []
    };
  };
  let pages = 0;
  service.sendPage = async () => { pages += 1; };
  const { ctx, replies } = makeCtx();

  await service.handleKeywordSearch(ctx, 'شاهزاده روم', false);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(resolveCalls(), 1);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].keyword, 'شاهزاده روم');
  assert.equal(pages, 0);
  assert.equal(replies.some((text) => text.includes('old_loose') || text.includes('نتیجه موجود')), false);
});

test('ambiguous catalog query does not serve old cached links', async () => {
  const { service, resolveCalls } = makeService({
    plan: { status: 'ambiguous', resolvedWork: null, alternatives: [] },
    cachedRows: [cachedRow]
  });
  const calls = [];
  service.runCrawlAndPersist = async (params) => {
    calls.push(params);
    return {
      searchRef: '11',
      crawl: {
        seedPublics: [],
        links: [],
        clientLinks: [],
        invites: [],
        chatsProcessed: 0,
        messagesStored: 0,
        iterations: 1,
        resolutionStatus: 'ambiguous',
        resolvedWork: null,
        ambiguousOptions: []
      },
      resultLinks: [],
      displayLinks: []
    };
  };
  let pages = 0;
  service.sendPage = async () => { pages += 1; };
  const { ctx, replies } = makeCtx();

  await service.handleKeywordSearch(ctx, 'شاهزاده روم', false);
  await new Promise((resolve) => setImmediate(resolve));

  assert.equal(resolveCalls(), 1);
  assert.equal(calls.length, 1);
  assert.equal(pages, 0);
  assert.equal(replies.some((text) => text.includes('old_loose') || text.includes('نتیجه موجود')), false);
});

test('unresolved query keeps legacy caching and resolves catalog plan once', async () => {
  const { service, resolveCalls } = makeService({
    plan: { status: 'unresolved', resolvedWork: null },
    cachedRows: [cachedRow]
  });
  let crawlCalls = 0;
  service.runCrawlAndPersist = async () => {
    crawlCalls += 1;
    throw new Error('should not crawl cached unresolved query');
  };
  const pages = [];
  service.sendPage = async (searchId, source, page) => { pages.push({ searchId, source, page }); };
  const { ctx, replies } = makeCtx();

  await service.handleKeywordSearch(ctx, 'شاهزاده روم', false);

  assert.equal(resolveCalls(), 1);
  assert.equal(crawlCalls, 0);
  assert.equal(pages.length, 1);
  assert.equal(pages[0].searchId, '9');
  assert.match(replies[0], /نتیجه موجود/);
});
