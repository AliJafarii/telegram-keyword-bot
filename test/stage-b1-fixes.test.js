const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { Api } = require('telegram');
const bigInt = require('big-integer');
const { BotService } = require('../src/bot/bot.service');
const { SearchService } = require('../src/search/search.service');
const { ChannelPoolService } = require('../src/search/channel-pool.service');
const { resolveTitleFromCandidates } = require('../src/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  skeletonFa,
  normalizeLatin,
  compactLatin,
  skeletonLatin
} = require('../src/search/persian-text');
const {
  buildCatalogSearchPlanFromResolution,
  catalogMatchScore,
  catalogMatchScoreForFields
} = require('../src/search/catalog-search-plan');
const { extractInviteLinksFromEntities } = require('../src/catalog/channel-candidates');

function buildPlan(query = 'شاهزاده روم') {
  const alias = 'شاهزاده روم';
  const fa = {
    id: 42, qid: 'Q20110524', kind: 'animation', is_animation: true,
    title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', alias, script: 'fa', year: 2015,
    norm_fa: normalizeFa(alias), compact_fa: compactFa(alias), skeleton_fa: skeletonFa(alias)
  };
  const latin = {
    ...fa, alias: 'Shahzade Rom', script: 'latin',
    latin_norm: normalizeLatin('Shahzade Rom'),
    latin_compact: compactLatin('Shahzade Rom'),
    latin_skeleton: skeletonLatin('Shahzade Rom')
  };
  const aliases = [
    { text: 'شاهزاده روم', lang: 'fa', source: 'wikidata-label', trust: 100, active: true },
    { text: 'Shahzade Rom', lang: 'en', source: 'wikidata-label', trust: 100, active: true },
    { text: 'شازده روم', lang: 'fa', source: 'wikidata-label', trust: 90, active: true }
  ];
  const resolution = resolveTitleFromCandidates(query, [fa, latin]);
  return buildCatalogSearchPlanFromResolution(query, resolution, aliases, [[query]]);
}

test('resolved crawl results never fall back to loose discovered links', async () => {
  const service = Object.create(BotService.prototype);
  const updates = [];
  service.config = { get: () => undefined };
  service.logger = { log() {}, warn() {}, error() {} };
  service.maxMessageLen = 4000;
  service.inMemoryResults = new Map();
  service.inMemoryTtlMs = 1000;
  service.createSearchRowOrThrow = async () => ({ id: 7 });
  service.withTimeout = async (promise) => promise;
  service.searchRepo = { update: async (id, payload) => { updates.push({ id, payload }); } };
  service.redisStore = {};
  service.searchService = {
    crawlKeywordIterative: async () => ({
      seedPublics: [],
      links: ['https://t.me/loose_channel/99'],
      clientLinks: [],
      invites: [],
      chatsProcessed: 1,
      messagesStored: 0,
      iterations: 1,
      resolutionStatus: 'resolved',
      resolvedWork: { id: 42, title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', year: 2015 },
      poolChannelsScanned: 0,
      verifiedMatches: 0
    }),
    persistMatchesToOracle: async () => ({ total: 0, inserted: 0, updated: 0, failed: 0 })
  };

  const run = await service.runCrawlAndPersist({ chatId: 1, userId: 1, keyword: 'شاهزاده روم', maxIterations: 1 });
  assert.deepEqual(run.resultLinks, []);
  assert.deepEqual(run.displayLinks, []);
  assert.equal(updates[0].payload.results_links, '[]');

  service.searchService.crawlKeywordIterative = async () => ({
    seedPublics: [],
    links: ['https://t.me/loose_channel/99'],
    clientLinks: [],
    invites: [],
    chatsProcessed: 1,
    messagesStored: 0,
    iterations: 1,
    resolutionStatus: 'unresolved',
    resolvedWork: null,
    poolChannelsScanned: 0,
    verifiedMatches: 0
  });
  const unresolved = await service.runCrawlAndPersist({ chatId: 1, userId: 1, keyword: 'عبارت آزاد', maxIterations: 1 });
  assert.deepEqual(unresolved.resultLinks, ['https://t.me/loose_channel/99']);
});

test('catalog matches do not span line or sentence boundaries and metadata fields are scored individually', () => {
  const plan = buildPlan();
  assert.equal(catalogMatchScore('شاهزاده\nروم', plan).score, 0);
  assert.equal(catalogMatchScore('شاهزاده. روم', plan).score, 0);
  assert.equal(catalogMatchScore('دانلود شاهزاده روم. ادامه', plan).score, 100);
  assert.equal(catalogMatchScoreForFields(['شاهزاده', 'روم'], plan).score, 0);
  assert.equal(catalogMatchScoreForFields(['unrelated', 'شاهزاده روم'], plan).score, 100);
});

test('resolved DB ranking uses individual media fields without gluing them and drops zero-score rows', async () => {
  const plan = buildPlan();
  const service = Object.create(SearchService.prototype);
  service.searchPlans = new Map();
  service.logger = { warn() {}, log() {}, error() {} };
  service.channelRepo = {
    find: async () => [
      {
        id: 1, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/1',
        message_id: 1, date: new Date('2020-01-01T00:00:00Z'), text: 'بدون عنوان',
        media_metadata: JSON.stringify({ title: 'شاهزاده روم' }),
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 2, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/2',
        message_id: 2, date: new Date('2026-01-01T00:00:00Z'), text: 'بدون عنوان',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 3, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/3',
        message_id: 3, date: new Date('2025-01-01T00:00:00Z'), text: 'بدون عنوان',
        media_metadata: JSON.stringify({ fileName: 'شاهزاده', title: 'روم' }),
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 4, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/4',
        message_id: 4, date: new Date('2024-01-01T00:00:00Z'), text: 'بدون عنوان',
        media_metadata: JSON.stringify({ title: 'شاهزاده\nروم' }),
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 5, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/5',
        message_id: 5, date: new Date('2023-01-01T00:00:00Z'), text: 'بدون عنوان',
        media_metadata: JSON.stringify({ title: 'Shahzade Rom' }),
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 6, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/6',
        message_id: 6, date: new Date('2026-01-01T00:00:00Z'), text: 'بدون عنوان',
        media_metadata: JSON.stringify({ title: 'شازده روم' }),
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      }
    ]
  };
  const groups = await service.getMessageGroupsBySearchId(91, 'شاهزاده روم', plan);
  assert.deepEqual(groups[0].messageLinks, [
    'https://t.me/ch_a/1',
    'https://t.me/ch_a/6',
    'https://t.me/ch_a/5'
  ]);
});

test('cold-cache resolved DB ranking resolves catalog plan and filters zero-score rows', async () => {
  const plan = buildPlan();
  const resolvedKeywords = [];
  const service = Object.create(SearchService.prototype);
  service.searchPlans = new Map();
  service.logger = { warn() {}, log() {}, error() {} };
  service.channelPoolService = { getDataSource: async () => ({}) };
  service.resolveCatalogPlanForKeyword = async (keyword) => {
    resolvedKeywords.push(keyword);
    return plan;
  };
  service.channelRepo = {
    find: async () => [
      {
        id: 1, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/1',
        message_id: 1, date: new Date('2020-01-01T00:00:00Z'), text: 'دانلود شاهزاده روم',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 2, channel: 'ch_b', channel_link: 'https://t.me/ch_b', message_link: 'https://t.me/ch_b/2',
        message_id: 2, date: new Date('2026-01-01T00:00:00Z'), text: 'بدون عنوان',
        discovered_via_link: 'https://t.me/ch_b', discovered_from_channel: 'B'
      }
    ]
  };
  const groups = await service.getMessageGroupsBySearchId(92, 'شاهزاده روم');
  assert.deepEqual(resolvedKeywords, ['شاهزاده روم']);
  assert.deepEqual(groups.map((group) => group.title), ['A']);
  assert.deepEqual(groups[0].messageLinks, ['https://t.me/ch_a/1']);
});

test('old cached loose links are not served for resolved catalog titles', async () => {
  const service = Object.create(BotService.prototype);
  const sent = [];
  service.config = { get: (key) => (key === 'linksPageSize' ? 2 : undefined) };
  service.logger = { warn() {}, log() {}, error() {} };
  service.maxMessageLen = 4000;
  service.inMemoryResults = new Map([['9', {
    links: ['https://t.me/old_loose/42'],
    createdAt: Date.now()
  }]]);
  service.inMemoryTtlMs = 1000;
  service.searchRepo = {
    findOne: async () => ({ id: 9, keyword: 'شاهزاده روم', results_links: JSON.stringify(['https://t.me/old_loose/42']) }),
    createQueryBuilder: () => {
      const builder = {
        where: () => builder,
        andWhere: () => builder,
        orderBy: () => builder,
        limit: () => builder,
        getMany: async () => [{ id: 9, keyword: 'شاهزاده روم', results_links: JSON.stringify(['https://t.me/old_loose/42']) }]
      };
      return builder;
    }
  };
  service.redisStore = { getClientLinks: async () => [] };
  service.searchService = {
    isResolvedCatalogKeyword: async () => true,
    getSearchLinksBySearchId: async () => [],
    getMessageGroupsBySearchId: async () => []
  };
  service.bot = {
    telegram: {
      sendMessage: async (chatId, text) => { sent.push(text); },
      editMessageText: async () => { throw new Error('should not edit'); }
    }
  };

  assert.equal(await service.findLatestCachedSearch('شاهزاده روم'), null);
  await service.sendPage('9', 'links', 0, 55);
  assert.equal(sent.some((text) => text.includes('old_loose')), false);
});

test('channel pool prioritizes search RPCs and counts only actual search attempts', async () => {
  const plan = buildPlan();
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  service.query = async () => [];
  const channels = [1, 2, 3].map((n) => ({
    peer_id: String(1000 + n), access_hash: String(-n), kind: 'channel',
    title: 'Channel ' + n, username: 'channel_' + n, is_private: false,
    participants: 100, tags: ['animation'], priority: 10 - n,
    last_scanned_at: null, last_message_id: null
  }));
  service.selectPoolChannels = async () => channels;
  const calls = [];
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    maxChannels: 8,
    maxRequests: 5,
    maxVerified: 30,
    invoke: async (request, label) => {
      calls.push({ request, label });
      return { messages: [] };
    }
  });
  assert.equal(result.requests, 5);
  assert.equal(calls.length, 5);
  assert.ok(calls.every((call) => call.label === 'channel_pool_search'));
  assert.equal(calls.some((call) => call.label === 'channel_pool_full_channel'), false);
});

test('channel pool default budget runs 16 searches and 2 description lookups across 8 peers', async () => {
  const { DEFAULT_CHANNEL_POOL_REQUEST_LIMIT } = require('../src/search/channel-pool.service');
  assert.equal(DEFAULT_CHANNEL_POOL_REQUEST_LIMIT, 18);
  const plan = buildPlan();
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  service.query = async () => [];
  const channels = Array.from({ length: 8 }, (_, i) => ({
    peer_id: String(1001 + i), access_hash: String(-(i + 1)), kind: 'channel',
    title: 'Channel ' + i, username: 'channel_' + i, is_private: false,
    participants: 100, tags: ['animation'], priority: 10,
    last_scanned_at: null, last_message_id: null
  }));
  service.selectPoolChannels = async () => channels;
  const calls = [];
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    invoke: async (request, label) => {
      calls.push({ request, label });
      return label === 'channel_pool_full_channel'
        ? { fullChat: { about: '' } }
        : { messages: [] };
    }
  });
  const searches = calls.filter((call) => call.label === 'channel_pool_search');
  const descriptions = calls.filter((call) => call.label === 'channel_pool_full_channel');
  assert.equal(searches.length, 16);
  assert.equal(descriptions.length, 2);
  assert.equal(calls.length, 18);
  assert.equal(result.requests, 16);
});

test('channel pool uses InputChannel for GetFullChannel, collects entity invites, and hides invites from related links', async () => {
  const plan = buildPlan();
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const candidates = [];
  service.query = async (sql, params) => {
    if (sql.includes('INSERT INTO channel_candidate')) {
      candidates.push(params[0]);
      return [{ id: candidates.length }];
    }
    return [];
  };
  service.selectPoolChannels = async () => [{
    peer_id: '12345', access_hash: '-999', kind: 'channel',
    title: 'Anime', username: 'anime_channel', is_private: false,
    participants: 1000, tags: ['animation'], priority: 10,
    last_scanned_at: null, last_message_id: null
  }];
  const calls = [];
  let searchCount = 0;
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    maxChannels: 1,
    maxRequests: 10,
    maxVerified: 30,
    extractLinks: () => [
      'https://t.me/anime_channel/10',
      'https://t.me/+TextInvite',
      'https://t.me/+EntityInvite'
    ],
    invoke: async (request, label) => {
      calls.push({ request, label });
      if (label === 'channel_pool_search') {
        searchCount += 1;
        if (searchCount > 1) return { messages: [] };
        return {
          messages: [{
            id: 10,
            date: 1700000000,
            message: 'دانلود شاهزاده روم https://t.me/+TextInvite',
            entities: [{ _: 'MessageEntityTextUrl', url: 'https://t.me/+EntityInvite', offset: 0, length: 4 }]
          }]
        };
      }
      return { fullChat: { about: 'join https://t.me/+AboutInvite' } };
    }
  });
  assert.equal(result.requests, 2);
  assert.equal(calls.filter((call) => call.label === 'channel_pool_search').length, 2);
  const fullCall = calls.find((call) => call.label === 'channel_pool_full_channel');
  assert.ok(fullCall);
  assert.equal(fullCall.request.channel.className, 'InputChannel');
  assert.equal(fullCall.request.channel instanceof Api.InputChannel, true);
  const expectedBytes = new Api.channels.GetFullChannel({
    channel: new Api.InputChannel({ channelId: bigInt('12345'), accessHash: bigInt('-999') })
  }).getBytes();
  assert.deepEqual(fullCall.request.getBytes(), expectedBytes);
  assert.ok(candidates.includes('https://t.me/+EntityInvite'));
  assert.ok(candidates.includes('https://t.me/+TextInvite'));
  assert.ok(candidates.includes('https://t.me/+AboutInvite'));
  assert.deepEqual(result.matches[0].relatedLinks, ['https://t.me/anime_channel/10']);
});

test('channel pool preserves early maxVerified cap and skips remaining searches and descriptions', async () => {
  const plan = buildPlan();
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  service.query = async () => [];
  service.selectPoolChannels = async () => [{
    peer_id: '12345', access_hash: '-999', kind: 'channel',
    title: 'Anime', username: 'anime_channel', is_private: false,
    participants: 1000, tags: ['animation'], priority: 10,
    last_scanned_at: null, last_message_id: null
  }];
  const calls = [];
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    maxChannels: 1,
    maxRequests: 10,
    maxVerified: 1,
    extractLinks: () => [],
    invoke: async (request, label) => {
      calls.push({ request, label });
      return {
        messages: [{
          id: 10, date: 1700000000, message: 'شاهزاده روم', entities: []
        }]
      };
    }
  });
  assert.equal(result.verifiedMatches, 1);
  assert.equal(result.requests, 1);
  assert.equal(calls.length, 1);
  assert.equal(calls[0].label, 'channel_pool_search');
});

test('entity URL invite extraction finds hidden t.me invite targets', () => {
  assert.deepEqual(extractInviteLinksFromEntities('hidden link', [
    { _: 'MessageEntityTextUrl', url: 'https://t.me/+Hidden_1', offset: 0, length: 11 },
    { _: 'MessageEntityUrl', offset: 0, length: 11 }
  ]), ['https://t.me/+Hidden_1']);
});
