const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  buildTrendingDictionary,
  matchTrendingMessage,
  aggregateTrendingMessages,
  computeTrendingScore,
  isTrendingSnapshotFresh,
  isPromoTelegramLink,
  TRENDING_SNAPSHOT_TTL_MS
} = require('../src/search/trending');
const { buildTrendingSnapshot } = require('../src/search/trending-builder');
const {
  extractInviteLinksFromText,
  extractInviteHashesFromText,
  inviteHashFromLink
} = require('../src/catalog/channel-candidates');
const {
  DEFAULT_OWNER_TELEGRAM_ID,
  resolveOwnerTelegramId,
  isOwnerPrivateCommandContext,
  isOwnerPrivateCallbackContext
} = require('../src/bot/owner');
const { formatTrendingReply } = require('../src/bot/result-text');
const { BotService } = require('../src/bot/bot.service');
const { SearchService } = require('../src/search/search.service');
const { resolveTitleFromCandidates } = require('../src/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  skeletonFa,
  normalizeLatin,
  compactLatin,
  skeletonLatin
} = require('../src/search/persian-text');
const { buildCatalogSearchPlanFromResolution } = require('../src/search/catalog-search-plan');

const trendingFixture = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/trending-messages.json'), 'utf8'));
const inviteFixture = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/invite-candidates.json'), 'utf8'));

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

function trendingDictionary() {
  return buildTrendingDictionary([
    { id: '42', title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', release_year: 2015, kind: 'animation' },
    { id: '7', title_fa: 'پاندورا', kind: 'film', release_year: 2009 }
  ], [
    { work_id: '42', text: 'شازده روم', active: true },
    { work_id: '42', text: 'Shahzade Rom', active: true }
  ]);
}

test('trending dictionary matches exact normalized titles, aliases and joined forms without skeleton fuzzing', () => {
  const dictionary = trendingDictionary();
  assert.deepEqual(matchTrendingMessage(dictionary, 'دانلود شاهزاده روم 2015'), ['42']);
  assert.deepEqual(matchTrendingMessage(dictionary, 'دانلود شاهزاده‌روم'), ['42']);
  assert.deepEqual(matchTrendingMessage(dictionary, 'دانلود شاهزادهروم'), ['42']);
  assert.deepEqual(matchTrendingMessage(dictionary, 'تماشای شازده روم'), ['42']);
  assert.deepEqual(matchTrendingMessage(dictionary, 'Shahzade Rom dubbed'), ['42']);
  assert.deepEqual(matchTrendingMessage(dictionary, 'شاهزاده رومه'), []);
  assert.deepEqual(matchTrendingMessage(dictionary, 'شزدرم'), []);
  assert.deepEqual(matchTrendingMessage(dictionary, 'Shahzad Rom'), []);
});

test('trending score uses distinct channels, capped mentions and recency, and dedupes channel+message fixtures', () => {
  assert.equal(computeTrendingScore({ channelCount: 2, mentionCount: 3 }), 9);
  assert.equal(computeTrendingScore({ channelCount: 2, mentionCount: 3, recentMentionCount: 3 }), 12);
  assert.equal(computeTrendingScore({ channelCount: 1, mentionCount: 20, recentMentionCount: 20 }), 18);
  assert.equal(isTrendingSnapshotFresh(Date.now() - 1000, Date.now()), true);
  assert.equal(isTrendingSnapshotFresh(Date.now() - TRENDING_SNAPSHOT_TTL_MS - 1000, Date.now()), false);
  assert.equal(isTrendingSnapshotFresh(null, Date.now()), false);

  const now = Date.parse(trendingFixture.now);
  const messages = trendingFixture.messages.map((message) => ({ ...message }));
  for (let i = 5; i <= 20; i += 1) {
    messages.push({
      channelKey: 'anim_spam',
      messageId: i,
      text: '«شاهزاده روم»',
      dateMs: now - 1000,
      messageLink: `https://t.me/anim_spam/${i}`
    });
  }
  messages.push({
    channelKey: 'promo_trend',
    messageId: 15,
    text: 'پاندورا',
    dateMs: now - 1000,
    messageLink: 'https://t.me/trend_promo_bot?start=promo'
  });
  const result = aggregateTrendingMessages(trendingDictionary(), messages, { now, maxSampleLinks: 5 });
  const anim = result.find((item) => item.workId === '42');
  const pandora = result.find((item) => item.workId === '7');
  assert.ok(anim && pandora);
  assert.equal(anim.channelCount, 1);
  assert.equal(anim.mentionCount, 19);
  assert.ok(pandora.channelCount >= 4);
  assert.ok(pandora.score > anim.score, 'multi-channel work outranks single-channel spam');
  assert.equal(pandora.sampleLinks.some((link) => link.includes('promo_bot')), false);
  assert.equal(pandora.sampleLinks.some((link) => link.includes('trend_promo_bot')), false);
  assert.equal(isPromoTelegramLink('https://t.me/trend_promo_bot?start=promo'), true);
  assert.equal(isPromoTelegramLink('https://t.me/trend_promo_bot?startgroup=promo'), true);
  assert.ok(pandora.sampleLinks.length <= 5);
});

test('trending builder scans capped channels and history, dedupes messages, and persists top rows plus meta', async () => {
  const queries = [];
  const requests = [];
  const channels = Array.from({ length: 22 }, (_, index) => ({
    peer_id: String(1000 + index),
    access_hash: String(-100 - index),
    kind: 'channel',
    title: `Channel ${index}`,
    username: `channel_${index}`,
    participants: 1000,
    tags: ['movies'],
    priority: 10
  }));
  const query = async (sql, params = []) => {
    queries.push({ sql, params });
    if (sql.includes('FROM media_work')) {
      return [
        { id: 42, title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', release_year: 2015, kind: 'animation' },
        { id: 7, title_fa: 'پاندورا', title_en: null, release_year: 2009, kind: 'film' }
      ];
    }
    if (sql.includes('FROM media_alias')) return [{ work_id: 42, text: 'شازده روم', lang: 'fa', active: true }];
    if (sql.includes('FROM learned_alias')) return [];
    if (sql.includes('FROM channel_pool')) return channels.slice(0, Number(params[1]));
    return [];
  };
  const invoke = async (request, label) => {
    requests.push({ request, label });
    const channelId = Number(String(request.peer.channelId));
    if (channelId % 2 === 0) {
      return {
        messages: [
          { id: 1, date: 1797854400, message: 'دانلود شاهزاده روم 2015 https://t.me/+TrendDupHash https://t.me/+TrendKeepHash' },
          { id: 1, date: 1797854400, message: 'دانلود شاهزاده روم 2015 https://t.me/+TrendDupHash https://t.me/+TrendKeepHash' },
          { id: 2, date: 1797854460, message: 'فیلم «پاندورا» https://t.me/+TrendDupHash' }
        ]
      };
    }
    return {
      messages: [
        { id: 3, date: 1797854520, message: '«شاهزادهروم» https://t.me/+TrendDupHash' },
        { id: 4, date: 1797854580, message: '«پاندورا»' }
      ]
    };
  };
  const result = await buildTrendingSnapshot({
    query,
    invoke,
    mode: 'animation',
    now: Date.parse('2026-12-21T12:00:00.000Z'),
    budgetMs: 75000
  });
  const poolQuery = queries.find((item) => item.sql.includes('FROM channel_pool'));
  assert.equal(poolQuery.params[0], 'animation');
  assert.equal(poolQuery.params[1], 20);
  assert.equal(requests.length, 20);
  assert.ok(requests.every((item) => item.request.limit === 100));
  assert.equal(result.channelsScanned, 20);
  assert.equal(result.messagesScanned, 40);
  assert.equal(result.titlesFound, 2);
  assert.equal(result.top5[0].workId, '42');
  assert.equal(result.top5[0].channelCount, 20);
  assert.equal(result.top5[0].mentionCount, 20);
  const persistQueries = queries.filter((item) => item.sql.includes('INSERT INTO trending_work'));
  assert.equal(persistQueries.length, 1);
  const persist = persistQueries[0];
  assert.ok(persist.sql.includes('INSERT INTO trending_meta'));
  assert.equal(queries.filter((item) => item.sql.includes('INSERT INTO trending_meta')).length, 1);
  const persistedRows = JSON.parse(persist.params[1]);
  assert.equal(persistedRows.length, 2);
  assert.ok(persistedRows.every((row) => row.sample_links.length <= 5));
  assert.equal(persist.params[3], 20);
  assert.equal(persist.params[4], 40);
  assert.equal(persist.params[5], 2);

  const candidateQueries = queries.filter((item) => item.sql.includes('INSERT INTO channel_candidate'));
  assert.equal(candidateQueries.length, 1);
  const candidates = JSON.parse(candidateQueries[0].params[0]);
  assert.equal(candidates.length, 2);
  assert.deepEqual(candidates.map((item) => item.invite_hash).sort(), ['TrendDupHash', 'TrendKeepHash']);
  const dedupedCandidate = candidates.find((item) => item.invite_hash === 'TrendDupHash');
  assert.ok(dedupedCandidate);
  assert.equal(dedupedCandidate.username, 'channel_0');
  assert.equal(dedupedCandidate.title, 'Channel 0');
  assert.equal(dedupedCandidate.invite_link, 'https://t.me/+TrendDupHash');
  assert.equal(dedupedCandidate.source_chat, 'channel_0');
  assert.equal(dedupedCandidate.source_link, 'https://t.me/channel_0/1');
  assert.equal(dedupedCandidate.source_message_id, 1);
});

test('invite extraction and hashing dedupes plus/joinchat/tg forms', () => {
  const links = extractInviteLinksFromText(inviteFixture.text);
  assert.deepEqual(links, ['https://t.me/+AbC_123', 'https://t.me/+Def-456']);
  assert.deepEqual(extractInviteHashesFromText(inviteFixture.text), ['AbC_123', 'Def-456']);
  assert.deepEqual(extractInviteLinksFromText(inviteFixture.bio), ['https://t.me/+BioHash789']);
  assert.equal(inviteHashFromLink('https://t.me/joinchat/BioHash789'), 'BioHash789');
  assert.deepEqual(extractInviteLinksFromText('https://evil-t.me/+EvilHash'), []);
  assert.deepEqual(extractInviteLinksFromText('https://t.me.evil/+EvilHash'), []);
  assert.equal(inviteHashFromLink('https://evil-t.me/+EvilHash'), null);
  assert.equal(inviteHashFromLink('https://t.me.evil/+EvilHash'), null);
});

test('common Persian single-token pronoun title من does not match incidental text', () => {
  const dictionary = buildTrendingDictionary([
    { id: 'p1', title_fa: 'من', kind: 'film' }
  ]);
  assert.deepEqual(matchTrendingMessage(dictionary, 'من این فیلم را دیدم'), []);
});

test('common Latin single-token pronoun title I does not match incidental text', () => {
  const dictionary = buildTrendingDictionary([
    { id: 'p2', title_en: 'I', kind: 'film' }
  ]);
  assert.deepEqual(matchTrendingMessage(dictionary, 'I watched this movie yesterday'), []);
});

test('unrelated descriptions with numeric-only titles are not counted', () => {
  const dictionary = buildTrendingDictionary([
    { id: 'n1', title_fa: '۱۲۳', title_en: '2024', kind: 'film' }
  ]);
  assert.equal(dictionary.termCount, 0);
  const result = aggregateTrendingMessages(dictionary, [{
    channelKey: 'unrelated',
    messageId: 1,
    text: 'این توضیحات نامرتبط درباره سال 2024 و عدد 123 است',
    dateMs: Date.parse('2026-12-21T12:00:00.000Z'),
    messageLink: 'https://t.me/unrelated/1'
  }], { now: Date.parse('2026-12-21T12:00:00.000Z') });
  assert.deepEqual(result, []);
});

test('owner guard requires exact sender in a private chat for commands and callbacks', () => {
  const previous = {};
  for (const key of ['OWNER_TELEGRAM_ID', 'BOT_OWNER_TELEGRAM_ID', 'OWNER_ID']) {
    previous[key] = process.env[key];
    delete process.env[key];
  }
  try {
    assert.equal(resolveOwnerTelegramId({}), DEFAULT_OWNER_TELEGRAM_ID);
    assert.equal(resolveOwnerTelegramId({ OWNER_TELEGRAM_ID: '99' }), '99');
    const owner = DEFAULT_OWNER_TELEGRAM_ID;
    assert.equal(isOwnerPrivateCommandContext({ chat: { id: owner, type: 'private' }, from: { id: owner } }, owner), true);
    assert.equal(isOwnerPrivateCommandContext({ chat: { id: owner, type: 'group' }, from: { id: owner } }, owner), false);
    assert.equal(isOwnerPrivateCommandContext({ chat: { id: owner, type: 'private' }, from: { id: '1' } }, owner), false);
    assert.equal(isOwnerPrivateCallbackContext({
      callbackQuery: { from: { id: owner }, message: { chat: { type: 'private', id: owner } } }
    }, owner), true);
    assert.equal(isOwnerPrivateCallbackContext({
      callbackQuery: { from: { id: '1' }, message: { chat: { type: 'private', id: owner } } }
    }, owner), false);
    assert.equal(isOwnerPrivateCallbackContext({
      callbackQuery: { from: { id: owner }, message: { chat: { type: 'supergroup', id: -100 } } }
    }, owner), false);
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});

test('candidates command and callbacks are owner-only and update status only', async () => {
  const previous = {};
  for (const key of ['OWNER_TELEGRAM_ID', 'BOT_OWNER_TELEGRAM_ID', 'OWNER_ID']) {
    previous[key] = process.env[key];
    delete process.env[key];
  }
  try {
    const owner = DEFAULT_OWNER_TELEGRAM_ID;
    const service = Object.create(BotService.prototype);
    service.logger = { log() {}, warn() {}, error() {} };
    const updates = [];
    const pool = {
      listPendingCandidates: async () => [{
        id: 5,
        title: 'فیلم تست',
        invite_link: 'https://t.me/+Hash5',
        source_link: 'https://t.me/source_ch/1',
        source_chat: 'source_ch'
      }],
      updateCandidateStatus: async (id, status) => {
        updates.push({ id, status });
        return true;
      }
    };
    service.searchService = { channelPoolService: pool };

    const unauthorizedReplies = [];
    await service.handleCandidatesCommand({
      chat: { id: 3, type: 'private' },
      from: { id: 3 },
      reply: async (text) => { unauthorizedReplies.push(text); }
    });
    assert.equal(unauthorizedReplies.length, 1);
    assert.equal(unauthorizedReplies[0].includes('Hash5'), false);
    assert.equal(updates.length, 0);

    let listKeyboard = null;
    const ownerReplies = [];
    await service.handleCandidatesCommand({
      chat: { id: owner, type: 'private' },
      from: { id: owner },
      reply: async (text, markup) => {
        ownerReplies.push(text);
        listKeyboard = markup;
      }
    });
    assert.match(ownerReplies[0], /https:\/\/t\.me\/\+Hash5/);
    assert.match(ownerReplies[0], /فیلم تست/);
    assert.match(ownerReplies[0], /https:\/\/t\.me\/source_ch\/1/);
    assert.ok(listKeyboard);

    const answers = [];
    await service.handleCandidateCallback({
      callbackQuery: {
        data: 'cand:approve:5',
        from: { id: '3' },
        message: { chat: { type: 'private', id: 3 } }
      },
      answerCbQuery: async (text) => { answers.push(text); }
    });
    assert.equal(updates.length, 0);

    await service.handleCandidateCallback({
      callbackQuery: {
        data: 'cand:approve:5',
        from: { id: owner },
        message: { chat: { type: 'private', id: owner } }
      },
      answerCbQuery: async (text) => { answers.push(text); }
    });
    assert.deepEqual(updates, [{ id: '5', status: 'approved' }]);

    await service.handleCandidateCallback({
      callbackQuery: {
        data: 'cand:reject:5',
        from: { id: owner },
        message: { chat: { type: 'private', id: owner } }
      },
      answerCbQuery: async (text) => { answers.push(text); }
    });
    assert.deepEqual(updates, [
      { id: '5', status: 'approved' },
      { id: '5', status: 'rejected' }
    ]);
  } finally {
    for (const [key, value] of Object.entries(previous)) {
      if (value === undefined) delete process.env[key];
      else process.env[key] = value;
    }
  }
});

test('trend reply formats top 10 in Persian without promo links and has a plain empty message', () => {
  const text = formatTrendingReply([{
    titleFa: 'شاهزاده روم',
    year: 2015,
    kind: 'animation',
    channelCount: 4,
    sampleLinks: [
      'https://t.me/ch/1',
      'https://t.me/promo_bot?start=x',
      'https://t.me/ch/2',
      'https://t.me/ch/3',
      'https://t.me/ch/4'
    ]
  }]);
  assert.match(text, /^ترند/);
  assert.equal(text.includes('\u200c'), false);
  assert.match(text, /شاهزاده روم/);
  assert.match(text, /۲۰۱۵/);
  assert.match(text, /انیمیشن/);
  assert.match(text, /۴ کانال/);
  assert.equal(text.includes('promo_bot'), false);
  assert.equal((text.match(/https:\/\/t\.me\/ch\//g) || []).length, 2);
  const empty = formatTrendingReply([]);
  assert.match(empty, /^در پیام/);
  assert.ok(empty.includes('عنوان قابل تشخیصی پیدا نشد'));
  assert.equal(empty.includes('\u200c'), false);
});

test('trend sample refetch verifies actual fetched message before treating it as a candidate', async () => {
  const plan = buildPlan();
  const service = Object.create(SearchService.prototype);
  service.logger = { log() {}, warn() {}, error() {} };
  service.logStep = async () => undefined;
  service.trendingService = {
    getSampleLinksForWork: async () => ['https://t.me/testch/12']
  };
  service.resolveChatFromParsedLink = async () => ({
    id: -100123, className: 'Channel', title: 'Test Channel', username: 'testch', broadcast: true
  });
  service.getInputPeerForChat = async () => ({});
  service.getChatKey = () => 'testch';
  service.fetchTrendSampleMessage = async () => ({
    id: 12,
    date: 1700000000,
    message: 'دانلود شاهزاده روم',
    entities: []
  });
  service.extractMediaMetadata = () => undefined;
  service.classifyChatType = () => 'channel';
  service.buildChannelLink = () => 'https://t.me/testch';
  service.buildMessageLink = () => 'https://t.me/testch/12';
  service.getChatTitle = () => 'Test Channel';
  service.getChatUsername = () => 'testch';
  service.collectTelegramLinks = () => [];
  service.isInviteLink = () => false;
  const verified = await service.refetchLatestTrendSampleMatches(plan, 1);
  assert.equal(verified.length, 1);
  assert.equal(verified[0].messageId, 12);
  assert.equal(verified[0].matchScore, 100);

  service.fetchTrendSampleMessage = async () => ({
    id: 12,
    date: 1700000000,
    message: 'متن نامرتبط بدون عنوان',
    entities: []
  });
  const rejected = await service.refetchLatestTrendSampleMatches(plan, 1);
  assert.equal(rejected.length, 0);
});
