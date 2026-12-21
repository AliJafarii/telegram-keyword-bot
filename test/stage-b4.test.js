const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  normalizeFa,
  compactFa,
  skeletonFa
} = require('../src/search/persian-text');
const { resolveTitleFromCandidates } = require('../src/catalog/title-resolver');
const {
  buildCatalogSearchPlanFromResolution,
  buildCatalogSearchPlan
} = require('../src/search/catalog-search-plan');
const {
  isGenericTitle,
  isGenericWork,
  hasMediaCue,
  passesTitleSpecificity
} = require('../src/catalog/title-specificity');
const { ChannelPoolService } = require('../src/search/channel-pool.service');
const { SearchService } = require('../src/search/search.service');
const {
  buildTrendingDictionary,
  aggregateTrendingMessagesWithStats
} = require('../src/search/trending');
const { buildTrendingSnapshot } = require('../src/search/trending-builder');
const { formatTrendingReply } = require('../src/bot/result-text');

function buildGenericPlan(titleFa = 'زندگی', year = 1376, marker = 'Q1') {
  const alias = titleFa;
  const work = {
    id: 1817,
    qid: marker,
    kind: 'film',
    is_animation: false,
    title_fa: titleFa,
    title_en: null,
    alias,
    script: 'fa',
    year,
    norm_fa: normalizeFa(alias),
    compact_fa: compactFa(alias),
    skeleton_fa: skeletonFa(alias)
  };
  const resolution = resolveTitleFromCandidates(titleFa, [work]);
  return buildCatalogSearchPlanFromResolution(titleFa, resolution, [
    { text: titleFa, lang: 'fa', source: 'wikidata-label', trust: 100, active: true }
  ], [[titleFa]]);
}

test('title specificity marks short/common Persian titles generic and leaves proper titles alone', () => {
  for (const title of ['زندگی', 'زندگي', 'دو', 'عشق', 'خانه', 'آب', 'آتش', 'جنگ', 'دریا', 'ماه']) {
    assert.equal(isGenericTitle(title), true, title);
  }
  assert.equal(isGenericTitle('من'), true);
  assert.equal(isGenericTitle('I'), true);
  assert.equal(isGenericTitle('زندگی من'), true);

  for (const title of ['شاهزاده روم', 'عین شین قاف', 'بامداد خمار', 'Shahzade Rom', 'The Lord of the Rings', 'پاندورا']) {
    assert.equal(isGenericTitle(title), false, title);
  }
  assert.equal(isGenericTitle('زندگی در تهران'), false);
  assert.equal(isGenericWork({ title_fa: 'زندگی', release_year: 1997 }), true);
  assert.equal(isGenericWork({ title_fa: 'شاهزاده روم', release_year: 2015 }), false);
  assert.equal(isGenericWork(null), false);
});

test('media cue accepts configured text cues and work year in Persian or Latin digits', () => {
  for (const text of [
    'دانلود زندگی',
    'زندگی با کیفیت',
    'زندگی IMDb',
    'زندگی به کارگردانی فلانی',
    'زندگی با بازی بازیگر',
    'زندگی ۱۳۷۶',
    'زندگی 1376'
  ]) {
    assert.equal(hasMediaCue(text, 1376), true, text);
  }
  assert.equal(hasMediaCue('زندگی', 1376), false);
  assert.equal(hasMediaCue('شوق', 1376), false);
  assert.equal(hasMediaCue('زندگی ۱۹۹۷', 1376), false);
  assert.equal(passesTitleSpecificity({ title_fa: 'زندگی', release_year: 1376 }, 'زندگی'), false);
  assert.equal(passesTitleSpecificity({ title_fa: 'زندگی', release_year: 1376 }, 'دانلود زندگی'), false);
  assert.equal(passesTitleSpecificity({ title_fa: 'زندگی', release_year: 1376 }, 'دانلود «زندگی»'), true);
  assert.equal(passesTitleSpecificity({ title_fa: 'شاهزاده روم', release_year: 2015 }, 'شاهزاده روم'), true);
});

test('channel pool search verification applies generic guard with cue only in message text', async () => {
  const plan = buildGenericPlan('زندگی', 1376);
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  service.query = async () => [];
  service.selectPoolChannels = async () => [{
    peer_id: '12345',
    access_hash: '-999',
    kind: 'channel',
    title: 'Life Channel',
    username: 'life_channel',
    is_private: false,
    participants: 1000,
    tags: ['movies'],
    priority: 10,
    last_scanned_at: null,
    last_message_id: null
  }];
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    maxChannels: 1,
    maxRequests: 6,
    maxVerified: 30,
    invoke: async () => ({
      messages: [
        { id: 10, date: 1700000000, message: 'زندگی', entities: [] },
        { id: 11, date: 1700000010, message: 'دانلود زندگی', entities: [] },
        { id: 12, date: 1700000020, message: 'زندگی ۱۳۷۶', entities: [] },
        { id: 13, date: 1700000030, message: 'زندگی ۱۹۹۷', entities: [] }
      ]
    })
  });
  assert.equal(result.verifiedMatches, 1);
  assert.equal(result.guardRejected, 2);
  assert.equal(result.markerRejected, 1);
  assert.deepEqual(result.matches.map((match) => match.messageId).sort((a, b) => a - b), [12]);
  assert.equal(result.diagnostics[0].guardRejected, 2);
  assert.equal(result.diagnostics[0].markerRejected, 1);
});

test('stored search ranking and incremental cache mapping drop generic posts without text cues', async () => {
  const plan = buildGenericPlan('زندگی', 1376);
  const service = Object.create(SearchService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.searchPlans = new Map();
  service.channelRepo = {
    find: async () => [
      {
        id: 1, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/1',
        message_id: 1, date: new Date('2024-01-01T00:00:00Z'), text: 'زندگی',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 2, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/2',
        message_id: 2, date: new Date('2024-01-02T00:00:00Z'), text: 'دانلود زندگی',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 3, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/3',
        message_id: 3, date: new Date('2024-01-03T00:00:00Z'), text: 'زندگی ۱۳۷۶',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      }
    ]
  };

  const groups = await service.getMessageGroupsBySearchId(55, 'زندگی', plan);
  assert.equal(groups.length, 1);
  assert.deepEqual(groups[0].messageLinks, ['https://t.me/ch_a/3']);

  const stats = { guardRejected: 0, markerRejected: 0 };
  const rejected = service.cachedRowToStoreMatch({
    id: 1,
    channel: 'ch_a',
    channel_link: 'https://t.me/ch_a',
    channel_type: 'channel',
    message_id: 1,
    message_link: 'https://t.me/ch_a/1',
    date: new Date('2024-01-01T00:00:00Z'),
    text: 'زندگی',
    links: '[]',
    media_metadata: null,
    match_reason: 'keyword_hyperlink',
    work_id: 1817,
    catalog_score: 100,
    catalog_tier: 'canonical',
    scanned_at: new Date('2026-01-01T00:00:00Z')
  }, {
    plan,
    keyword: 'زندگی',
    searchRef: '55',
    searchId: 55,
    workId: 1817,
    scannedAt: Date.parse('2026-01-01T00:00:00Z')
  }, stats);
  assert.equal(rejected, null);
  assert.equal(stats.guardRejected, 1);
  assert.equal(stats.markerRejected, 0);

  const markerRejected = service.cachedRowToStoreMatch({
    id: 2,
    channel: 'ch_a',
    channel_link: 'https://t.me/ch_a',
    channel_type: 'channel',
    message_id: 2,
    message_link: 'https://t.me/ch_a/2',
    date: new Date('2024-01-02T00:00:00Z'),
    text: 'دانلود زندگی',
    links: '[]',
    media_metadata: null,
    match_reason: 'keyword_hyperlink',
    work_id: 1817,
    catalog_score: 100,
    catalog_tier: 'canonical',
    scanned_at: new Date('2026-01-01T00:00:00Z')
  }, {
    plan,
    keyword: 'زندگی',
    searchRef: '55',
    searchId: 55,
    workId: 1817,
    scannedAt: Date.parse('2026-01-01T00:00:00Z')
  }, stats);
  assert.equal(markerRejected, null);
  assert.equal(stats.guardRejected, 1);
  assert.equal(stats.markerRejected, 1);

  const accepted = service.cachedRowToStoreMatch({
    id: 3,
    channel: 'ch_a',
    channel_link: 'https://t.me/ch_a',
    channel_type: 'channel',
    message_id: 3,
    message_link: 'https://t.me/ch_a/3',
    date: new Date('2024-01-03T00:00:00Z'),
    text: 'زندگی ۱۳۷۶',
    links: '[]',
    media_metadata: null,
    match_reason: 'keyword_hyperlink',
    work_id: 1817,
    catalog_score: 100,
    catalog_tier: 'canonical',
    scanned_at: new Date('2026-01-01T00:00:00Z')
  }, {
    plan,
    keyword: 'زندگی',
    searchRef: '55',
    searchId: 55,
    workId: 1817,
    scannedAt: Date.parse('2026-01-01T00:00:00Z')
  }, stats);
  assert.ok(accepted);
  assert.equal(stats.guardRejected, 1);
  assert.equal(stats.markerRejected, 1);
});

test('trending applies generic guard, collapses same normalized titles, and caps channels at the union', () => {
  const dictionary = buildTrendingDictionary([
    { id: '1817', title_fa: 'زندگی', release_year: 1376, kind: 'film' },
    { id: '3433', title_fa: 'زندگي', release_year: 1376, kind: 'tv_series' },
    { id: '3520', title_fa: 'زندگی', release_year: 1376, kind: 'tv_series' },
    { id: '3810', title_fa: 'عین شین قاف', release_year: 2014, kind: 'film' }
  ], [
    { work_id: '3433', text: 'zendegi2', lang: 'en', source: 'wikidata_alias_en', active: true }
  ]);
  const now = Date.parse('2026-12-21T12:00:00.000Z');
  const { aggregates, stats } = aggregateTrendingMessagesWithStats(dictionary, [
    {
      channelKey: 'chan_a', messageId: 1, text: 'زندگی', dateMs: now - 1000,
      messageLink: 'https://t.me/chan_a/1'
    },
    {
      channelKey: 'chan_a', messageId: 2, text: 'دانلود زندگی', dateMs: now - 2000,
      messageLink: 'https://t.me/chan_a/2'
    },
    {
      channelKey: 'chan_a', messageId: 3, text: 'زندگی ۱۳۷۶', dateMs: now - 3000,
      messageLink: 'https://t.me/chan_a/3'
    },
    {
      channelKey: 'chan_b', messageId: 4, text: 'دانلود «زندگی» zendegi2', dateMs: now - 4000,
      messageLink: 'https://t.me/chan_b/4'
    },
    {
      channelKey: 'chan_c', messageId: 5, text: 'عین شین قاف 2014', dateMs: now - 5000,
      messageLink: 'https://t.me/chan_c/5'
    }
  ], { now, maxSampleLinks: 5 });

  assert.equal(stats.guardRejected, 3);
  assert.equal(stats.markerRejected, 3);
  assert.equal(stats.ambiguousTitles, 1);
  assert.equal(stats.collapsedWorks, 2);
  const life = aggregates.find((item) => normalizeFa(item.work.title_fa) === normalizeFa('زندگی'));
  assert.ok(life);
  assert.equal(life.ambiguousTitle, true);
  assert.equal(life.workId, '1817');
  assert.equal(life.channelCount, 2);
  assert.equal(life.mentionCount, 2);
  const proper = aggregates.find((item) => item.workId === '3810');
  assert.ok(proper);
  assert.equal(proper.ambiguousTitle, false);
  assert.equal(proper.channelCount, 1);
});

test('trending builder persists one ambiguous_title row for duplicate normalized titles', async () => {
  const queries = [];
  const channels = [{
    peer_id: '2001', access_hash: '-2001', kind: 'channel', title: 'Movies',
    username: 'movies_channel', participants: 1000, tags: ['movies'], priority: 10
  }];
  const query = async (sql, params = []) => {
    queries.push({ sql, params });
    if (sql.includes('FROM media_work')) {
      return [
        { id: 1817, title_fa: 'زندگی', title_en: null, release_year: 1376, kind: 'film' },
        { id: 3433, title_fa: 'زندگي', title_en: null, release_year: 1376, kind: 'tv_series' },
        { id: 3520, title_fa: 'زندگی', title_en: null, release_year: 1376, kind: 'tv_series' }
      ];
    }
    if (sql.includes('FROM channel_pool')) return channels.slice(0, Number(params[1]));
    return [];
  };
  const invoke = async () => ({
    messages: [
      { id: 1, date: 1797854400, message: 'زندگی' },
      { id: 2, date: 1797854460, message: 'دانلود «زندگی» https://t.me/movies_channel/2' },
      { id: 3, date: 1797854520, message: 'دانلود زندگی' }
    ]
  });
  const result = await buildTrendingSnapshot({
    query,
    invoke,
    mode: 'general',
    now: Date.parse('2026-12-21T12:00:00.000Z'),
    budgetMs: 75000
  });
  assert.equal(result.titlesFound, 1);
  assert.equal(result.guardRejected, 3);
  assert.equal(result.markerRejected, 3);
  assert.equal(result.collapsedTitles, 1);
  assert.equal(result.collapsedWorks, 2);
  assert.equal(result.top5.length, 1);
  assert.equal(result.top5[0].channelCount, 1);
  assert.equal(result.top5[0].ambiguousTitle, true);
  assert.equal(result.top5[0].workId, '1817');
  const persist = queries.find((item) => item.sql.includes('INSERT INTO trending_work'));
  assert.ok(persist);
  const rows = JSON.parse(persist.params[1]);
  assert.equal(rows.length, 1);
  assert.equal(rows[0].ambiguous_title, true);
  assert.match(persist.sql, /ambiguous_title/);
});

test('trend reply labels ambiguous titles and caps links at two per row', () => {
  const text = formatTrendingReply([{
    titleFa: 'زندگی',
    year: 1997,
    kind: 'film',
    channelCount: 14,
    ambiguousTitle: true,
    sampleLinks: [
      'https://t.me/ch/1',
      'https://t.me/promo_bot?start=x',
      'https://t.me/ch/2',
      'https://t.me/ch/3'
    ]
  }]);
  assert.match(text, /چند اثر همنام/);
  assert.equal(text.includes('promo_bot'), false);
  assert.equal((text.match(/https:\/\/t\.me\/ch\//g) || []).length, 2);
  assert.equal(text.includes('۱۹۹۷'), false);

  const many = Array.from({ length: 12 }, (_, index) => ({
    titleFa: `عنوان ${index + 1}`,
    channelCount: 1,
    sampleLinks: []
  }));
  const capped = formatTrendingReply(many);
  assert.equal(capped.includes('رتبه ۱۰.'), true);
  assert.equal(capped.includes('رتبه ۱۱.'), false);
});
