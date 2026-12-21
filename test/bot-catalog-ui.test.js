const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { resolveTitleFromCandidates } = require('../src/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  skeletonFa,
  normalizeLatin,
  compactLatin,
  skeletonLatin
} = require('../src/search/persian-text');
const { buildCatalogSearchPlanFromResolution, catalogMatchScore } = require('../src/search/catalog-search-plan');
const {
  formatAmbiguousOptions,
  formatCrawlResultSummary,
  formatNoVerifiedMatchesMessage,
  formatResolvedTitleNotification
} = require('../src/bot/result-text');
const { ChannelPoolService } = require('../src/search/channel-pool.service');
const { SearchService } = require('../src/search/search.service');

function buildPlan(query) {
  const alias = 'شاهزاده روم';
  const fa = {
    id: 42,
    qid: 'Q20110524',
    kind: 'animation',
    is_animation: true,
    title_fa: 'شاهزاده روم',
    title_en: 'Shahzade Rom',
    alias,
    script: 'fa',
    year: 2015,
    norm_fa: normalizeFa(alias),
    compact_fa: compactFa(alias),
    skeleton_fa: skeletonFa(alias)
  };
  const latin = {
    ...fa,
    alias: 'Shahzade Rom',
    script: 'latin',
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

test('resolved title line appears only when the recognized title differs or input is Finglish', () => {
  const work = { id: 42, title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', year: 2015, kind: 'animation' };
  assert.equal(formatResolvedTitleNotification('شاهزاده روم', { resolvedWork: work }), null);
  assert.equal(
    formatResolvedTitleNotification('انیمیشن شاهزاده روم', { resolvedWork: work }),
    'عنوان شناسایی شد: شاهزاده روم (۲۰۱۵)'
  );
  assert.equal(
    formatResolvedTitleNotification('shahzade rom', { resolvedWork: work }),
    'عنوان شناسایی شد: شاهزاده روم (۲۰۱۵)'
  );

  const summary = formatCrawlResultSummary({
    keyword: 'انیمیشن شاهزاده روم',
    chatsProcessed: 2,
    messagesStored: 3,
    displayLinksCount: 3,
    resolution: { resolvedWork: work }
  });
  assert.ok(summary.includes('عنوان شناسایی شد: شاهزاده روم (۲۰۱۵)'));
  assert.ok(summary.includes('پیام‌های مرتبط: 3'));

  const exactSummary = formatCrawlResultSummary({
    keyword: 'شاهزاده روم',
    chatsProcessed: 2,
    messagesStored: 0,
    displayLinksCount: 0,
    resolution: { resolvedWork: work }
  });
  assert.equal(exactSummary.includes('عنوان شناسایی شد'), false);
});

test('zero verified matches and ambiguous options use Persian UI without ZWNJ', () => {
  const work = { id: 42, title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', year: 2015 };
  const noMatch = formatNoVerifiedMatchesMessage({ resolvedWork: work });
  assert.match(noMatch, /عنوان «شاهزاده روم» شناسایی شد/);
  assert.equal(noMatch.includes('\u200c'), false);

  const options = [];
  for (let i = 1; i <= 7; i += 1) {
    options.push({ title_fa: `عنوان ${i}`, title_en: `Title ${i}`, year: 2000 + i, kind: i % 2 ? 'film' : 'series' });
  }
  const ambiguous = formatAmbiguousOptions(options);
  assert.match(ambiguous, /انتخاب کن/);
  assert.ok(ambiguous.includes('عنوان 1 (۲۰۰۱) — film'));
  assert.ok(ambiguous.includes('عنوان 5'));
  assert.equal(ambiguous.includes('عنوان 6'), false);
  assert.equal(ambiguous.includes('\u200c'), false);
});

test('channel pool selection targets animation tag first and orders by tag match count then participants, priority, scan recency, and peer id', async () => {
  const plan = buildPlan('انیمیشن شاهزاده روم');
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const queries = [];
  service.query = async (sql, params) => {
    queries.push({ sql, params });
    if (sql.includes('tags && $1::text[]')) {
      return [{
        peer_id: '12345',
        access_hash: '-999',
        kind: 'supergroup',
        title: 'Anime Channel',
        username: 'anime_channel',
        is_private: false,
        participants: 5000,
        tags: ['animation'],
        priority: 50005,
        last_scanned_at: null,
        last_message_id: null
      }];
    }
    return [];
  };
  const selected = await service.selectPoolChannels(plan, 8);
  assert.equal(selected.length, 1);
  assert.equal(selected[0].peer_id, '12345');
  assert.deepEqual(queries[0].params[0], ['animation', 'movies', 'series', 'downloads']);
  assert.match(queries[0].sql, /ORDER BY tag_match_count DESC, participants DESC NULLS LAST, priority DESC, last_scanned_at ASC NULLS FIRST, peer_id ASC/);
});

test('resolved search ranking orders groups and links by catalog score then date', async () => {
  const plan = buildPlan('شاهزاده روم');
  const service = Object.create(SearchService.prototype);
  service.searchPlans = new Map();
  service.channelRepo = {
    find: async () => [
      {
        id: 1, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/10',
        message_id: 10, date: new Date('2020-01-01T00:00:00Z'), text: 'دانلود شاهزاده رومه',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 2, channel: 'ch_a', channel_link: 'https://t.me/ch_a', message_link: 'https://t.me/ch_a/11',
        message_id: 11, date: new Date('2025-01-01T00:00:00Z'), text: 'دانلود شاهزاده روم',
        discovered_via_link: 'https://t.me/ch_a', discovered_from_channel: 'A'
      },
      {
        id: 3, channel: 'ch_b', channel_link: 'https://t.me/ch_b', message_link: 'https://t.me/ch_b/20',
        message_id: 20, date: new Date('2024-01-01T00:00:00Z'), text: 'دانلود شازده روم',
        discovered_via_link: 'https://t.me/ch_b', discovered_from_channel: 'B'
      }
    ]
  };
  const groups = await service.getMessageGroupsBySearchId(88, 'شاهزاده روم', plan);
  assert.equal(groups[0].title, 'A');
  assert.deepEqual(groups[0].messageLinks, [
    'https://t.me/ch_a/11',
    'https://t.me/ch_a/10'
  ]);
  assert.equal(groups[1].title, 'B');
  assert.deepEqual(groups[1].messageLinks, ['https://t.me/ch_b/20']);
});


test('learned alias evidence dedupes the same message and activates after two distinct messages', async () => {
  const plan = buildPlan('شاهزاده روم');
  const match = catalogMatchScore('دانلود شاهزاده رومه', plan);
  assert.equal(match.tier, 'skeleton');

  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const evidence = new Set();
  let evidenceCount = 0;
  service.query = async (sql, params) => {
    if (sql.includes('FROM media_alias')) return [];
    if (sql.includes('INSERT INTO learned_alias ')) {
      return [{ id: 7, evidence_count: evidenceCount, active: evidenceCount >= 2 }];
    }
    if (sql.includes('INSERT INTO learned_alias_evidence')) {
      const key = `${params[0]}:${params[1]}:${params[2]}`;
      if (evidence.has(key)) return [];
      evidence.add(key);
      return [{ id: evidence.size }];
    }
    if (sql.includes('UPDATE learned_alias')) {
      evidenceCount += 1;
      return [{ evidence_count: evidenceCount, active: evidenceCount >= 2 }];
    }
    return [];
  };

  assert.equal(await service.learnFromMatch(plan, match, { peerId: '123', messageId: 10, sourceChat: 'chan' }), true);
  assert.equal(evidenceCount, 1);
  assert.equal(await service.learnFromMatch(plan, match, { peerId: '123', messageId: 10, sourceChat: 'chan' }), false);
  assert.equal(evidenceCount, 1);
  assert.equal(await service.learnFromMatch(plan, match, { peerId: '123', messageId: 11, sourceChat: 'chan' }), true);
  assert.equal(evidenceCount, 2);
});
