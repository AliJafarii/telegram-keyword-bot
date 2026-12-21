const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { resolveTitleFromCandidates } = require('../src/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  skeletonFa,
  compactLatin,
  normalizeLatin,
  skeletonLatin
} = require('../src/search/persian-text');
const {
  buildCatalogSearchPlanFromResolution,
  buildCatalogSearchPlan
} = require('../src/search/catalog-search-plan');
const {
  ChannelPoolService,
  mostDistinctiveTitleWord,
  buildPoolScanSeeds,
  DEFAULT_CHANNEL_POOL_MAX_CHANNELS,
  DEFAULT_CHANNEL_POOL_REQUEST_LIMIT
} = require('../src/search/channel-pool.service');
const {
  resolutionQueryKey,
  cacheTtlMsForStatus,
  RESOLUTION_CACHE_TTL_RESOLVED_MS,
  RESOLUTION_CACHE_TTL_UNRESOLVED_MS
} = require('../src/catalog/resolution-cache');
const {
  decideIncrementalCache,
  INCREMENTAL_CACHE_MIN_MATCHES,
  INCREMENTAL_CACHE_MAX_AGE_MS,
  INCREMENTAL_POOL_MAX_CHANNELS,
  INCREMENTAL_POOL_MAX_REQUESTS
} = require('../src/search/incremental-search');
const { formatCrawlResultSummary } = require('../src/bot/result-text');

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
    { text: 'Shahzade Rom', lang: 'en', source: 'wikidata-label', trust: 100, active: true }
  ];
  const resolution = resolveTitleFromCandidates(query, [fa, latin]);
  return buildCatalogSearchPlanFromResolution(query, resolution, aliases, [[query]]);
}

test('recall fix picks one distinctive broad word and scans max two seeds', () => {
  assert.equal(mostDistinctiveTitleWord('شاهزاده روم'), 'شاهزاده');
  assert.equal(mostDistinctiveTitleWord('The Lord of the Rings'), 'rings');
  assert.equal(mostDistinctiveTitleWord('شاهزاده'), 'شاهزاده');
  const resolved = buildPlan('انیمیشن شاهزاده روم');
  assert.deepEqual(buildPoolScanSeeds(resolved), ['شاهزاده روم', 'شاهزاده']);
  const single = resolveTitleFromCandidates('پاندورا', [{
    id: 5, qid: 'Q5', kind: 'film', title_fa: 'پاندورا', alias: 'پاندورا',
    script: 'fa', year: 2009,
    norm_fa: normalizeFa('پاندورا'), compact_fa: compactFa('پاندورا'), skeleton_fa: skeletonFa('پاندورا')
  }]);
  const singlePlan = buildCatalogSearchPlanFromResolution('پاندورا', single, [], [['پاندورا']]);
  assert.deepEqual(buildPoolScanSeeds(singlePlan), ['پاندورا']);

  const unresolvedPlan = {
    original: 'شاهزاده گمشده', hints: { core: 'شاهزاده گمشده', intentTokens: [] },
    resolvedWork: null, status: 'unresolved', seedQueries: ['شاهزاده گمشده'],
    matchTerms: [], displayTitle: 'شاهزاده گمشده', alternatives: [], matchedAlias: null
  };
  assert.deepEqual(buildPoolScanSeeds(unresolvedPlan), ['شاهزاده گمشده', 'شاهزاده']);
});

test('channel pool diagnostics record raw candidates per channel and seed without loosening verification', async () => {
  const plan = buildPlan('شاهزاده روم');
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const updates = [];
  service.query = async (sql, params = []) => {
    if (sql.includes('UPDATE channel_pool')) updates.push(params);
    return [];
  };
  service.selectPoolChannels = async () => [{
    peer_id: '12345', access_hash: '-999', kind: 'channel',
    title: 'Anime Channel', username: 'anime_channel', is_private: false,
    participants: 5000, tags: ['animation'], priority: 50005,
    last_scanned_at: null, last_message_id: null
  }];
  const queries = [];
  const result = await service.discoverForPlan(plan, {
    searchId: 1,
    searchRef: '1',
    maxChannels: 1,
    maxRequests: 4,
    maxVerified: 30,
    invoke: async (request, label) => {
      if (label !== 'channel_pool_search') return { fullChat: { about: '' } };
      queries.push(request.q);
      if (request.q === 'شاهزاده') {
        return { messages: [{ id: 10, date: 1700000000, message: 'شاهزاده در جستجو', entities: [] }] };
      }
      return { messages: [] };
    }
  });
  assert.deepEqual(queries, ['شاهزاده روم', 'شاهزاده']);
  assert.equal(result.matches.length, 0);
  assert.equal(result.verifiedMatches, 0);
  assert.equal(result.diagnostics.length, 2);
  assert.deepEqual(result.diagnostics.map((diag) => ({
    seed: diag.seed, rawCandidates: diag.rawCandidates, verifiedMatches: diag.verifiedMatches
  })), [
    { seed: 'شاهزاده روم', rawCandidates: 0, verifiedMatches: 0 },
    { seed: 'شاهزاده', rawCandidates: 1, verifiedMatches: 0 }
  ]);
  assert.equal(updates.length, 1);
});

test('channel pool defaults to selecting 12 channels and keeps request constant compatible', async () => {
  assert.equal(DEFAULT_CHANNEL_POOL_MAX_CHANNELS, 12);
  assert.equal(DEFAULT_CHANNEL_POOL_REQUEST_LIMIT, 18);
  const plan = buildPlan('انیمیشن شاهزاده روم');
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const limits = [];
  const queries = [];
  service.query = async (sql, params) => {
    queries.push(sql);
    if (sql.includes('tags && $1::text[]')) limits.push(Number(params[1]));
    return [];
  };
  await service.selectPoolChannels(plan);
  assert.deepEqual(limits, [12]);
  assert.match(queries[0], /SELECT peer_id, access_hash, kind, title, username, is_private, participants, tags, last_scanned_at, last_message_id, priority,/);
  assert.match(queries[0], /WHERE matched_tag\.tag = ANY\(\$1::text\[\]\)\) AS tag_match_count/);
  assert.doesNotMatch(queries[0], /\* 1000000/);
  assert.doesNotMatch(queries[0], /AS priority/);
  assert.match(queries[0], /ORDER BY tag_match_count DESC, participants DESC NULLS LAST, priority DESC, last_scanned_at ASC NULLS FIRST, peer_id ASC LIMIT \$2/);
  assert.match(queries[1], /ORDER BY participants DESC NULLS LAST, priority DESC, last_scanned_at ASC NULLS FIRST, peer_id ASC LIMIT \$1/);
});

test('resolution cache keys stripped normalized cores with 30/3 day expiry', () => {
  assert.equal(resolutionQueryKey('دانلود انیمیشن شاهزاده‌روم'), normalizeFa('شاهزاده روم'));
  assert.equal(cacheTtlMsForStatus('resolved'), RESOLUTION_CACHE_TTL_RESOLVED_MS);
  assert.equal(cacheTtlMsForStatus('ambiguous'), RESOLUTION_CACHE_TTL_RESOLVED_MS);
  assert.equal(cacheTtlMsForStatus('unresolved'), RESOLUTION_CACHE_TTL_UNRESOLVED_MS);
  const days = (ms) => ms / (24 * 60 * 60 * 1000);
  assert.equal(days(RESOLUTION_CACHE_TTL_RESOLVED_MS), 30);
  assert.equal(days(RESOLUTION_CACHE_TTL_UNRESOLVED_MS), 3);
});

test('cached resolution skips resolver and Wikipedia but rebuilds aliases fresh from DB', async () => {
  let resolveCalls = 0;
  let fetchCalls = 0;
  let hitBumped = false;
  const now = new Date('2026-01-01T00:00:00Z');
  const dataSource = {
    isInitialized: true,
    async query(sql) {
      if (sql.includes('FROM search_resolution_cache') && sql.includes('SELECT query_key')) {
        return [{
          query_key: normalizeFa('شاهزاده روم'),
          work_id: 42,
          status: 'resolved',
          plan: {
            seeds: ['شاهزاده روم', 'شاهزاده', 'شاهزاده روم 2015'],
            displayTitle: 'شاهزاده روم',
            workId: 42,
            status: 'resolved',
            matchedAlias: 'شاهزاده روم'
          },
          hints: { core: 'شاهزاده روم', intentTokens: [] },
          policy_version: 1,
          hit_count: 2,
          expires_at: new Date(now.getTime() + 1000000)
        }];
      }
      if (sql.includes('UPDATE search_resolution_cache') && sql.includes('hit_count = hit_count + 1')) {
        hitBumped = true;
        return [];
      }
      if (sql.includes('FROM media_work')) {
        return [{
          id: 42, qid: 'Q20110524', kind: 'animation', is_animation: true,
          title_fa: 'شاهزاده روم', title_en: 'Shahzade Rom', year: 2015, release_year: 2015
        }];
      }
      if (sql.includes('FROM media_alias')) {
        return [
          { text: 'شاهزاده روم', lang: 'fa', source: 'wikidata-label', trust: 100, active: true },
          { text: 'شازده روم تازه', lang: 'fa', source: 'wiki-redirect', trust: 80, active: true }
        ];
      }
      if (sql.includes('FROM learned_alias')) return [];
      return [];
    }
  };
  const plan = await buildCatalogSearchPlan('انیمیشن شاهزاده روم', {
    dataSource,
    now,
    resolve: async () => { resolveCalls += 1; throw new Error('resolver should not be called'); },
    fetch: async () => { fetchCalls += 1; throw new Error('wikipedia should not be called'); }
  });
  assert.equal(resolveCalls, 0);
  assert.equal(fetchCalls, 0);
  assert.equal(hitBumped, true);
  assert.equal(plan.status, 'resolved');
  assert.equal(plan.resolvedWork.id, 42);
  assert.deepEqual(plan.seedQueries, ['شاهزاده روم', 'شاهزاده', 'شاهزاده روم 2015']);
  assert.ok(plan.matchTerms.some((term) => term.text === 'شازده روم تازه'));
});

test('incremental decision requires enough fresh verified matches', () => {
  const now = Date.parse('2026-01-01T12:00:00Z');
  const make = (index, ageMs, score = 100) => ({
    workId: 42,
    catalogScore: score,
    scannedAt: now - ageMs,
    channel: 'ch',
    messageId: index,
    messageLink: `https://t.me/ch/${index}`
  });
  assert.equal(INCREMENTAL_CACHE_MIN_MATCHES, 10);
  assert.equal(INCREMENTAL_POOL_MAX_CHANNELS, 4);
  assert.equal(INCREMENTAL_POOL_MAX_REQUESTS, 8);
  assert.equal(INCREMENTAL_CACHE_MAX_AGE_MS, 6 * 60 * 60 * 1000);

  const fresh = Array.from({ length: 10 }, (_, i) => make(i, 60 * 60 * 1000));
  const hit = decideIncrementalCache(fresh, { now, workId: 42 });
  assert.equal(hit.useCache, true);
  assert.equal(hit.reason, 'fresh');
  assert.equal(hit.freshCount, 10);

  const stale = Array.from({ length: 10 }, (_, i) => make(i, 7 * 60 * 60 * 1000));
  const staleDecision = decideIncrementalCache(stale, { now, workId: 42 });
  assert.equal(staleDecision.useCache, false);
  assert.equal(staleDecision.reason, 'stale');
  assert.equal(staleDecision.freshCount, 0);

  const mixed = [...Array.from({ length: 9 }, (_, i) => make(i, 60 * 1000)),
    make(99, 8 * 60 * 60 * 1000)];
  const mixedDecision = decideIncrementalCache(mixed, { now, workId: 42 });
  assert.equal(mixedDecision.useCache, false);
  assert.equal(mixedDecision.reason, 'stale');

  const insufficient = decideIncrementalCache(fresh.slice(0, 9), { now, workId: 42 });
  assert.equal(insufficient.useCache, false);
  assert.equal(insufficient.reason, 'insufficient');

  const wrongWork = decideIncrementalCache(fresh, { now, workId: 99 });
  assert.equal(wrongWork.useCache, false);
  assert.equal(wrongWork.reason, 'no-matches');

  const zeroScore = decideIncrementalCache(
    fresh.map((item) => ({ ...item, catalogScore: 0 })),
    { now, workId: 42 }
  );
  assert.equal(zeroScore.useCache, false);
  assert.equal(zeroScore.reason, 'no-matches');
});

test('learned aliases promote only with two distinct channel evidence rows', async () => {
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const calls = [];
  service.query = async (sql, params = []) => {
    calls.push({ sql, params });
    if (sql.includes('UPDATE learned_alias')) return [{ id: 1 }, { id: 2 }];
    return [];
  };
  assert.equal(await service.promoteLearnedAliases(), 2);
  assert.equal(calls.length, 1);
  assert.match(calls[0].sql, /UPDATE learned_alias la/);
  assert.match(calls[0].sql, /la\.evidence_count >= 2/);
  assert.match(calls[0].sql, /COUNT\(DISTINCT COALESCE\(e\.peer_id::text, e\.source_chat\)\)/);
  assert.match(calls[0].sql, /\) >= 2/);
});

test('verified search hits create inactive channel_pool rows and promote after distinct searches', async () => {
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const calls = [];
  service.query = async (sql, params = []) => {
    calls.push({ sql, params });
    if (sql.includes('INSERT INTO channel_pool')) return [{ peer_id: '555', hit_count: 1, active: false }];
    if (sql.includes('UPDATE channel_pool')) return [{ peer_id: '555' }];
    return [];
  };
  const recorded = await service.recordVerifiedChannelHit({
    peerId: '555',
    title: 'Anime Series',
    username: 'anime_series',
    kind: 'channel',
    searchId: 12,
    participants: 12000
  });
  assert.equal(recorded, true);
  const insert = calls[0];
  assert.match(insert.sql, /INSERT INTO channel_pool/);
  assert.match(insert.sql, /false, 1, \$9, 'search-hit'/);
  assert.match(insert.sql, /last_hit_search_id IS DISTINCT FROM EXCLUDED\.last_hit_search_id/);
  assert.ok(insert.params[6].includes('animation'));
  assert.equal(insert.params[8], '12');

  assert.equal(await service.promoteSearchHitChannels(), 1);
  const update = calls[1];
  assert.match(update.sql, /UPDATE channel_pool/);
  assert.match(update.sql, /active = false/);
  assert.match(update.sql, /discovered_from = 'search-hit'/);
  assert.match(update.sql, /hit_count >= 2/);
  assert.match(update.sql, /last_hit_search_id IS NOT NULL/);
});

test('result summary plainly distinguishes cached incremental results from a new crawl', () => {
  const base = {
    keyword: 'شاهزاده روم',
    chatsProcessed: 0,
    messagesStored: 12,
    displayLinksCount: 12
  };
  const cached = formatCrawlResultSummary({
    ...base,
    incrementalCacheUsed: true,
    cachedMatches: 10,
    refreshedMatches: 2
  });
  assert.match(cached, /نتایج از کش ذخیره‌شده: ۱۰ پیام؛ پیام‌های جدید بازبینی‌شده: ۲/);
  const fresh = formatCrawlResultSummary({ ...base, incrementalCacheUsed: false });
  assert.match(fresh, /منبع نتایج: جستجوی جدید/);
  const plain = formatCrawlResultSummary(base);
  assert.equal(plain.includes('منبع نتایج'), false);
});

test('incremental pool refresh uses per-work channel cursor instead of another title search global cursor', async () => {
  const plan = buildPlan('شاهزاده روم');
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const sqlCalls = [];
  service.query = async (sql, params = []) => {
    sqlCalls.push({ sql, params });
    if (sql.includes('FROM channel_pool_work_cursor') && sql.includes('SELECT last_message_id')) {
      return [{ last_message_id: '100' }];
    }
    return [];
  };
  service.selectPoolChannels = async () => [{
    peer_id: '12345', access_hash: '-999', kind: 'channel',
    title: 'Anime Channel', username: 'anime_channel', is_private: false,
    participants: 5000, tags: ['animation'], priority: 50005,
    last_scanned_at: new Date(), last_message_id: '999'
  }];
  const minIds = [];
  await service.discoverForPlan(plan, {
    searchId: 2,
    searchRef: '2',
    maxChannels: 1,
    maxRequests: 2,
    maxVerified: 30,
    refreshSinceLastMessage: true,
    invoke: async (request, label) => {
      if (label === 'channel_pool_search') minIds.push(request.minId);
      return { messages: [] };
    }
  });
  assert.deepEqual(minIds, [100, 100]);
  const globalUpdate = sqlCalls.find((call) => call.sql.includes('UPDATE channel_pool'));
  assert.ok(globalUpdate);
  assert.match(globalUpdate.sql, /GREATEST\(last_message_id, \$2::bigint\)/);
  const cursorUpsert = sqlCalls.find((call) => call.sql.includes('INSERT INTO channel_pool_work_cursor'));
  assert.ok(cursorUpsert);
  assert.deepEqual(cursorUpsert.params, [42, '12345', null]);
  assert.match(cursorUpsert.sql, /GREATEST\(channel_pool_work_cursor\.last_message_id, EXCLUDED\.last_message_id\)/);
});

test('cached incremental copies preserve original scanned_at freshness', () => {
  const { SearchService } = require('../src/search/search.service');
  const service = Object.create(SearchService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  const plan = buildPlan('شاهزاده روم');
  const scanned = new Date('2026-01-01T00:00:00Z');
  const input = service.cachedRowToStoreMatch({
    id: 1,
    channel: 'ch',
    channel_link: 'https://t.me/ch',
    channel_type: 'channel',
    message_id: 5,
    message_link: 'https://t.me/ch/5',
    date: new Date('2025-12-31T00:00:00Z'),
    text: 'دانلود شاهزاده روم',
    links: JSON.stringify([]),
    media_metadata: null,
    match_reason: 'keyword_hyperlink',
    work_id: 42,
    catalog_score: 100,
    catalog_tier: 'canonical',
    scanned_at: scanned
  }, {
    plan,
    keyword: 'شاهزاده روم',
    searchRef: '3',
    searchId: 3,
    workId: 42,
    scannedAt: Date.parse('2026-01-02T00:00:00Z')
  });
  assert.ok(input);
  assert.equal(input.scannedAt, scanned.getTime());
  assert.equal(input.workId, 42);
  assert.equal(input.catalogScore, 100);
});

test('verified channel hits dedupe replay A,B,A and ignore null against evidence threshold', async () => {
  const service = Object.create(ChannelPoolService.prototype);
  service.logger = { warn() {}, log() {}, error() {} };
  service.config = { get: () => undefined };
  const evidence = new Set();
  const pool = new Map();
  const sqls = [];
  const evidenceCount = (peerId) => {
    let count = 0;
    for (const key of evidence) if (key.startsWith(`${peerId}:`)) count += 1;
    return count;
  };
  service.query = async (sql, params = []) => {
    sqls.push({ sql, params });
    if (sql.includes('UPDATE channel_pool cp')) {
      for (const row of pool.values()) {
        if (
          !row.active
          && row.discovered_from === 'search-hit'
          && evidenceCount(row.peer_id) >= 2
          && row.hit_count >= 2
          && row.last_hit_search_id !== null
        ) {
          row.active = true;
        }
      }
      return [...pool.values()].filter((row) => row.active).map((row) => ({ peer_id: row.peer_id }));
    }
    if (sql.includes('INSERT INTO channel_pool_search_hit') && sql.includes('INSERT INTO channel_pool (')) {
      assert.match(sql, /ON CONFLICT \(peer_id, search_id\) DO NOTHING/);
      assert.match(sql, /INSERT INTO channel_pool_search_hit/);
      const peerId = params[0];
      const searchId = params[8];
      const added = searchId !== null && /^[1-9]\d*$/.test(String(searchId))
        && !evidence.has(`${peerId}:${searchId}`);
      if (added) evidence.add(`${peerId}:${searchId}`);
      const existing = pool.get(peerId);
      if (!existing) {
        const row = {
          peer_id: peerId,
          hit_count: 1,
          active: false,
          discovered_from: 'search-hit',
          last_hit_search_id: searchId
        };
        pool.set(peerId, row);
        return [{ peer_id: peerId, hit_count: 1, active: false }];
      }
      if (added && existing.last_hit_search_id !== searchId) existing.hit_count += 1;
      existing.hit_count = Math.max(existing.hit_count, evidenceCount(peerId));
      if (searchId !== null) existing.last_hit_search_id = searchId;
      return [{ peer_id: peerId, hit_count: existing.hit_count, active: existing.active }];
    }
    return [];
  };

  const record = (searchId) => service.recordVerifiedChannelHit({
    peerId: '555', title: 'Anime Series', username: 'anime_series', kind: 'channel', searchId
  });

  await record(101);
  await record(102);
  await record(101);
  assert.equal(evidence.size, 2);
  assert.equal(pool.get('555').hit_count, 2);

  const promoteSql = async () => {
    const before = sqls.length;
    await service.promoteSearchHitChannels();
    return sqls.slice(before).at(-1).sql;
  };
  const promotion = await promoteSql();
  assert.match(promotion, /FROM channel_pool_search_hit/);
  assert.match(promotion, /COUNT\(DISTINCT e\.search_id\)/);
  assert.match(promotion, />= 2/);
  assert.equal(pool.get('555').active, true);

  await record(null);
  assert.equal(evidence.size, 2);
  assert.equal(pool.get('555').hit_count, 2);

  await service.recordVerifiedChannelHit({ peerId: '777', title: 'Null Only', kind: 'channel', searchId: null });
  await service.promoteSearchHitChannels();
  assert.equal(evidenceCount('777'), 0);
  assert.equal(pool.get('777').active, false);
});
