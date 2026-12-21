const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  WIKIPEDIA_USER_AGENT,
  WIKIPEDIA_MAX_REQUESTS,
  fetchWikipediaCandidate,
  resolveTitleFromWikipedia,
  isMediaWikipediaCategories,
  isSimilarWikipediaTitle,
  looksLikeWikipediaTitle
} = require('../src/catalog/wikipedia-fallback');
const { buildCatalogSearchPlan } = require('../src/search/catalog-search-plan');

function jsonResponse(body, status = 200) {
  return {
    ok: status >= 200 && status < 300,
    status,
    async json() { return body; }
  };
}

function acceptedFetch(calls) {
  return async (url, init) => {
    calls.push({ url, init });
    const parsed = new URL(url);
    if (parsed.searchParams.get('list') === 'search') {
      return jsonResponse({
        query: { search: [{ title: 'شاهزاده روم' }, { title: 'عنوان دیگر' }] }
      });
    }
    assert.equal(parsed.searchParams.get('action'), 'query');
    assert.equal(parsed.searchParams.get('titles'), 'شاهزاده روم');
    assert.match(parsed.searchParams.get('prop'), /pageprops/);
    assert.match(parsed.searchParams.get('prop'), /categories/);
    assert.equal(parsed.searchParams.get('ppprop'), 'wikibase_item');
    assert.equal(parsed.searchParams.get('cllimit'), '20');
    return jsonResponse({
      query: {
        redirects: [{ title: 'شاهزاده روم قدیم' }],
        pages: {
          1: {
            title: 'شاهزاده روم',
            pageprops: { wikibase_item: 'Q20110524' },
            categories: [
              { title: 'رده:فیلم‌های ۲۰۱۵' },
              { title: 'رده:انیمیشن‌های ایرانی' }
            ]
          }
        }
      }
    });
  };
}

test('Wikipedia fallback accepts a similar media candidate with kind and year', async () => {
  const calls = [];
  const candidate = await fetchWikipediaCandidate('انیمیشن شاهزاده روم', {
    fetch: acceptedFetch(calls),
    userAgent: 'B2Test/1.0'
  });
  assert.ok(candidate);
  assert.equal(candidate.title, 'شاهزاده روم');
  assert.equal(candidate.qid, 'Q20110524');
  assert.equal(candidate.kind, 'animation');
  assert.equal(candidate.isAnimation, true);
  assert.equal(candidate.year, 2015);
  assert.equal(candidate.redirects.length, 1);
  assert.equal(calls.length, 2);
  assert.ok(calls.length <= WIKIPEDIA_MAX_REQUESTS);
  const first = new URL(calls[0].url);
  assert.equal(first.origin + first.pathname, 'https://fa.wikipedia.org/w/api.php');
  assert.equal(first.searchParams.get('list'), 'search');
  assert.equal(first.searchParams.get('srsearch'), 'شاهزاده روم');
  assert.equal(first.searchParams.get('srnamespace'), '0');
  assert.equal(first.searchParams.get('srlimit'), '5');
  assert.equal(calls[0].init.headers['User-Agent'], 'B2Test/1.0');
  assert.equal(WIKIPEDIA_USER_AGENT.length > 10, true);
});

test('Wikipedia fallback rejects non-media and dissimilar candidates', async () => {
  const calls = [];
  const fetchImpl = async (url) => {
    calls.push(url);
    if (new URL(url).searchParams.get('list') === 'search') {
      return jsonResponse({ query: { search: [{ title: 'شاهزاده روم' }] } });
    }
    return jsonResponse({
      query: {
        pages: {
          1: {
            title: 'شاهزاده روم',
            pageprops: {},
            categories: [{ title: 'رده:شعر فارسی' }]
          }
        }
      }
    });
  };
  assert.equal(await fetchWikipediaCandidate('شاهزاده روم', { fetch: fetchImpl }), null);
  assert.equal(calls.length, 2);

  let distantCalls = 0;
  const distant = await fetchWikipediaCandidate('شاهزاده روم', {
    fetch: async () => {
      distantCalls += 1;
      return jsonResponse({ query: { search: [{ title: 'چیز کاملا بی‌ربط' }] } });
    }
  });
  assert.equal(distant, null);
  assert.equal(distantCalls, 1);
  assert.equal(await fetchWikipediaCandidate('https://t.me/channel', { fetch: async () => { throw new Error('should not fetch'); } }), null);
  assert.equal(isMediaWikipediaCategories(['رده:شعر']), false);
  assert.equal(isMediaWikipediaCategories(['رده:فیلم‌های ۲۰۱۵']), true);
  assert.equal(isSimilarWikipediaTitle('شاهزاده روم', 'شاهزاده روم'), true);
  assert.equal(looksLikeWikipediaTitle('دانلود'), false);
});

test('Wikipedia resolution inserts media_work and low-trust aliases without overwriting existing titles', async () => {
  const calls = [];
  const queries = [];
  const dataSource = {
    isInitialized: true,
    async query(sql, params = []) {
      queries.push({ sql, params });
      if (sql.includes('FROM media_work w')) return [];
      if (sql.includes('FROM media_alias a')) return [];
      if (sql.includes('INSERT INTO media_work')) {
        return [{
          id: 77,
          qid: 'Q20110524',
          kind: 'animation',
          is_animation: true,
          title_fa: 'شاهزاده روم',
          title_en: null,
          year: 2015
        }];
      }
      return [];
    }
  };
  const result = await resolveTitleFromWikipedia('انیمیشن شاهزاده رومه', {
    dataSource,
    fetch: acceptedFetch(calls),
    surfaceForm: 'شاهزاده رومه'
  });
  assert.ok(result);
  assert.equal(result.status, 'resolved');
  assert.equal(result.work.id, 77);
  assert.equal(result.work.title_fa, 'شاهزاده روم');
  const inserts = queries.filter((entry) => entry.sql.includes('INSERT INTO media_alias'));
  assert.ok(inserts.length >= 2);
  const aliasTexts = inserts.map((entry) => entry.params[1]);
  assert.ok(aliasTexts.includes('شاهزاده روم'));
  assert.ok(aliasTexts.includes('شاهزاده رومه'));
  for (const insert of inserts) {
    assert.match(insert.sql, /'wikipedia-search'/);
    assert.equal(insert.params[9], 6);
  }
  assert.ok(queries.some((entry) => entry.sql.includes('INSERT INTO media_external_id')
    && entry.params[0] === 'Q20110524'));
});

test('Wikipedia resolution accepts a verified Wikidata QID with non-media categories and two requests', async () => {
  const calls = [];
  const queries = [];
  const dataSource = {
    isInitialized: true,
    async query(sql, params = []) {
      queries.push({ sql, params });
      if (sql.includes('FROM media_external_id e')) {
        assert.equal(params[0], 'Q20110524');
        assert.ok(params[1].includes('film'));
        return [{ kind: 'film', is_animation: false, release_year: 2012 }];
      }
      if (sql.includes('FROM media_work w')) {
        return [{
          id: 88,
          qid: 'Q20110524',
          kind: 'film',
          is_animation: false,
          title_fa: 'شاهزاده روم',
          title_en: null,
          year: 2012
        }];
      }
      if (sql.includes('FROM media_alias a')) return [];
      return [];
    }
  };
  const fetchImpl = async (url) => {
    calls.push(url);
    const parsed = new URL(url);
    if (parsed.searchParams.get('list') === 'search') {
      return jsonResponse({ query: { search: [{ title: 'شاهزاده روم' }] } });
    }
    return jsonResponse({
      query: {
        pages: {
          1: {
            title: 'شاهزاده روم',
            pageprops: { wikibase_item: 'Q20110524' },
            categories: [{ title: 'رده:شعر فارسی' }],
            redirects: [{ title: 'شاهزاده روم (فیلم)' }]
          }
        }
      }
    });
  };
  const result = await resolveTitleFromWikipedia('شاهزاده روم', {
    dataSource,
    fetch: fetchImpl
  });
  assert.ok(result);
  assert.equal(result.status, 'resolved');
  assert.equal(result.work.id, 88);
  assert.equal(result.work.kind, 'film');
  assert.equal(result.work.is_animation, false);
  assert.equal(result.work.year, 2012);
  assert.equal(calls.length, 2);
  assert.ok(queries.some((entry) => entry.sql.includes('FROM media_external_id e')
    && entry.sql.includes("e.source = 'wikidata'")
    && entry.params[0] === 'Q20110524'));
  const aliasInserts = queries.filter((entry) => entry.sql.includes('INSERT INTO media_alias'));
  assert.ok(aliasInserts.some((entry) => entry.params[1] === 'شاهزاده روم (فیلم)'));
});

test('negative Wikipedia lookups are cached and do not repeat resolver or fetch calls', async () => {
  const store = new Map();
  const dataSource = {
    isInitialized: true,
    async query(sql, params = []) {
      if (sql.includes('SELECT query_key, work_id, status, plan') && sql.includes('FROM search_resolution_cache')) {
        const row = store.get(params[0]);
        if (!row || row.expires_at <= params[2]) return [];
        return [row];
      }
      if (sql.includes('UPDATE search_resolution_cache') && sql.includes('hit_count = hit_count + 1')) {
        return [];
      }
      if (sql.includes('INSERT INTO search_resolution_cache')) {
        store.set(params[0], {
          query_key: params[0],
          work_id: params[1],
          status: params[2],
          plan: JSON.parse(params[3]),
          hints: JSON.parse(params[4]),
          policy_version: params[5],
          hit_count: 0,
          expires_at: params[7]
        });
        return [];
      }
      return [];
    }
  };
  let resolveCalls = 0;
  let fetchCalls = 0;
  const now = new Date('2026-01-01T00:00:00Z');
  const fetchImpl = async (url) => {
    fetchCalls += 1;
    if (new URL(url).searchParams.get('list') === 'search') {
      return jsonResponse({ query: { search: [{ title: 'چیز ناموجود عجیب' }] } });
    }
    return jsonResponse({
      query: { pages: { 1: { title: 'چیز ناموجود عجیب', pageprops: {}, categories: [{ title: 'رده:مکان‌ها' }] } } }
    });
  };
  const options = {
    dataSource,
    fetch: fetchImpl,
    now,
    resolve: async () => {
      resolveCalls += 1;
      return {
        status: 'unresolved', work: null, matchedAlias: null, alternatives: [],
        hints: { core: 'چیز ناموجود عجیب', intentTokens: [] },
        searchedCore: 'چیز ناموجود عجیب',
        score: { total: 0, stage: 'none', exactNorm: false, exactCompact: false, editDistance: null, maxEditDistance: 0, trigram: null, skeletonEqual: false, skeletonRetained: 0, hintBoost: 0, coreLength: 0 }
      };
    }
  };

  const first = await buildCatalogSearchPlan('دانلود چیز ناموجود عجیب', options);
  assert.equal(first.status, 'unresolved');
  assert.equal(resolveCalls, 1);
  assert.equal(fetchCalls, 2);
  assert.equal(store.size, 1);
  const cachedRow = Array.from(store.values())[0];
  assert.equal(cachedRow.status, 'unresolved');
  assert.equal(cachedRow.plan.status, 'unresolved');
  const ttlDays = Math.round((cachedRow.expires_at - now.getTime()) / (24 * 60 * 60 * 1000));
  assert.equal(ttlDays, 3);

  const second = await buildCatalogSearchPlan('دانلود چیز ناموجود عجیب', options);
  assert.equal(second.status, 'unresolved');
  assert.equal(resolveCalls, 1);
  assert.equal(fetchCalls, 2);
});
