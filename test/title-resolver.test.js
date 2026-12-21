const assert = require('node:assert/strict');
const test = require('node:test');

const {
  resolveTitle,
  resolveTitleFromCandidates,
  levenshtein,
  trigramSimilarity
} = require('../dist/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  skeletonFa,
  normalizeLatin,
  compactLatin,
  skeletonLatin
} = require('../dist/search/persian-text');

const QID = 'Q20110524';

function faRow(overrides = {}) {
  const alias = overrides.alias ?? 'شاهزاده روم';
  return {
    qid: QID,
    kind: 'animation',
    title_fa: 'شاهزاده روم',
    title_en: 'Shahzade Rom',
    alias,
    script: 'fa',
    year: 2015,
    season: null,
    episode: null,
    norm_fa: normalizeFa(alias),
    compact_fa: compactFa(alias),
    skeleton_fa: skeletonFa(alias),
    ...overrides
  };
}

function latinRow(alias = 'Shahzade Rom', overrides = {}) {
  return {
    qid: QID,
    kind: 'animation',
    title_fa: 'شاهزاده روم',
    title_en: 'Shahzade Rom',
    alias,
    script: 'latin',
    year: 2015,
    season: null,
    episode: null,
    latin_norm: normalizeLatin(alias),
    latin_compact: compactLatin(alias),
    latin_skeleton: skeletonLatin(alias),
    ...overrides
  };
}

const FIXTURES = [faRow(), latinRow()];

test('exact normalized match works on full input and stripped core', () => {
  const full = resolveTitleFromCandidates('شاهزاده روم', FIXTURES);
  assert.equal(full.status, 'resolved');
  assert.equal(full.work.qid, QID);
  assert.equal(full.matchedAlias, 'شاهزاده روم');
  assert.equal(full.score.stage, 'exact_full');
  assert.equal(full.score.total, 1);
  assert.equal(full.searchedCore, 'شاهزاده روم');

  const withIntent = resolveTitleFromCandidates('انیمیشن شاهزاده روم', FIXTURES);
  assert.equal(withIntent.status, 'resolved');
  assert.equal(withIntent.work.qid, QID);
  assert.equal(withIntent.score.stage, 'exact_core');
  assert.deepEqual(withIntent.hints.intentTokens, ['انیمیشن']);
  assert.equal(withIntent.searchedCore, 'شاهزاده روم');
});

test('fuzzy resolution respects distance and skeleton guards for Persian spellings', () => {
  for (const input of ['شاهزادروم', 'شاهزاده رومه']) {
    const result = resolveTitleFromCandidates(input, FIXTURES);
    assert.equal(result.status, 'resolved', input);
    assert.equal(result.work.qid, QID, input);
    assert.equal(result.score.stage, 'fuzzy', input);
    assert.equal(result.score.skeletonEqual, true, input);
    assert.ok(result.score.skeletonRetained >= 5, input);
    assert.ok(result.score.editDistance <= 1, input);
    assert.equal(result.score.maxEditDistance, 1, input);
  }
});

test('Latin/Finglish spellings resolve through latin compact and latin skeleton', () => {
  for (const input of ['shahzade rom', 'shahzadeh rome', 'shahzade room']) {
    const result = resolveTitleFromCandidates(input, FIXTURES);
    assert.equal(result.status, 'resolved', input);
    assert.equal(result.work.qid, QID, input);
    assert.ok(
      result.score.skeletonEqual
      || result.score.stage === 'exact_core'
      || result.score.stage === 'exact_full'
      || result.score.stage === 'compact',
      input
    );
  }
  const long = resolveTitleFromCandidates('shahzadeh rome', FIXTURES);
  assert.equal(long.score.stage, 'fuzzy');
  assert.equal(long.score.maxEditDistance, 2);
  assert.equal(long.score.editDistance, 2);
});

test('short cores are never fuzzy auto-resolved', () => {
  const result = resolveTitleFromCandidates('ساری', [{ ...faRow({ alias: 'سارا', title_fa: 'سارا', norm_fa: normalizeFa('سارا'), compact_fa: compactFa('سارا'), skeleton_fa: skeletonFa('سارا') }) }]);
  assert.equal(result.status, 'unresolved');
  assert.equal(result.work, null);
  assert.equal(result.score.stage, 'none');
});

test('clear exact match is not overridden by conflicting year hints', () => {
  const rows = [
    faRow({ qid: 'Q1', alias: 'شاهزاده روم', title_fa: 'شاهزاده روم', year: 2015 }),
    faRow({ qid: 'Q2', alias: 'شاهزاده روم ۲', title_fa: 'شاهزاده روم ۲', year: 2020 })
  ];
  const result = resolveTitleFromCandidates('شاهزاده روم 2020', rows);
  assert.equal(result.status, 'resolved');
  assert.equal(result.work.qid, 'Q1');
  assert.equal(result.score.stage, 'exact_core');
  assert.equal(result.hints.year, 2020);
});

test('equal candidates become ambiguous with at most five alternative summaries', () => {
  const rows = [];
  for (let i = 0; i < 7; i++) {
    rows.push(faRow({
      qid: `Q${i + 1}`,
      alias: 'شاهزاده روم',
      title_fa: 'شاهزاده روم',
      kind: i % 2 ? 'series' : 'animation',
      year: 2000 + i
    }));
  }
  const result = resolveTitleFromCandidates('شاهزاده روم', rows);
  assert.equal(result.status, 'ambiguous');
  assert.equal(result.work, null);
  assert.equal(result.alternatives.length, 5);
  assert.deepEqual(Object.keys(result.alternatives[0]).sort(), ['kind', 'title_en', 'title_fa', 'year']);
});

test('kind and year hints break ties without changing clear matches', () => {
  const rows = [
    faRow({ qid: 'Q1', alias: 'شاهزاده روم', title_fa: 'شاهزاده روم', kind: 'movie', year: 1990 }),
    faRow({ qid: 'Q2', alias: 'شاهزاده روم', title_fa: 'شاهزاده روم', kind: 'series', year: 2020 })
  ];
  const result = resolveTitleFromCandidates('سریال شاهزاده روم 2020', rows);
  assert.equal(result.status, 'resolved');
  assert.equal(result.work.qid, 'Q2');
  assert.ok(result.score.hintBoost > 0);
});

test('pure edit distance and trigram helpers are deterministic', () => {
  assert.equal(levenshtein('شاهزادهروم', 'شاهزادروم'), 1);
  assert.equal(levenshtein('abcd', 'abcd'), 0);
  assert.equal(trigramSimilarity('abcdef', 'abcdef'), 1);
  assert.ok(trigramSimilarity('abcdef', 'abcdeg') > 0);
  assert.ok(trigramSimilarity('abcdef', 'abcdef') > trigramSimilarity('abcdef', 'zzzzzz'));
});

test('DB-backed resolver test is opt-in and skips without CATALOG_TEST_DB=1', { skip: process.env.CATALOG_TEST_DB !== '1' }, async (t) => {
  const { createCatalogDataSource } = require('../dist/database/catalog-data-source');
  const dataSource = createCatalogDataSource();
  const isConnectionFailure = (error) => {
    if (!error || typeof error !== 'object') return false;
    if (Array.isArray(error.errors) && error.errors.some(isConnectionFailure)) return true;
    if (isConnectionFailure(error.cause)) return true;
    const code = error.code;
    if (typeof code !== 'string') return false;
    if (['ECONNREFUSED', 'ENOTFOUND', 'ETIMEDOUT', 'ECONNRESET', 'EAI_AGAIN', 'EHOSTUNREACH', 'ENETUNREACH'].includes(code)) return true;
    return code === '57P03' || code.startsWith('08');
  };

  try {
    try {
      await dataSource.initialize();
    } catch (error) {
      if (!isConnectionFailure(error)) throw error;
      t.skip(`catalog DB unreachable: ${error.message}`);
      return;
    }

    const catalog = await dataSource.query('SELECT id FROM media_work LIMIT 1');
    if (!catalog.length) {
      t.skip('catalog media_work is empty');
      return;
    }

    const target = await dataSource.query('SELECT id FROM media_work WHERE qid = $1 LIMIT 1', [QID]);
    assert.ok(target.length > 0, `target ${QID} missing from non-empty media_work catalog`);

    const queries = [
      'انیمیشن شاهزاده روم',
      'شاهزاده روم',
      'شاهزادروم',
      'شاهزاده رومه',
      'shahzade rom',
      'anime shahzade room',
      'shahzadeh rome'
    ];
    for (const query of queries) {
      const result = await resolveTitle(query, { dataSource });
      assert.equal(result.status, 'resolved', query);
      assert.equal(result.work && result.work.qid, QID, query);
    }
    assert.equal(dataSource.isInitialized, true);
  } finally {
    if (dataSource.isInitialized) await dataSource.destroy();
  }
});
