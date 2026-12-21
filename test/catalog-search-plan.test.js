const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  resolveTitleFromCandidates
} = require('../src/catalog/title-resolver');
const {
  normalizeFa,
  compactFa,
  compactLatin,
  skeletonFa,
  normalizeLatin
} = require('../src/search/persian-text');
const {
  buildCatalogSearchPlanFromResolution,
  buildUnresolvedCatalogSearchPlan,
  catalogMatchScore
} = require('../src/search/catalog-search-plan');
const { extractInviteLinksFromText } = require('../src/catalog/channel-candidates');

const WORK_ID = 42;

function faRow(overrides = {}) {
  const alias = overrides.alias ?? 'شاهزاده روم';
  return {
    id: WORK_ID,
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
    skeleton_fa: skeletonFa(alias),
    ...overrides
  };
}

function latinRow(overrides = {}) {
  const alias = overrides.alias ?? 'Shahzade Rom';
  return {
    id: WORK_ID,
    qid: 'Q20110524',
    kind: 'animation',
    is_animation: true,
    title_fa: 'شاهزاده روم',
    title_en: 'Shahzade Rom',
    alias,
    script: 'latin',
    year: 2015,
    latin_norm: normalizeLatin(alias),
    latin_compact: compactLatin(alias),
    latin_skeleton: require('../src/search/persian-text').skeletonLatin(alias),
    ...overrides
  };
}

const FIXTURES = [faRow(), latinRow()];
const ALIASES = [
  { text: 'شاهزاده روم', lang: 'fa', source: 'wikidata-label', trust: 100, active: true },
  { text: 'Shahzade Rom', lang: 'en', source: 'wikidata-label', trust: 100, active: true },
  { text: 'شازده روم', lang: 'fa', source: 'wikidata-label', trust: 90, active: true },
  { text: 'Shahzade Rom', lang: 'fa-Latn', source: 'translit', trust: 90, active: true },
  { text: 'Shahzadeh rome', lang: 'fa-Latn', source: 'translit', trust: 80, active: true }
];

function planFor(query) {
  const resolution = resolveTitleFromCandidates(query, FIXTURES);
  return buildCatalogSearchPlanFromResolution(query, resolution, ALIASES, [[query]]);
}

test('seven شاهزاده روم spellings resolve to the same work id and display plan', () => {
  const spellings = [
    'شاهزاده روم',
    'انیمیشن شاهزاده روم',
    'شاهزاده‌روم',
    'شاهزادروم',
    'شاهزاده رومه',
    'shahzade rom',
    'shahzadeh rome'
  ];
  for (const query of spellings) {
    const plan = planFor(query);
    assert.equal(plan.status, 'resolved', query);
    assert.equal(plan.resolvedWork.id, WORK_ID, query);
    assert.equal(plan.displayTitle, 'شاهزاده روم', query);
    assert.ok(plan.seedQueries.includes('شاهزاده روم'), query);
    if (query === 'شاهزاده روم') {
      assert.ok(plan.seedQueries.some((seed) => seed.includes('#')), query);
    }
    assert.ok(plan.seedQueries.length <= 6, query);
    assert.ok(plan.matchTerms.length > 0 && plan.matchTerms.length <= 20, query);
    const canonical = plan.matchTerms.find((term) => term.canonical);
    assert.equal(canonical.text, 'شاهزاده روم', query);
    assert.equal(canonical.norm, normalizeFa('شاهزاده روم'), query);
    assert.equal(canonical.compact, compactFa('شاهزاده روم'), query);
    assert.equal(canonical.skeleton, skeletonFa('شاهزاده روم'), query);
    assert.equal(canonical.latinSkeleton, require('../src/search/persian-text').skeletonLatin('شاهزاده روم'), query);
    assert.equal(plan.seedQueries.some((seed) => seed === skeletonFa('شاهزاده روم')), false, query);
  }
});

test('unrelated query stays unresolved and keeps a literal seed query', () => {
  const resolution = resolveTitleFromCandidates('گیت هاب', FIXTURES);
  const plan = buildCatalogSearchPlanFromResolution('گیت هاب', resolution, ALIASES, [['گیت', 'هاب']]);
  assert.equal(plan.status, 'unresolved');
  assert.equal(plan.resolvedWork, null);
  assert.deepEqual(plan.seedQueries, ['گیت هاب']);
  assert.ok(plan.matchTerms.some((term) => term.text === 'گیت'));
  const fallback = buildUnresolvedCatalogSearchPlan('گیت هاب', [['گیت', 'هاب']]);
  assert.deepEqual(fallback.seedQueries, ['گیت هاب']);
});

test('catalog match score accepts whole phrases and guards skeletons and intent-only text', () => {
  const plan = planFor('انیمیشن شاهزاده روم');

  assert.equal(catalogMatchScore('دانلود انیمیشن شاهزاده روم با کیفیت', plan).score, 100);
  assert.equal(catalogMatchScore('دانلود شاهزاده‌روم', plan).score, 100);
  assert.equal(catalogMatchScore('دانلود #شاهزاده_روم', plan).score, 100);
  const wiki = catalogMatchScore('دانلود شازده روم', plan);
  assert.equal(wiki.score, 90);
  assert.equal(wiki.tier, 'wiki_alias');
  const wikiLatin = catalogMatchScore('دانلود Shahzade Rom 2015', plan);
  assert.equal(wikiLatin.score, 90);
  assert.equal(wikiLatin.wikiAlias, true);
  const latin = catalogMatchScore('دانلود Shahzadeh rome 2015', plan);
  assert.equal(latin.score, 80);
  assert.equal(latin.latinAlias, true);
  const skeleton = catalogMatchScore('دانلود شاهزاده رومه', plan);
  assert.equal(skeleton.score, 70);
  assert.equal(skeleton.tier, 'skeleton');
  assert.equal(skeleton.skeleton, true);

  assert.equal(catalogMatchScore('دانلود انیمیشن', plan).score, 0);
  assert.equal(catalogMatchScore('شاهزاده', plan).score, 0);
  assert.equal(catalogMatchScore('گلادیاتور شاهزاده x روم', plan).score, 0);
  assert.equal(catalogMatchScore('شاهزاده بروم', plan).score, 0);
});

test('invite link extraction canonicalizes t.me/+, joinchat and tg:// forms', () => {
  const text = 'join https://t.me/+AbC_123 and t.me/joinchat/QwEr-9. also tg://join?invite=Zx9';
  assert.deepEqual(extractInviteLinksFromText(text), [
    'https://t.me/+AbC_123',
    'https://t.me/+QwEr-9',
    'https://t.me/+Zx9'
  ]);
  assert.deepEqual(extractInviteLinksFromText('no links here'), []);
});

test('novel alias learning extracts a new surface with confidence threshold and skips known aliases', () => {
  const { findNovelAliasCandidate } = require('../src/search/catalog-search-plan');
  const plan = planFor('شاهزاده روم');
  const known = catalogMatchScore('دانلود شاهزاده روم', plan);
  assert.equal(findNovelAliasCandidate(plan, known), null);

  const variantScore = catalogMatchScore('دانلود شاهزاده رومه', plan);
  const candidate = findNovelAliasCandidate(plan, variantScore);
  assert.ok(candidate);
  assert.equal(candidate.text, 'شاهزاده رومه');
  assert.ok(candidate.similarity >= 0.8);

  const unrelated = findNovelAliasCandidate(plan, {
    score: 70,
    tier: 'skeleton',
    canonical: false,
    wikiAlias: false,
    latinAlias: false,
    skeleton: true,
    retainedLetters: 5,
    matchedText: 'چیز کاملا متفاوت',
    matchedTermText: 'شاهزاده روم',
    matchedSource: 'canonical',
    matchedNorm: 'شاهزاده روم',
    similarity: 0.1
  });
  assert.equal(unrelated, null);
});
