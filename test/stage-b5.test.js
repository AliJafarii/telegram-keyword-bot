const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  hasExplicitTitleMarker,
  evaluateTitleSpecificity,
  passesTitleSpecificity
} = require('../src/catalog/title-specificity');
const {
  buildTrendingDictionary,
  aggregateTrendingMessagesWithStats
} = require('../src/search/trending');

test('explicit title marker accepts quoted titles in all supported delimiters', () => {
  for (const text of [
    'دانلود «زندگی»',
    'دانلود "زندگی"',
    "دانلود 'زندگی'",
    'دانلود “زندگی”',
    'دانلود (زندگی)',
    'دانلود «زندگي»'
  ]) {
    assert.equal(hasExplicitTitleMarker(text, 'زندگی', 1376), true, text);
  }
  assert.equal(hasExplicitTitleMarker('دانلود «عین شین قاف»', 'عین شین قاف', 2014), true);
});

test('explicit title marker accepts hashtags joined with underscores or concatenated', () => {
  for (const text of [
    '#زندگی',
    'دانلود #زندگی',
    '#عین_شین_قاف',
    '#عینشینقاف'
  ]) {
    const title = text.includes('عین') ? 'عین شین قاف' : 'زندگی';
    assert.equal(hasExplicitTitleMarker(text, title, 1376), true, text);
  }
  assert.equal(hasExplicitTitleMarker('#زندگیم', 'زندگی', 1376), false);
});

test('explicit title marker accepts a work year near the title in Persian or Latin digits', () => {
  assert.equal(hasExplicitTitleMarker('زندگی ۱۳۷۶', 'زندگی', 1376), true);
  assert.equal(hasExplicitTitleMarker('زندگی 1376', 'زندگی', 1376), true);
  assert.equal(hasExplicitTitleMarker('دانلود فیلم زندگی با کیفیت ۱۳۷۶', 'زندگی', 1376), true);
  assert.equal(hasExplicitTitleMarker('زندگی ۱۳۹۰', 'زندگی', 1376), false);
  assert.equal(hasExplicitTitleMarker('زندگی ۱۹۹۷', 'زندگی', 1376), false);
});

test('explicit title marker rejects a year more than 80 characters from the title', () => {
  const filler = 'ب'.repeat(100);
  assert.equal(hasExplicitTitleMarker(`زندگی ${filler} ۱۳۷۶`, 'زندگی', 1376), false);
  assert.equal(hasExplicitTitleMarker(`۱۳۷۶ ${filler} زندگی`, 'زندگی', 1376), false);
});

test('explicit title marker rejects plain occurrences without quote, hashtag, or matching year', () => {
  for (const text of ['زندگی', 'دانلود زندگی', 'فیلم زندگی با کیفیت', 'زندگی من', 'زندگی ۱۳۷۶']) {
    const year = text.includes('۱۳۷۶') ? 1390 : 1376;
    assert.equal(hasExplicitTitleMarker(text, 'زندگی', year), false, text);
  }
  assert.equal(hasExplicitTitleMarker('', 'زندگی', 1376), false);
});

test('generic titles require both media cue and explicit marker while non-generic titles are unchanged', () => {
  const work = { title_fa: 'زندگی', release_year: 1376 };
  assert.equal(passesTitleSpecificity(work, 'دانلود زندگی'), false);
  assert.deepEqual(evaluateTitleSpecificity(work, 'دانلود زندگی'), {
    generic: true,
    mediaCue: true,
    explicitMarker: false,
    passes: false,
    rejectionReason: 'marker'
  });
  assert.equal(evaluateTitleSpecificity(work, 'زندگی').rejectionReason, 'guard');
  assert.equal(passesTitleSpecificity(work, 'دانلود «زندگی»'), true);
  assert.equal(passesTitleSpecificity(work, 'زندگی ۱۳۷۶'), true);
  assert.equal(passesTitleSpecificity({ title_fa: 'عین شین قاف', release_year: 2014 }, 'عین شین قاف'), true);
});

test('trending marker rejections are counted separately and ambiguous works require their own year', () => {
  const dictionary = buildTrendingDictionary([
    { id: '1', title_fa: 'زندگی', release_year: 1376, kind: 'film' },
    { id: '2', title_fa: 'زندگی', release_year: 1390, kind: 'film' }
  ]);
  const now = Date.parse('2026-12-21T12:00:00.000Z');
  const { aggregates, stats } = aggregateTrendingMessagesWithStats(dictionary, [
    { channelKey: 'c1', messageId: 1, text: 'زندگی', dateMs: now - 1000 },
    { channelKey: 'c1', messageId: 2, text: 'فیلم «زندگی»', dateMs: now - 2000 },
    { channelKey: 'c1', messageId: 3, text: 'فیلم زندگی ۱۳۷۶', dateMs: now - 3000 }
  ], { now });
  assert.equal(stats.guardRejected, 2);
  assert.equal(stats.markerRejected, 1);
  assert.equal(aggregates.length, 1);
  assert.equal(aggregates[0].workId, '1');
  assert.equal(aggregates[0].ambiguousTitle, true);
  assert.equal(aggregates[0].mentionCount, 2);
});
