const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  buildTrendingDictionary,
  aggregateTrendingMessagesWithStats
} = require('../src/search/trending');

const NOW = Date.parse('2026-12-21T12:00:00.000Z');

function run(dictionary, texts) {
  return aggregateTrendingMessagesWithStats(dictionary, texts.map((text, index) => ({
    channelKey: 'c1',
    messageId: index + 1,
    text,
    dateMs: NOW - (index + 1) * 1000,
    messageLink: `https://t.me/c1/${index + 1}`
  })), { now: NOW });
}

test('trending rejects prose title occurrence without an explicit announcement', () => {
  const dictionary = buildTrendingDictionary([
    { id: '4335', title_fa: 'ایرانی', title_en: 'Iranian', release_year: 2014, kind: 'film' }
  ]);
  const { aggregates, stats } = run(dictionary, ['فیلم ایرانی']);
  assert.equal(aggregates.length, 0);
  assert.equal(stats.trendUnannouncedRejected, 1);
  assert.equal(stats.guardRejected, 0);
  assert.equal(stats.markerRejected, 0);
});

test('trending accepts a title occurrence announced with the release year', () => {
  const dictionary = buildTrendingDictionary([
    { id: '4335', title_fa: 'ایرانی', title_en: 'Iranian', release_year: 2014, kind: 'film' }
  ]);
  const { aggregates, stats } = run(dictionary, ['فیلم ایرانی (2014)']);
  assert.equal(aggregates.length, 1);
  assert.equal(aggregates[0].workId, '4335');
  assert.equal(aggregates[0].mentionCount, 1);
  assert.equal(stats.trendUnannouncedRejected, 0);
});

test('trending rejects bare generic single-token genre hashtags', () => {
  const dictionary = buildTrendingDictionary([
    { id: '1901', title_fa: 'عاشقانه', release_year: 1995, kind: 'film' }
  ]);
  const { aggregates, stats } = run(dictionary, ['فیلم #عاشقانه']);
  assert.equal(aggregates.length, 0);
  assert.equal(stats.trendUnannouncedRejected, 1);
  assert.equal(stats.guardRejected, 0);
  assert.equal(stats.markerRejected, 0);
});

test('trending does not treat a quoted generic hashtag as a title quote', () => {
  const dictionary = buildTrendingDictionary([
    { id: '1901', title_fa: 'عاشقانه', release_year: 1995, kind: 'film' }
  ]);
  const { aggregates, stats } = run(dictionary, ['فیلم «#عاشقانه»']);
  assert.equal(aggregates.length, 0);
  assert.equal(stats.trendUnannouncedRejected, 1);

  const accepted = run(dictionary, ['فیلم «عاشقانه»']);
  assert.equal(accepted.aggregates.length, 1);
  assert.equal(accepted.stats.trendUnannouncedRejected, 0);
});

test('trending accepts a multi-token title announced with its year or underscore hashtag', () => {
  const dictionary = buildTrendingDictionary([
    { id: '3810', title_fa: 'عین شین قاف', release_year: 2014, kind: 'film' }
  ]);
  const withYear = run(dictionary, ['فیلم عین شین قاف 2014']);
  assert.equal(withYear.aggregates.length, 1);
  assert.equal(withYear.aggregates[0].workId, '3810');
  assert.equal(withYear.stats.trendUnannouncedRejected, 0);

  const withHashtag = run(dictionary, ['#عین_شین_قاف']);
  assert.equal(withHashtag.aggregates.length, 1);
  assert.equal(withHashtag.aggregates[0].workId, '3810');
  assert.equal(withHashtag.stats.trendUnannouncedRejected, 0);

  const plain = run(dictionary, ['فیلم عین شین قاف']);
  assert.equal(plain.aggregates.length, 0);
  assert.equal(plain.stats.trendUnannouncedRejected, 1);
});
