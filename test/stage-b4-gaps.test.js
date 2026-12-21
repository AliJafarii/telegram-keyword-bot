const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const {
  isGenericTitle,
  hasMediaCue,
  CURATED_PERSIAN_TITLE_WORDS
} = require('../src/catalog/title-specificity');
const {
  buildTrendingDictionary,
  aggregateTrendingMessagesWithStats
} = require('../src/search/trending');
const { buildTrendingSnapshot } = require('../src/search/trending-builder');

const NOW = Date.parse('2026-12-21T12:00:00.000Z');

test('curated common Persian words mark one or two token titles generic additively', () => {
  const curated = [
    'زندگی', 'دو', 'عشق', 'خانه', 'راه', 'آب', 'آتش', 'جنگ',
    'دریا', 'ماه', 'خورشید', 'شب', 'روز', 'پدر', 'مادر', 'دوست',
    'دل', 'خون', 'مرگ', 'مرد', 'زن', 'بچه', 'شهر', 'روستا',
    'سفر', 'بازی', 'داستان', 'راز', 'رویا', 'انتظار', 'جدایی',
    'غم', 'شادی', 'ترس', 'امید', 'آرزو', 'تنهایی', 'سکوت', 'اشک', 'لبخند'
  ];
  assert.ok(curated.length >= 40);
  for (const word of curated) {
    assert.equal(CURATED_PERSIAN_TITLE_WORDS.has(word) || CURATED_PERSIAN_TITLE_WORDS.has(word.replace(/آ/g, 'ا')), true, word);
    assert.equal(isGenericTitle(word), true, word);
  }
  for (const title of ['خانه ای', 'سفر دور', 'جدایی سخت', 'زندگی من']) {
    assert.equal(isGenericTitle(title), true, title);
  }
  for (const title of ['بچه زرنگ', 'عشق ابدی']) {
    assert.equal(isGenericTitle(title), false, title);
  }
  assert.equal(isGenericTitle('زندگی در تهران'), false);
});

test('curated rule preserves known proper titles and existing frequency classifier', () => {
  for (const title of ['مرد عنکبوتی', 'شاهزاده روم', 'پدر خوانده', 'عین شین قاف', 'گلادیاتور', 'پرویز خان']) {
    assert.equal(isGenericTitle(title), false, title);
  }
  for (const title of ['انتخاب', 'آنها', 'غیر منتظره', 'عاشقانه']) {
    assert.equal(isGenericTitle(title), true, title);
  }
});

test('media cues require full token or contiguous phrase boundaries', () => {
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
  for (const text of [
    'زندگی',
    'زندگی ۱۹۹۷',
    'فیلمبرداری زندگی',
    'دانلودی زندگی',
    'کیفیتی زندگی',
    'به کارگردانیها زندگی'
  ]) {
    assert.equal(hasMediaCue(text, 1376), false, text);
  }
});

test('trending reports dropped generic works and collapsed generic work rows', () => {
  const dictionary = buildTrendingDictionary([
    { id: '1', title_fa: 'زندگی', release_year: 1376, kind: 'film' },
    { id: '2', title_fa: 'زندگي', release_year: 1376, kind: 'tv_series' },
    { id: '3', title_fa: 'دریا', release_year: 1376, kind: 'film' },
    { id: '4', title_fa: 'شاهزاده روم', release_year: 2015, kind: 'film' },
    { id: '5', title_fa: 'شاهزاده روم', release_year: 2015, kind: 'film' }
  ]);
  const { aggregates, stats } = aggregateTrendingMessagesWithStats(dictionary, [
    {
      channelKey: 'chan_a', messageId: 1, text: 'دانلود «زندگی»', dateMs: NOW - 1000,
      messageLink: 'https://t.me/chan_a/1'
    },
    {
      channelKey: 'chan_a', messageId: 2, text: 'دریا', dateMs: NOW - 2000,
      messageLink: 'https://t.me/chan_a/2'
    },
    {
      channelKey: 'chan_b', messageId: 3, text: 'دانلود «شاهزاده روم»', dateMs: NOW - 3000,
      messageLink: 'https://t.me/chan_b/3'
    }
  ], { now: NOW, maxSampleLinks: 5 });

  assert.equal(stats.droppedGenericWorks, 1);
  assert.equal(stats.collapsedWorks, 2);
  assert.equal(stats.collapsedGenericWorks, 1);
  assert.equal(stats.ambiguousTitles, 2);
  const life = aggregates.find((item) => item.workId === '1');
  const sea = aggregates.find((item) => item.workId === '3');
  const rom = aggregates.find((item) => item.workId === '4');
  assert.ok(life);
  assert.equal(life.ambiguousTitle, true);
  assert.equal(sea, undefined);
  assert.ok(rom);
  assert.equal(rom.ambiguousTitle, true);
});

test('trending builder returns generic drop and collapse metrics', async () => {
  const queries = [];
  const channels = [{
    peer_id: '2001', access_hash: '-2001', kind: 'channel', title: 'Movies',
    username: 'movies_channel', participants: 1000, tags: ['movies'], priority: 10
  }];
  const query = async (sql, params = []) => {
    queries.push({ sql, params });
    if (sql.includes('FROM media_work')) {
      return [
        { id: 1, title_fa: 'زندگی', title_en: null, release_year: 1376, kind: 'film' },
        { id: 2, title_fa: 'زندگي', title_en: null, release_year: 1376, kind: 'tv_series' },
        { id: 3, title_fa: 'عاشقانه', title_en: null, release_year: 1995, kind: 'film' },
        { id: 4, title_fa: 'عین شین قاف', title_en: null, release_year: 2014, kind: 'film' },
        { id: 5, title_fa: 'عین شین قاف', title_en: null, release_year: 2014, kind: 'film' }
      ];
    }
    if (sql.includes('FROM channel_pool')) return channels.slice(0, Number(params[1]));
    return [];
  };
  const invoke = async () => ({
    messages: [
      { id: 1, date: 1797854400, message: 'دانلود «زندگی»' },
      { id: 2, date: 1797854460, message: 'فیلم #عاشقانه' },
      { id: 3, date: 1797854520, message: 'دانلود «عین شین قاف»' }
    ]
  });
  const result = await buildTrendingSnapshot({
    query,
    invoke,
    mode: 'general',
    now: NOW,
    budgetMs: 75000
  });
  assert.equal(result.titlesFound, 2);
  assert.equal(result.droppedGenericWorks, 1);
  assert.equal(result.collapsedWorks, 2);
  assert.equal(result.collapsedGenericWorks, 1);
  assert.equal(result.collapsedTitles, 2);
  assert.equal(result.trendUnannouncedRejected, 1);
  const persist = queries.find((item) => item.sql.includes('INSERT INTO trending_work'));
  assert.ok(persist);
  const rows = JSON.parse(persist.params[1]);
  assert.equal(rows.length, 2);
});
