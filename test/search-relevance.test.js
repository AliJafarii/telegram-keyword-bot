const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');

const { SearchService } = require('../src/search/search.service');
const { BotService } = require('../src/bot/bot.service');

function makeSearchService(configOverrides = {}) {
  const instance = Object.create(SearchService.prototype);
  const configValues = {
    crawlFuzzyEnabled: true,
    crawlFuzzyMinTermLength: 4,
    crawlFuzzyMaxDistance: 1,
    crawlFuzzyEmojiWildcard: true,
    ...configOverrides
  };
  instance.config = { get: (key) => configValues[key] };
  instance.logger = { warn() {}, log() {}, error() {} };
  return instance;
}

const KEYWORD = 'انیمیشن شاهزاده روم';

test('exact Persian phrase matches and scores 100 with contiguous ordered tokens', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms(KEYWORD);
  assert.equal(service.messageContainsKeyword(KEYWORD, terms), true);
  assert.equal(service.messageContainsAnyKeyword(KEYWORD, service.buildKeywordTermSets(KEYWORD)), true);
  assert.equal(service.scoreMessageKeyword(KEYWORD, terms), 100);
  for (const text of [`دانلود ${KEYWORD}`, `${KEYWORD} دانلود`]) {
    assert.equal(service.messageContainsKeyword(text, terms), true);
    assert.equal(service.messageContainsAnyKeyword(text, service.buildKeywordTermSets(KEYWORD)), true);
  }
});

test('wrong title is rejected instead of matching fuzzy or partial terms', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms(KEYWORD);
  const termSets = service.buildKeywordTermSets(KEYWORD);
  assert.equal(service.messageContainsKeyword('انیمیشن شاهزاده مصر', terms), false);
  assert.equal(service.messageContainsAnyKeyword('دانلود انیمیشن شاهزاده مصر با کیفیت عالی', termSets), false);
  const lookalike = 'دانلود انیمیشن شاهزاده بروم Mononoke';
  assert.equal(service.messageContainsKeyword(lookalike, terms), false);
  assert.equal(service.messageContainsAnyKeyword(lookalike, termSets), false);
});

test('unrelated post with بروم tokens does not match روم by substring', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms(KEYWORD);
  const text = 'دانلود انیمیشن شاهزاده بروم بروم';
  assert.equal(service.messageContainsKeyword(text, terms), false);
  assert.equal(service.scoreMessageKeyword(text, terms), 0);
  assert.equal(service.messageContainsAnyKeyword(text, service.buildKeywordTermSets(KEYWORD)), false);
});

test('Princess Mononoke post matches its own phrase and not the Iranian title', () => {
  const service = makeSearchService();
  const mononokeKeyword = 'انیمیشن Princess Mononoke';
  const mononokeText = 'دانلود انیمیشن Princess Mononoke با کیفیت عالی';
  assert.equal(service.messageContainsKeyword(mononokeText, service.splitKeywordTerms(mononokeKeyword)), true);
  assert.equal(service.messageContainsKeyword(mononokeText, service.splitKeywordTerms(KEYWORD)), false);
  assert.equal(service.messageContainsAnyKeyword(mononokeText, service.buildKeywordTermSets(KEYWORD)), false);
});

test('emoji wildcard requires real keyword evidence and rejects emoji-only quotes', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms(KEYWORD);
  assert.equal(service.messageContainsKeyword('دانلود فیلم «🎬✨»', terms), false);
  assert.equal(service.scoreMessageKeyword('دانلود فیلم «🎬✨»', terms), 0);

  const decorated = `دانلود فیلم «${KEYWORD} 🎬✨»`;
  assert.equal(service.messageContainsKeyword(decorated, terms), true);
});

test('emoji helper evaluates only cleaned quoted fragments and respects its gate', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms(KEYWORD);
  assert.equal(service.containsEmojiObfuscatedKeyword('دانلود فیلم «🎬✨»', terms), false);

  const embedded = 'دانلود فیلم «انیمیشن‌شاهزاده‌روم🎬»';
  assert.equal(service.containsEmojiObfuscatedKeyword(embedded, terms), true);
  assert.equal(service.scoreMessageKeyword(embedded, terms), 50);

  const disabled = makeSearchService({ crawlFuzzyEmojiWildcard: false });
  assert.equal(disabled.containsEmojiObfuscatedKeyword(embedded, disabled.splitKeywordTerms(KEYWORD)), false);
});

test('joined phrase cannot bypass token evidence', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms('دانلود فیلم');
  assert.equal(service.messageContainsKeyword('دانلودفیلم', terms), false);
  assert.equal(service.messageContainsKeyword('دانلود فیلم', terms), true);
});

test('multi-term keyword does not silently fall back to a single core term', () => {
  const service = makeSearchService();
  const termSets = service.buildKeywordTermSets('فیلم شاهزاده');
  assert.equal(service.messageContainsAnyKeyword('شاهزاده', termSets), false);
  assert.equal(service.messageContainsAnyKeyword('فیلم شاهزاده', termSets), true);
});

test('all terms must fit in one inclusive 8-token window', () => {
  const service = makeSearchService();
  const terms = service.splitKeywordTerms('شاهزاده روم');
  const inside = 'شاهزاده a b c d e f روم';
  const outside = 'شاهزاده a b c d e f g روم';
  assert.equal(service.scoreMessageKeyword(inside, terms), 70);
  assert.equal(service.messageContainsKeyword(outside, terms), false);
  assert.equal(service.messageContainsKeyword('شاهزاده روم', terms), true);
  assert.equal(service.scoreMessageKeyword('شاهزاده روم', terms), 100);
});

test('token matcher supports prefix, nonprefix contains, fuzzy scores, and explicit max 0', () => {
  const service = makeSearchService();
  assert.equal(service.scoreMessageKeyword('دانلود', service.splitKeywordTerms('دانلود')), 30);
  assert.equal(service.messageContainsKeyword('دانلودها', service.splitKeywordTerms('دانلود')), true);
  assert.equal(service.messageContainsKeyword('برنامه انیمیشنها', service.splitKeywordTerms('انیمیشن')), true);
  assert.equal(service.messageContainsKeyword('دانلودانیمیشن شاهزاده روم', service.splitKeywordTerms(KEYWORD)), true);
  assert.equal(service.scoreMessageKeyword('دانلودانیمیشن شاهزاده روم', service.splitKeywordTerms(KEYWORD)), 70);
  assert.equal(service.messageContainsKeyword('انیمیشن شاهزاده رومی', service.splitKeywordTerms(KEYWORD)), true);
  assert.equal(service.scoreMessageKeyword('دانلود شاهزاذه', service.splitKeywordTerms('دانلود شاهزاده')), 50);
  assert.equal(service.messageContainsKeyword('دانلود شاهزاذه', service.splitKeywordTerms('دانلود شاهزاده')), true);

  const strict = makeSearchService({ crawlFuzzyEnabled: false });
  assert.equal(strict.messageContainsKeyword('دانلود شاهزاذه', strict.splitKeywordTerms('دانلود شاهزاده')), false);
  const zeroMax = makeSearchService({ crawlFuzzyMaxDistance: 0 });
  assert.equal(zeroMax.messageContainsKeyword('دانلود شاهزاذه', zeroMax.splitKeywordTerms('دانلود شاهزاده')), false);
});

test('stored rows are ranked by text score, date, message id, stable id, then grouped by best row', async () => {
  const service = makeSearchService();
  const rows = [
    {
      id: 1, channel: 'low_chan', channel_link: 'https://t.me/low_chan', message_link: 'https://t.me/low_chan/400',
      message_id: 400, date: new Date('2025-01-01T00:00:00Z'), text: 'کاملاً نامرتبط', discovered_via_link: 'https://t.me/low_chan', discovered_from_channel: 'Low'
    },
    {
      id: 2, channel: 'best_chan', channel_link: 'https://t.me/best_chan', message_link: 'https://t.me/best_chan/300',
      message_id: 300, date: new Date('2019-01-01T00:00:00Z'), text: 'متن قدیمی بدون کلیدواژه', discovered_via_link: 'https://t.me/best_chan', discovered_from_channel: 'Best'
    },
    {
      id: 3, channel: 'best_chan', channel_link: 'https://t.me/best_chan', message_link: 'https://t.me/best_chan/100',
      message_id: 100, date: new Date('2020-01-01T00:00:00Z'), text: 'دانلود انیمیشن شاهزاده x y z روم با کیفیت عالی', discovered_via_link: 'https://t.me/best_chan', discovered_from_channel: 'Best'
    },
    {
      id: 4, channel: 'best_chan', channel_link: 'https://t.me/best_chan', message_link: 'https://t.me/best_chan/200',
      message_id: 200, date: new Date('2021-01-01T00:00:00Z'), text: KEYWORD, discovered_via_link: 'https://t.me/best_chan', discovered_from_channel: 'Best'
    },
    {
      id: 5, channel: 'tie_old_chan', channel_link: 'https://t.me/tie_old_chan', message_link: 'https://t.me/tie_old_chan/500',
      message_id: 500, date: new Date('2024-01-01T00:00:00Z'), text: 'نامرتبط', discovered_via_link: 'https://t.me/tie_old_chan', discovered_from_channel: 'TieOld'
    },
    {
      id: 6, channel: 'tie_new_chan', channel_link: 'https://t.me/tie_new_chan', message_link: 'https://t.me/tie_new_chan/500',
      message_id: 500, date: new Date('2024-01-01T00:00:00Z'), text: 'نامرتبط', discovered_via_link: 'https://t.me/tie_new_chan', discovered_from_channel: 'TieNew'
    },
    {
      id: 7, channel: 'promo_bot', channel_type: 'bot', channel_link: 'https://t.me/promo_bot', message_link: 'https://t.me/promo_bot/999',
      message_id: 999, date: new Date('2030-01-01T00:00:00Z'), text: KEYWORD, discovered_via_link: 'https://t.me/promo_bot', discovered_from_channel: 'PromoBot'
    }
  ];
  service.channelRepo = {
    find: async (options) => {
      assert.equal(options.where.search_id, 77);
      return rows;
    }
  };

  const groups = await service.getMessageGroupsBySearchId(77, KEYWORD);
  assert.equal(groups[0].title, 'Best');
  assert.deepEqual(groups[0].messageLinks, [
    'https://t.me/best_chan/200',
    'https://t.me/best_chan/100',
    'https://t.me/best_chan/300'
  ]);
  assert.equal(groups[1].title, 'Low');
  assert.equal(groups[2].title, 'TieOld');
  assert.equal(groups[3].title, 'TieNew');
  assert.equal(groups.length, 4);
});

test('sendPage hides promo links, counts actual groups, validates stored posts without reordering, and passes keyword', async () => {
  const service = Object.create(BotService.prototype);
  const sent = [];
  const calls = [];
  service.config = { get: (key) => (key === 'linksPageSize' ? 2 : undefined) };
  service.logger = { warn() {}, log() {}, error() {} };
  service.maxMessageLen = 4000;
  service.inMemoryResults = new Map();
  service.inMemoryTtlMs = 1000;
  service.searchRepo = {
    findOne: async () => ({ id: 9, keyword: KEYWORD, results_links: '[]' })
  };
  service.redisStore = { getClientLinks: async () => [] };
  service.searchService = {
    getSearchLinksBySearchId: async () => [],
    getMessageGroupsBySearchId: async (searchId, keyword) => {
      calls.push({ searchId, keyword });
      return [
        {
          uid: 'promobot', title: 'Promo', inviteLink: 'https://t.me/promobot?start=promo',
          messageLinks: ['https://t.me/promobot?start=promo', 'https://t.me/promobot']
        },
        {
          uid: 'newschannelbot', title: 'Bot Suffix Channel', inviteLink: 'https://t.me/newschannelbot',
          messageLinks: ['https://t.me/newschannelbot/120', 'https://t.me/bad?start=x', 'https://t.me/newschannelbot/321']
        },
        {
          uid: 'normal', title: 'Normal Channel', inviteLink: 'https://t.me/joinchat/Invite123',
          messageLinks: ['https://t.me/normal/7?thread=2']
        }
      ];
    }
  };
  service.bot = {
    telegram: {
      sendMessage: async (chatId, text, opts) => { sent.push({ chatId, text, opts }); },
      editMessageText: async () => { throw new Error('should not edit'); }
    }
  };

  await service.sendPage('9', 'links', 0, 55);
  assert.deepEqual(calls, [{ searchId: 9, keyword: KEYWORD }]);
  assert.equal(sent.length, 1);
  const text = sent[0].text;
  assert.equal(text.includes('promobot'), false);
  assert.equal(text.includes('start='), false);
  assert.equal(text.includes('Invite Link: https://t.me/newschannelbot'), false);
  assert.equal(text.includes('Invite Link: '), true);
  assert.equal(text.includes('Invite Link: https://t.me/joinchat/Invite123'), true);
  const first = text.indexOf('https://t.me/newschannelbot/120');
  const second = text.indexOf('https://t.me/newschannelbot/321');
  assert.ok(first >= 0 && second > first, 'stored post links keep their order');
  assert.equal(text.includes('https://t.me/normal/7?thread=2'), true);
  assert.equal(sent[0].opts.reply_markup.inline_keyboard[0][0].callback_data, 'nop');
  assert.equal(sent[0].opts.reply_markup.inline_keyboard[0][1].callback_data, 'nop');
});

test('sendPage falls back to cached raw links when persisted groups are all filtered', async () => {
  const service = Object.create(BotService.prototype);
  const sent = [];
  service.config = { get: (key) => (key === 'linksPageSize' ? 2 : undefined) };
  service.logger = { warn() {}, log() {}, error() {} };
  service.maxMessageLen = 4000;
  service.inMemoryResults = new Map([['9', {
    links: [
      'https://t.me/promobot',
      'https://t.me/promobot?start=promo',
      'https://t.me/meaningful_chan/42?thread=7',
      'https://t.me/meaningful_chan/43'
    ],
    createdAt: Date.now()
  }]]);
  service.inMemoryTtlMs = 1000;
  service.searchRepo = {
    findOne: async () => ({ id: 9, keyword: KEYWORD, results_links: '[]' })
  };
  service.redisStore = { getClientLinks: async () => [] };
  service.searchService = {
    getSearchLinksBySearchId: async () => [],
    getMessageGroupsBySearchId: async () => [
      {
        uid: 'promobot', title: 'Promo', inviteLink: 'https://t.me/promobot',
        messageLinks: ['https://t.me/promobot', 'https://t.me/promobot?start=promo']
      }
    ]
  };
  service.bot = {
    telegram: {
      sendMessage: async (chatId, text, opts) => { sent.push({ chatId, text, opts }); },
      editMessageText: async () => { throw new Error('should not edit'); }
    }
  };

  await service.sendPage('9', 'links', 0, 55);
  assert.equal(sent.length, 1);
  const text = sent[0].text;
  assert.equal(text.includes('promobot'), false);
  assert.equal(text.includes('start='), false);
  assert.equal(text.includes('https://t.me/meaningful_chan/42?thread=7'), true);
  assert.equal(text.includes('https://t.me/meaningful_chan/43'), true);
});
