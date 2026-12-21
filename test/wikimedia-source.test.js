const assert = require('node:assert/strict');
const test = require('node:test');

const {
  WikimediaSource,
  parseQidNumber,
  parseRetryAfter
} = require('../dist/catalog/wikimedia-source');

function jsonResponse(status, body, headers = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json', ...headers }
  });
}

function makeSource(fetchImpl, options = {}) {
  const sleeps = [];
  const source = new WikimediaSource({
    wdqsMinIntervalMs: 0,
    apiMinIntervalMs: 0,
    retryBaseMs: 10,
    maxRetries: 2,
    fetch: fetchImpl,
    sleep: async (ms) => {
      sleeps.push(ms);
    },
    now: () => 1_000_000,
    ...options
  });
  return { source, sleeps };
}

test('parseQidNumber parses bare and URI QIDs', () => {
  assert.equal(parseQidNumber('Q42'), 42);
  assert.equal(parseQidNumber('http://www.wikidata.org/entity/Q123'), 123);
  assert.equal(parseQidNumber('P12'), null);
  assert.equal(parseQidNumber('Qabc'), null);
});

test('parseRetryAfter supports seconds and HTTP dates', () => {
  const now = Date.parse('2026-01-01T00:00:00Z');
  assert.equal(parseRetryAfter('2', now), 2000);
  assert.equal(parseRetryAfter('1.5', now), 1500);
  assert.equal(
    parseRetryAfter('Thu, 01 Jan 2026 00:00:05 GMT', now),
    5000
  );
  assert.equal(parseRetryAfter(null, now), null);
  assert.equal(parseRetryAfter('not-a-date', now), null);
});

test('page sorts numeric QIDs, dedupes, filters since, and paginates', async () => {
  const calls = [];
  const bindings = [
    { item: { value: 'http://www.wikidata.org/entity/Q20' } },
    { item: { value: 'http://www.wikidata.org/entity/Q3' } },
    { item: { value: 'http://www.wikidata.org/entity/Q100' } },
    { item: { value: 'http://www.wikidata.org/entity/Q20' } },
    { item: { value: 'http://www.wikidata.org/entity/Q10' } },
    { item: { value: 'http://www.wikidata.org/entity/Q2' } },
    { item: { value: 'not-a-qid' } },
    { item: {} }
  ];
  const { source } = makeSource(async (url, init) => {
    calls.push({ url, init });
    return jsonResponse(200, { results: { bindings } });
  });

  const qids = await source.page('iran', 2, 2);
  assert.deepEqual(qids, ['Q3', 'Q10']);

  const smaller = await source.page('iran', 0, 3);
  assert.deepEqual(smaller, ['Q2', 'Q3', 'Q10']);

  const params = new URL(calls[0].url).searchParams;
  assert.equal(new URL(calls[0].url).origin + new URL(calls[0].url).pathname,
    'https://query.wikidata.org/sparql');
  assert.equal(params.get('format'), 'json');
  const iranQuery = params.get('query');
  assert.match(iranQuery, /^PREFIX wd: <http:\/\/www\.wikidata\.org\/entity\/>/);
  assert.match(iranQuery, /PREFIX wdt: <http:\/\/www\.wikidata\.org\/prop\/direct\/>/);
  assert.match(iranQuery, /PREFIX schema: <http:\/\/schema\.org\/>/);
  assert.match(iranQuery, /PREFIX xsd: <http:\/\/www\.w3\.org\/2001\/XMLSchema#>/);
  assert.match(iranQuery, /wdt:P495 wd:Q794/);
  assert.match(iranQuery, /FILTER\(\?n > 2\)/);
  assert.match(iranQuery, /LIMIT 2/);
  assert.match(iranQuery, /ORDER BY \?n/);
  assert.equal(calls[0].init.headers['User-Agent'].includes('TelegramKeywordBot'), true);
});

test('page fa scope query filters by Persian Wikipedia article', async () => {
  const calls = [];
  const { source } = makeSource(async (url) => {
    calls.push(url);
    return jsonResponse(200, {
      results: {
        bindings: [
          { item: { value: 'http://www.wikidata.org/entity/Q7' } },
          { item: { value: 'http://www.wikidata.org/entity/Q5' } }
        ]
      }
    });
  });

  assert.deepEqual(await source.page('fa', 0, 10), ['Q5', 'Q7']);
  const query = new URL(calls[0]).searchParams.get('query');
  assert.match(query, /^PREFIX wd: <http:\/\/www\.wikidata\.org\/entity\/>/);
  assert.match(query, /PREFIX wdt: <http:\/\/www\.wikidata\.org\/prop\/direct\/>/);
  assert.match(query, /PREFIX schema: <http:\/\/schema\.org\/>/);
  assert.match(query, /PREFIX xsd: <http:\/\/www\.w3\.org\/2001\/XMLSchema#>/);
  assert.match(query, /schema:about \?item/);
  assert.match(query, /FILTER\(STRSTARTS\(STR\(\?faArticle\), "https:\/\/fa\.wikipedia\.org\/"\)\)/);
  assert.doesNotMatch(query, /schema:isPartOf/);
  assert.doesNotMatch(query, /rdfs:label/);
  assert.doesNotMatch(query, /faLabel/);
  assert.doesNotMatch(query, /wdt:P495 wd:Q794/);
  assert.match(query, /LIMIT 10/);
});

test('page returns empty without fetching for zero or negative limit', async () => {
  let fetchCount = 0;
  const { source } = makeSource(async () => {
    fetchCount += 1;
    return jsonResponse(200, { results: { bindings: [] } });
  });

  assert.deepEqual(await source.page('iran', 0, 0), []);
  assert.deepEqual(await source.page('iran', 0, -5), []);
  assert.deepEqual(await source.page('iran', 0, Number.NaN), []);
  assert.equal(fetchCount, 0);
});

test('page clamps limit to 200 and since to non-negative integer', async () => {
  const calls = [];
  const { source } = makeSource(async (url) => {
    calls.push(url);
    return jsonResponse(200, { results: { bindings: [] } });
  });

  await source.page('iran', -10, 999);
  const query = new URL(calls[0]).searchParams.get('query');
  assert.match(query, /FILTER\(\?n > 0\)/);
  assert.match(query, /LIMIT 200/);
});

test('retries 429 and 503 honoring Retry-After and sends User-Agent', async () => {
  const now = Date.parse('2026-01-01T00:00:00Z');
  const calls = [];
  const responses = [
    () => jsonResponse(429, { error: 'slow down' }, { 'retry-after': '2' }),
    () =>
      jsonResponse(503, { error: 'unavailable' }, {
        'retry-after': new Date(now + 3000).toUTCString()
      }),
    () => jsonResponse(200, { results: { bindings: [] } })
  ];
  const { source, sleeps } = makeSource(
    async (url, init) => {
      calls.push({ url, init });
      return responses[calls.length - 1]();
    },
    { now: () => now, userAgent: 'TestAgent/1.0' }
  );

  assert.deepEqual(await source.page('iran', 0, 5), []);
  assert.equal(calls.length, 3);
  assert.deepEqual(sleeps, [2000, 3000]);
  for (const call of calls) {
    assert.equal(call.init.headers['User-Agent'], 'TestAgent/1.0');
    assert.match(call.init.headers.Accept, /sparql-results\+json/);
    assert.equal(call.init.method, 'GET');
  }
});

test('retry gives up after maxRetries and does not retry non-retryable status', async () => {
  let retryCalls = 0;
  const { source: retrySource, sleeps } = makeSource(
    async () => {
      retryCalls += 1;
      return jsonResponse(429, {}, { 'retry-after': '1' });
    },
    { maxRetries: 1 }
  );

  await assert.rejects(
    () => retrySource.page('iran', 0, 1),
    (error) => error.status === 429 && /HTTP 429/.test(error.message)
  );
  assert.equal(retryCalls, 2);
  assert.deepEqual(sleeps, [1000]);

  let badCalls = 0;
  const { source: badSource, sleeps: badSleeps } = makeSource(async () => {
    badCalls += 1;
    return jsonResponse(400, { error: 'bad request' });
  });

  await assert.rejects(
    () => badSource.page('iran', 0, 1),
    (error) => error.status === 400
  );
  assert.equal(badCalls, 1);
  assert.deepEqual(badSleeps, []);
});

test('constructor defaults timeout from WIKIMEDIA_TIMEOUT_MS else 60000', () => {
  const previous = process.env.WIKIMEDIA_TIMEOUT_MS;
  try {
    delete process.env.WIKIMEDIA_TIMEOUT_MS;
    const { source: defaultSource } = makeSource(async () =>
      jsonResponse(200, { results: { bindings: [] } })
    );
    assert.equal(defaultSource.timeoutMs, 60000);

    process.env.WIKIMEDIA_TIMEOUT_MS = '123456';
    const { source: envSource } = makeSource(async () =>
      jsonResponse(200, { results: { bindings: [] } })
    );
    assert.equal(envSource.timeoutMs, 123456);

    process.env.WIKIMEDIA_TIMEOUT_MS = 'not-a-number';
    const { source: invalidEnvSource } = makeSource(async () =>
      jsonResponse(200, { results: { bindings: [] } })
    );
    assert.equal(invalidEnvSource.timeoutMs, 60000);
  } finally {
    if (previous === undefined) delete process.env.WIKIMEDIA_TIMEOUT_MS;
    else process.env.WIKIMEDIA_TIMEOUT_MS = previous;
  }
});

test('retries 500/502/503/504 including non-JSON 502 bodies', async () => {
  const calls = [];
  const responses = [
    () => jsonResponse(429, { error: 'slow down' }, { 'retry-after': '1' }),
    () => jsonResponse(500, { error: 'server error' }),
    () => new Response('<html>Bad Gateway</html>', {
      status: 502,
      headers: { 'content-type': 'text/html' }
    }),
    () => jsonResponse(503, { error: 'unavailable' }),
    () => jsonResponse(504, { error: 'gateway timeout' }),
    () => jsonResponse(200, { results: { bindings: [] } })
  ];
  const { source, sleeps } = makeSource(
    async () => {
      calls.push(1);
      return responses[calls.length - 1]();
    },
    { maxRetries: 5 }
  );

  assert.deepEqual(await source.page('iran', 0, 1), []);
  assert.equal(calls.length, 6);
  assert.deepEqual(sleeps, [1000, 20, 40, 80, 160]);

  let failedCalls = 0;
  const { source: failingSource } = makeSource(
    async () => {
      failedCalls += 1;
      return new Response('Bad Gateway', { status: 502 });
    },
    { maxRetries: 3 }
  );
  await assert.rejects(
    () => failingSource.page('iran', 0, 1),
    (error) => error.status === 502 && /HTTP 502/.test(error.message)
  );
  assert.equal(failedCalls, 4);
});

test('timeout/AbortError is retried with default exponential backoff and final failure throws', async () => {
  let calls = 0;
  const { source, sleeps } = makeSource(
    async () => {
      calls += 1;
      return new Promise(() => {});
    },
    {
      timeoutMs: 5,
      maxRetries: 3,
      retryBaseMs: undefined
    }
  );

  await assert.rejects(
    () => source.page('iran', 0, 1),
    (error) => error && error.name === 'AbortError'
  );
  assert.equal(calls, 4);
  assert.deepEqual(sleeps, [2000, 5000, 10000]);
});

test('works maps Wikidata labels, aliases, claims, sitelinks and TMDB source', async () => {
  const calls = [];
  const entities = {
    Q1: {
      id: 'Q1',
      labels: { fa: { value: 'فیلم یک' }, en: { value: 'Film One' } },
      aliases: {
        fa: [{ value: 'اسم دیگر' }, { value: 'اسم دیگر' }, { value: '  ' }],
        en: [{ value: 'Alt One' }]
      },
      claims: {
        P31: [
          {
            rank: 'deprecated',
            mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q1259759' } } }
          },
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q11424' } } } },
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q202866' } } } }
        ],
        P495: [
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q794' } } } },
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q794' } } } }
        ],
        P1476: [
          { mainsnak: { snaktype: 'value', datavalue: { value: { text: 'Original One' } } } }
        ],
        P577: [
          {
            mainsnak: {
              snaktype: 'value',
              datavalue: { value: { time: '+2015-03-01T00:00:00Z' } }
            }
          }
        ],
        P345: [
          { mainsnak: { snaktype: 'value', datavalue: { value: 'tt123' } } }
        ],
        P4947: [
          { mainsnak: { snaktype: 'value', datavalue: { value: '999' } } }
        ],
        P4983: [
          { mainsnak: { snaktype: 'value', datavalue: { value: '777' } } }
        ]
      },
      sitelinks: {
        fawiki: { title: 'فیلم یک' },
        enwiki: { title: 'Film One' }
      }
    },
    Q2: {
      id: 'Q2',
      labels: { en: { value: 'Series Two' } },
      claims: {
        P31: [
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q5398426' } } } }
        ],
        P136: [
          { mainsnak: { snaktype: 'value', datavalue: { value: { id: 'Q1107' } } } }
        ],
        P4947: [
          { mainsnak: { snaktype: 'value', datavalue: { value: '66' } } }
        ],
        P4983: [
          { mainsnak: { snaktype: 'value', datavalue: { value: '55' } } }
        ]
      }
    },
    Q3: { id: 'Q3', missing: '' }
  };

  const { source } = makeSource(
    async (url, init) => {
      calls.push({ url, init });
      return jsonResponse(200, { entities });
    },
    { userAgent: 'CatalogBot/2.0' }
  );

  const works = await source.works([' Q1 ', 'Q1', 'bad', '', 'Q2', 'Q3']);
  assert.equal(works.length, 2);
  assert.equal(calls.length, 1);
  const params = new URL(calls[0].url).searchParams;
  assert.equal(params.get('action'), 'wbgetentities');
  assert.equal(params.get('ids'), 'Q1|Q2|Q3');
  assert.equal(params.get('props'), 'claims|labels|aliases|sitelinks');
  assert.equal(params.get('languages'), 'fa|en');
  assert.equal(params.get('format'), 'json');
  assert.equal(calls[0].init.headers['User-Agent'], 'CatalogBot/2.0');

  assert.deepEqual(works[0], {
    qid: 'Q1',
    title_fa: 'فیلم یک',
    title_en: 'Film One',
    original_title: 'Original One',
    kind: 'animated_film',
    is_animation: true,
    country: ['Q794'],
    release_year: 2015,
    fa_wiki_title: 'فیلم یک',
    en_wiki_title: 'Film One',
    imdb_id: 'tt123',
    tmdb_id: '999',
    tmdbSource: 'movie',
    fa_aliases: ['اسم دیگر'],
    en_aliases: ['Alt One']
  });

  assert.deepEqual(works[1], {
    qid: 'Q2',
    title_fa: '',
    title_en: 'Series Two',
    original_title: '',
    kind: 'tv_series',
    is_animation: true,
    country: [],
    release_year: null,
    fa_wiki_title: null,
    en_wiki_title: null,
    imdb_id: null,
    tmdb_id: '55',
    tmdbSource: 'tv'
  });
});

test('works throws on Wikidata API error', async () => {
  const { source } = makeSource(async () =>
    jsonResponse(200, { error: { code: 'badid', info: 'Bad id' } })
  );
  await assert.rejects(
    () => source.works(['Q1']),
    /Wikidata API error: badid \(Bad id\)/
  );
});

test('redirects follows normalized hops, filters namespaces, and uses continuation', async () => {
  const calls = [];
  const pages = [
    {
      continue: { rdcontinue: 'page2' },
      query: {
        normalized: [{ from: 'Alpha', to: 'Alpha norm' }],
        redirects: [{ from: 'Alpha norm', to: 'Alpha final' }],
        pages: {
          1: {
            title: 'Alpha final',
            redirects: [
              { ns: 0, title: 'Target A' },
              { ns: 1, title: 'Category:Ignored' },
              { title: 'Target A2' },
              { ns: 0, title: 'Target A' }
            ]
          }
        }
      }
    },
    {
      query: {
        pages: {
          2: {
            title: 'Beta',
            redirects: [{ ns: 0, title: 'Target B' }]
          }
        }
      }
    }
  ];

  const { source } = makeSource(
    async (url, init) => {
      calls.push({ url, init });
      return jsonResponse(200, pages[calls.length - 1]);
    },
    { userAgent: 'RedirectBot/1.0' }
  );

  const result = await source.redirects('fa', [
    'Alpha',
    'Alpha',
    'Beta',
    '',
    'Gamma'
  ]);

  assert.equal(calls.length, 2);
  const firstUrl = new URL(calls[0].url);
  assert.equal(firstUrl.origin + firstUrl.pathname,
    'https://fa.wikipedia.org/w/api.php');
  const firstParams = firstUrl.searchParams;
  assert.equal(firstParams.get('action'), 'query');
  assert.equal(firstParams.get('prop'), 'redirects');
  assert.equal(firstParams.get('titles'), 'Alpha|Beta|Gamma');
  assert.equal(firstParams.get('redirects'), '1');
  assert.equal(firstParams.get('rdnamespace'), '0');
  assert.equal(firstParams.get('rdlimit'), 'max');
  assert.equal(firstParams.get('format'), 'json');
  assert.equal(firstParams.get('rdcontinue'), null);
  assert.equal(calls[0].init.headers['User-Agent'], 'RedirectBot/1.0');
  assert.equal(calls[0].init.headers.Accept, 'application/json');

  const secondParams = new URL(calls[1].url).searchParams;
  assert.equal(secondParams.get('rdcontinue'), 'page2');
  assert.equal(calls[1].init.headers['User-Agent'], 'RedirectBot/1.0');

  assert.deepEqual(result.get('Alpha'), ['Target A', 'Target A2']);
  assert.deepEqual(result.get('Beta'), ['Target B']);
  assert.deepEqual(result.get('Gamma'), []);
  assert.equal(result.has(''), false);
  assert.equal(result.size, 3);
});

test('redirects uses English Wikipedia endpoint and throws on API error', async () => {
  const calls = [];
  const { source } = makeSource(async (url) => {
    calls.push(url);
    return jsonResponse(200, { query: { pages: {} } });
  });

  const result = await source.redirects('en', ['Some Title']);
  assert.deepEqual(result.get('Some Title'), []);
  assert.match(calls[0], /^https:\/\/en\.wikipedia\.org\/w\/api\.php\?/);

  const { source: errSource } = makeSource(async () =>
    jsonResponse(200, { error: { code: 'badtitle', info: 'Bad title' } })
  );
  await assert.rejects(
    () => errSource.redirects('en', ['X']),
    /MediaWiki API error: badtitle \(Bad title\)/
  );
});

test('page honors WIKIDATA_SPARQL_ENDPOINT override and falls back when invalid', async () => {
  const previous = process.env.WIKIDATA_SPARQL_ENDPOINT;
  try {
    process.env.WIKIDATA_SPARQL_ENDPOINT = '  https://qlever.cs.uni-freiburg.de/api/wikidata  ';
    const calls = [];
    const { source } = makeSource(async (url, init) => {
      calls.push({ url, init });
      return jsonResponse(200, { results: { bindings: [] } });
    });

    assert.deepEqual(await source.page('fa', 0, 5), []);
    const parsed = new URL(calls[0].url);
    assert.equal(
      parsed.origin + parsed.pathname,
      'https://qlever.cs.uni-freiburg.de/api/wikidata'
    );
    assert.equal(parsed.searchParams.get('format'), 'json');
    assert.match(parsed.searchParams.get('query'), /schema:about \?item/);
    assert.equal(calls[0].init.headers.Accept, 'application/sparql-results+json');
    assert.match(calls[0].init.headers['User-Agent'], /TelegramKeywordBot/);

    process.env.WIKIDATA_SPARQL_ENDPOINT = 'not-a-url';
    const fallbackCalls = [];
    const { source: fallbackSource } = makeSource(async (url) => {
      fallbackCalls.push(url);
      return jsonResponse(200, { results: { bindings: [] } });
    });
    assert.deepEqual(await fallbackSource.page('iran', 0, 5), []);
    const fallback = new URL(fallbackCalls[0]);
    assert.equal(
      fallback.origin + fallback.pathname,
      'https://query.wikidata.org/sparql'
    );

    process.env.WIKIDATA_SPARQL_ENDPOINT = 'https://qlever.cs.uni-freiburg.de/api/wikidata';
    const { source: errSource } = makeSource(async () => jsonResponse(400, {}), {
      maxRetries: 0
    });
    await assert.rejects(
      () => errSource.page('iran', 0, 1),
      /qlever\.cs\.uni-freiburg\.de/
    );
  } finally {
    if (previous === undefined) delete process.env.WIKIDATA_SPARQL_ENDPOINT;
    else process.env.WIKIDATA_SPARQL_ENDPOINT = previous;
  }
});
