const assert = require('node:assert/strict');
const test = require('node:test');
require('ts-node/register/transpile-only');
const { SearchService } = require('../src/search/search.service');

function service() {
  const instance = Object.create(SearchService.prototype);
  instance.apiRateLimiter = { wait: async () => {} };
  instance.logger = { warn() {} };
  return instance;
}

async function swallowedRpc(instance, error) {
  try {
    await instance.invokeWithTimeout(Promise.reject(error), 1000, 'seed_search');
  } catch {}
  return [];
}

test('durable wrapper rejects swallowed FLOOD_WAIT with original seconds and identity', async () => {
  const instance = service();
  const flood = Object.assign(new Error('FLOOD_WAIT_73'), { code: 420, seconds: 73 });
  assert.equal(typeof instance.withDurableRetry, 'function');
  await assert.rejects(instance.withDurableRetry(() => swallowedRpc(instance, flood)),
    error => error === flood && error.seconds === 73);
});

test('normal interactive calls still swallow transients and permanent skips remain skips', async () => {
  const instance = service();
  assert.deepEqual(await swallowedRpc(instance, new Error('FLOOD_WAIT_20')), []);
  assert.deepEqual(await instance.withDurableRetry(() => swallowedRpc(instance,
    Object.assign(new Error('CHANNEL_PRIVATE'), { code: 400 }))), []);
  assert.equal(await instance.withDurableRetry(async () => 'success'), 'success');
});

test('original transient survives a higher-level replacement error', async () => {
  const instance = service();
  const original = Object.assign(new Error('TIMEOUT'), { code: 500 });
  await assert.rejects(instance.withDurableRetry(async () => {
    await swallowedRpc(instance, original);
    throw new Error('generic auth failure');
  }), error => error === original);
});

test('concurrent durable and interactive attempts are isolated', async () => {
  const instance = service();
  let release;
  const gate = new Promise(resolve => { release = resolve; });
  const transient = Object.assign(new Error('FLOOD_WAIT_10'), { seconds: 10, code: 420 });
  const failed = assert.rejects(instance.withDurableRetry(async () => {
    await gate;
    return swallowedRpc(instance, transient);
  }), error => error === transient);
  const succeeded = instance.withDurableRetry(async () => {
    release();
    await swallowedRpc(service(), transient); // Different service must not poison this scope.
    return 'success';
  });
  const interactive = swallowedRpc(instance, transient);
  await failed;
  assert.equal(await succeeded, 'success');
  assert.deepEqual(await interactive, []);
});

test('deadline is retryable and late RPC rejection cannot poison the next attempt', async t => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const instance = service();
  let rejectRpc;
  const rpc = new Promise((resolve, reject) => { rejectRpc = reject; });
  const first = instance.withDurableRetry(async () => {
    try { await instance.invokeWithTimeout(rpc, 25, 'seed_search'); } catch {}
    return [];
  });
  const rejected = assert.rejects(first, /seed_search timeout after 25ms/);
  await Promise.resolve(); // Let the limiter install the deadline.
  t.mock.timers.tick(25);
  await rejected;
  assert.equal(await instance.withDurableRetry(async () => {
    rejectRpc(Object.assign(new Error('FLOOD_WAIT_999'), { code: 420, seconds: 999 }));
    await Promise.resolve();
    await Promise.resolve();
    return 'next attempt';
  }), 'next attempt');
});

test('unrelated callback errors propagate unchanged', async () => {
  const instance = service();
  const error = new Error('persistence failed');
  await assert.rejects(instance.withDurableRetry(async () => { throw error; }), value => value === error);
});
