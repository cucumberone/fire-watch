import test from 'node:test';
import assert from 'node:assert/strict';
import { checkStorm, stormCounts, stormKey } from './storm.js';

const log = { info() {}, warn() {}, debug() {}, error() {} };

function fakeValkey(handler) {
  return {
    async write(fn) {
      const c = { eval: async (script, n, key, count, window) => handler(key, Number(count), Number(window)) };
      return fn(c);
    },
  };
}

const baseCfg = {
  stormEnabled: true,
  stormMaxPerWindow: 100,
  stormWindowMs: 1000,
};

test('stormCounts groups by EVT_EventKey (the envelope type)', () => {
  const counts = stormCounts([{ type: 'a' }, { type: 'a' }, { type: 'b' }, { type: '' }, {}]);
  assert.equal(counts.get('a'), 2);
  assert.equal(counts.get('b'), 1);
  assert.equal(counts.size, 2);
});

test('stormKey is prefixed by the event key verbatim', () => {
  assert.equal(stormKey('check-023'), 'storm:check-023');
});

test('a batch under the limit is allowed', async () => {
  let seen;
  const v = fakeValkey((key, count, window) => {
    seen = { key, count, window };
    return 30;
  });
  const res = await checkStorm([{ type: 'check-1' }], baseCfg, v, log);
  assert.deepEqual(res, { allowed: true });
  assert.deepEqual(seen, { key: 'storm:check-1', count: 1, window: 1000 });
});

test('exceeding the limit sheds with retry-after', async () => {
  const v = fakeValkey(() => 101);
  const res = await checkStorm([{ type: 'check-1' }], baseCfg, v, log);
  assert.equal(res.allowed, false);
  assert.equal(res.eventKey, 'check-1');
  assert.equal(res.retryAfterSec, 1);
});

test('each distinct event key is checked with its own count', async () => {
  const calls = [];
  const v = fakeValkey((key, count) => { calls.push([key, count]); return 1; });
  await checkStorm([{ type: 'a' }, { type: 'a' }, { type: 'b' }], baseCfg, v, log);
  assert.deepEqual(calls, [['storm:a', 2], ['storm:b', 1]]);
});

test('disabled protection does no work and allows', async () => {
  let called = false;
  const v = fakeValkey(() => { called = true; return 999; });
  const res = await checkStorm([{ type: 'a' }], { ...baseCfg, stormEnabled: false }, v, log);
  assert.deepEqual(res, { allowed: true });
  assert.equal(called, false);
});

test('fails open when Valkey cannot answer the check', async () => {
  const v = { async write() { throw new Error('ECONNREFUSED'); } };
  const res = await checkStorm([{ type: 'a' }], baseCfg, v, log);
  assert.deepEqual(res, { allowed: true });
});
