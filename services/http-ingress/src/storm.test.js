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

test('stormCounts groups by (device, event key), not by key alone', () => {
  const counts = stormCounts([
    { source: 'dev-a', type: 'check' },
    { source: 'dev-a', type: 'check' },
    { source: 'dev-b', type: 'check' },
    { source: 'dev-a', type: 'other' },
    { source: '', type: 'check' },
    { source: 'dev-a', type: '' },
  ]);
  assert.equal(counts.size, 3, 'same event key on two devices is two buckets');
  assert.equal(counts.get(stormKey('dev-a', 'check')).count, 2);
  assert.equal(counts.get(stormKey('dev-b', 'check')).count, 1);
  assert.equal(counts.get(stormKey('dev-a', 'other')).count, 1);
});

test('stormKey hashes the pair and is stable and bounded', () => {
  assert.match(stormKey('dev-a', 'check'), /^storm:[0-9a-f]{32}$/);
  assert.equal(stormKey('dev-a', 'check'), stormKey('dev-a', 'check'));
  assert.notEqual(stormKey('dev-a', 'check'), stormKey('dev-b', 'check'));
  assert.notEqual(stormKey('dev-a', 'check'), stormKey('dev-a', 'other'));
  assert.match(stormKey('x'.repeat(500), 'y'.repeat(500)), /^storm:[0-9a-f]{32}$/);
});

test('a batch under the limit is allowed', async () => {
  let seen;
  const v = fakeValkey((key, count, window) => {
    seen = { key, count, window };
    return 30;
  });
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], baseCfg, v, log);
  assert.deepEqual(res, { allowed: true });
  assert.deepEqual(seen, { key: stormKey('dev-a', 'check'), count: 1, window: 1000 });
});

test('exceeding the limit sheds with device, event key and retry-after', async () => {
  const v = fakeValkey(() => 101);
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], baseCfg, v, log);
  assert.equal(res.allowed, false);
  assert.equal(res.device, 'dev-a');
  assert.equal(res.eventKey, 'check');
  assert.equal(res.retryAfterSec, 1);
});

test('each distinct pair is checked with its own count', async () => {
  const calls = [];
  const v = fakeValkey((key, count) => { calls.push([key, count]); return 1; });
  await checkStorm([
    { source: 'dev-a', type: 'check' },
    { source: 'dev-a', type: 'check' },
    { source: 'dev-b', type: 'check' },
  ], baseCfg, v, log);
  assert.deepEqual(calls, [
    [stormKey('dev-a', 'check'), 2],
    [stormKey('dev-b', 'check'), 1],
  ]);
});

test('disabled protection does no work and allows', async () => {
  let called = false;
  const v = fakeValkey(() => { called = true; return 999; });
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], { ...baseCfg, stormEnabled: false }, v, log);
  assert.deepEqual(res, { allowed: true });
  assert.equal(called, false);
});

test('fails open when Valkey cannot answer the check', async () => {
  const v = { async write() { throw new Error('ECONNREFUSED'); } };
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], baseCfg, v, log);
  assert.deepEqual(res, { allowed: true });
});
