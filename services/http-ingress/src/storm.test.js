import test from 'node:test';
import assert from 'node:assert/strict';
import { checkStorm, stormCounts, stormKey } from './storm.js';

const log = { info() {}, warn() {}, debug() {}, error() {} };

function fakeValkey(handler) {
  const writes = [];
  return {
    writes,
    async write(fn) {
      const c = {
        eval: async (script, n, key, ...argv) => {
          // The breach-record script is a multi-argument write; the counter script
          // takes (count, window). Record the extra call so tests can see it.
          if (argv.length > 2) { writes.push({ key, argv }); return 1; }
          return handler(key, Number(argv[0]), Number(argv[1]));
        },
      };
      return fn(c);
    },
  };
}

const baseCfg = {
  enabled: true,
  maxPerWindow: 100,
  windowMs: 1000,
  recordTtlMs: 3600000,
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
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], { ...baseCfg, enabled: false }, v, log);
  assert.deepEqual(res, { allowed: true });
  assert.equal(called, false);
});

test('fails open when Valkey cannot answer the check', async () => {
  const v = { async write() { throw new Error('ECONNREFUSED'); } };
  const res = await checkStorm([{ source: 'dev-a', type: 'check' }], baseCfg, v, log);
  assert.deepEqual(res, { allowed: true });
});

test('a shed writes a breach record for the Event Storm tab', async () => {
  const v = fakeValkey(() => 120);
  const res = await checkStorm(
    [{ source: 'dev-a', type: 'check', payload: { msg: 'disk almost full' } }],
    baseCfg,
    v,
    log,
  );
  assert.equal(res.allowed, false);
  assert.equal(v.writes.length, 1);
  assert.match(v.writes[0].key, /^storm:rec:[0-9a-f]{32}$/);
  // argv: peak, device, eventKey, limit, windowMs, now, shed, ttl, summary
  assert.equal(v.writes[0].argv[0], '120');
  assert.equal(v.writes[0].argv[1], 'dev-a');
  assert.equal(v.writes[0].argv[2], 'check');
  assert.equal(v.writes[0].argv[3], '100');
  assert.equal(v.writes[0].argv[4], '1000');
  assert.equal(v.writes[0].argv[8], 'disk almost full');
});

test('no breach record is written when events are allowed', async () => {
  const v = fakeValkey(() => 10);
  await checkStorm([{ source: 'dev-a', type: 'check' }], baseCfg, v, log);
  assert.equal(v.writes.length, 0);
});
