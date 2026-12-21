import test from 'node:test';
import assert from 'node:assert/strict';
import {
  STORM_DEFAULTS,
  validateStormDismiss,
  stormDismissedFrame,
  validateSetStormConfig,
  stormConfigFrame,
} from './storm.js';

const H = 'a'.repeat(32);

test('storm defaults carry the configured limit/window shape', () => {
  assert.equal(typeof STORM_DEFAULTS.enabled, 'boolean');
  assert.ok(STORM_DEFAULTS.maxPerWindow > 0);
  assert.ok(STORM_DEFAULTS.windowMs > 0);
  assert.ok(STORM_DEFAULTS.recordTtlMs > 0);
  assert.deepEqual(JSON.parse(stormConfigFrame(STORM_DEFAULTS)), {
    op: 'stormConfig',
    enabled: true,
    maxPerWindow: 100,
    windowMs: 1000,
    recordTtlMs: 3600000,
  });
});

test('setStormConfig validates the whole configuration', () => {
  assert.deepEqual(
    validateSetStormConfig({
      op: 'setStormConfig', enabled: false, maxPerWindow: 25,
      windowMs: 500, recordTtlMs: 60000, by: ' Ada  Lovelace ',
    }),
    {
      ok: true,
      config: { enabled: false, maxPerWindow: 25, windowMs: 500, recordTtlMs: 60000 },
      by: 'Ada Lovelace',
    },
  );
  for (const bad of [
    null,
    { op: 'setStormConfig' },
    { op: 'setStormConfig', enabled: 'yes', maxPerWindow: 100, windowMs: 1000, recordTtlMs: 3600000 },
    { op: 'setStormConfig', enabled: true, maxPerWindow: 0, windowMs: 1000, recordTtlMs: 3600000 },
    { op: 'setStormConfig', enabled: true, maxPerWindow: 100, windowMs: 99, recordTtlMs: 3600000 },
    { op: 'setStormConfig', enabled: true, maxPerWindow: 100, windowMs: 1000, recordTtlMs: 999 },
  ]) {
    assert.equal(validateSetStormConfig(bad).ok, false);
  }
});

test('dismissStorm accepts a single hash or a batch and deduplicates', () => {
  const a = validateStormDismiss({ op: 'dismissStorm', hash: H });
  assert.equal(a.ok, true);
  assert.deepEqual(a.hashes, [H]);
  const b = 'b'.repeat(32);
  const r = validateStormDismiss({ op: 'dismissStorm', hashes: [H, b, H] });
  assert.equal(r.ok, true);
  assert.deepEqual(r.hashes, [H, b]);
});

test('dismissStorm rejects bad shapes and bad hashes', () => {
  assert.equal(validateStormDismiss(null).code, 'bad_op');
  assert.equal(validateStormDismiss({ op: 'dismissStorm' }).code, 'bad_hash');
  assert.equal(validateStormDismiss({ op: 'dismissStorm', hash: 'nope' }).code, 'bad_hash');
  assert.equal(validateStormDismiss({ op: 'dismissStorm', hashes: [] }).code, 'bad_hash');
});

test('stormDismissedFrame carries the hashes', () => {
  assert.deepEqual(JSON.parse(stormDismissedFrame([H])), { op: 'stormDismissed', hashes: [H] });
});
