import test from 'node:test';
import assert from 'node:assert/strict';
import {
  STORM_DEFAULTS,
  validateStormDismiss,
  stormDismissedFrame,
} from './storm.js';

const H = 'a'.repeat(32);

test('storm defaults carry the configured limit/window shape', () => {
  assert.equal(typeof STORM_DEFAULTS.enabled, 'boolean');
  assert.ok(STORM_DEFAULTS.maxPerWindow > 0);
  assert.ok(STORM_DEFAULTS.windowMs > 0);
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
