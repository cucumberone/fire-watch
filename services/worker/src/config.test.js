import test from 'node:test';
import assert from 'node:assert/strict';
import { eventTtlSecondsFromDays } from './config.js';

test('stored event TTL days convert to seconds', () => {
  assert.equal(eventTtlSecondsFromDays('1'), 86400);
  assert.equal(eventTtlSecondsFromDays('14'), 1209600);
});

test('invalid or out-of-range stored event TTL values are rejected', () => {
  for (const days of ['', '0', '-1', '1.5', String(Number.MAX_SAFE_INTEGER)]) {
    assert.throws(() => eventTtlSecondsFromDays(days), /invalid stored event TTL days/);
  }
});
