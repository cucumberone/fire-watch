import test from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULT_EVENT_TTL_DAYS,
  eventTtlFrame,
  validateSetEventTtl,
} from './eventTtl.js';

test('event TTL defaults to seven days and emits the wire frame', () => {
  assert.equal(DEFAULT_EVENT_TTL_DAYS, 7);
  assert.deepEqual(JSON.parse(eventTtlFrame(30)), { op: 'eventTtl', days: 30 });
});

test('event TTL accepts positive whole days and normalises operator names', () => {
  assert.deepEqual(
    validateSetEventTtl({ op: 'setEventTtl', days: 14, by: '  Ada   Lovelace ' }),
    { ok: true, days: 14, by: 'Ada Lovelace' },
  );
});

test('event TTL rejects missing, fractional, zero and unsafe durations', () => {
  for (const days of [undefined, 0, -1, 1.5, Number.MAX_SAFE_INTEGER]) {
    assert.equal(validateSetEventTtl({ op: 'setEventTtl', days }).ok, false);
  }
});
