import test from 'node:test';
import assert from 'node:assert/strict';
import {
  DEFAULT_HISTORY_RETENTION_DAYS,
  historyRetentionFrame,
  validateSetHistoryRetention,
  DEFAULT_HISTORY_MAX_BYTES,
  historyMaxBytesFrame,
  validateSetHistoryMaxBytes,
} from './historyRetention.js';

test('history retention defaults to 365 days and emits its frame', () => {
  assert.equal(DEFAULT_HISTORY_RETENTION_DAYS, 365);
  assert.deepEqual(JSON.parse(historyRetentionFrame(30)), { op: 'historyRetention', days: 30 });
});
test('history retention rejects invalid day counts', () => {
  for (const days of [0, -1, 1.5, '30', null]) {
    assert.equal(validateSetHistoryRetention({ op: 'setHistoryRetention', days }).ok, false);
  }
});

test('history capacity guard defaults to 80 MiB and emits its frame', () => {
  assert.equal(DEFAULT_HISTORY_MAX_BYTES, 80 * 1024 * 1024);
  assert.deepEqual(JSON.parse(historyMaxBytesFrame(60 * 1024 * 1024)), {
    op: 'historyMaxBytes', bytes: 60 * 1024 * 1024,
  });
});

test('history capacity guard rejects sizes outside 1 MiB – 1 GiB', () => {
  for (const bytes of [0, -1, 1024, 2 * 1024 * 1024 * 1024, '83886080', null]) {
    assert.equal(validateSetHistoryMaxBytes({ op: 'setHistoryMaxBytes', bytes }).ok, false);
  }
  const ok = validateSetHistoryMaxBytes({ op: 'setHistoryMaxBytes', bytes: 60 * 1024 * 1024, by: '  Ada  Lovelace ' });
  assert.equal(ok.ok, true);
  assert.equal(ok.bytes, 60 * 1024 * 1024);
  assert.equal(ok.by, 'Ada Lovelace');
});
