import test from 'node:test';
import assert from 'node:assert/strict';
import { DEFAULT_HISTORY_RETENTION_DAYS, historyRetentionFrame, validateSetHistoryRetention } from './historyRetention.js';

test('history retention defaults to 365 days and emits its frame', () => {
  assert.equal(DEFAULT_HISTORY_RETENTION_DAYS, 365);
  assert.deepEqual(JSON.parse(historyRetentionFrame(30)), { op: 'historyRetention', days: 30 });
});
test('history retention rejects invalid day counts', () => {
  for (const days of [0, -1, 1.5, '30', null]) {
    assert.equal(validateSetHistoryRetention({ op: 'setHistoryRetention', days }).ok, false);
  }
});
