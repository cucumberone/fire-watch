import test from 'node:test';
import assert from 'node:assert/strict';
import { historyRow } from './history.js';

test('historyRow keeps the delivery fields and payload', () => {
  const row = historyRow({
    evt: {
      id: 'evt-1', source: 'dev', type: 't', severity: 'CRITICAL',
      payload: { msg: 'disk full', EVT_Severity: 'MAJOR' }, ts: '2026-01-01T00:00:00Z',
    },
    storedPayload: { msg: 'disk full' },
    brokerTs: 123,
    bareKey: 'a'.repeat(32),
    deliveryId: '123-0',
    eventId: 'evt-1',
  });
  assert.equal(row.deliveryId, '123-0');
  assert.equal(row.key, 'a'.repeat(32));
  assert.equal(row.summary, undefined);
  assert.equal(row.msg, 'disk full');
  assert.equal(row.displaySeverity, 'MAJOR');
  assert.deepEqual(row.payload, { msg: 'disk full' });
});
