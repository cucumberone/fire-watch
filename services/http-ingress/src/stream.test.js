import test from 'node:test';
import assert from 'node:assert/strict';
import { StreamWriter, isRetryableAppendError } from './stream.js';

const log = { info() {}, warn() {}, debug() {}, error() {} };

function fakeValkey(failures) {
  let calls = 0;
  let resets = 0;
  return {
    get calls() { return calls; },
    get resets() { return resets; },
    async reset() { resets += 1; },
    async write(fn) {
      calls += 1;
      const failure = failures.shift();
      const c = {
        multi() {
          return {
            xadd() {},
            async exec() {
              if (failure && failure.phase === 'exec') throw failure.error;
              return [[null, '1-1']];
            },
          };
        },
        async wait() {
          if (failure && failure.phase === 'wait') return 0;
          return 1;
        },
      };
      return fn(c);
    },
  };
}

const baseCfg = {
  streamKey: 'fw:stream:ingest',
  waitReplicas: 1,
  confirmTimeoutMs: 100,
  ingestRetryAttempts: 3,
  ingestRetryDelayMs: 1,
  ingestRetryBudgetMs: 8000,
};

test('a pre-append failure is retried after re-resolving the master', async () => {
  const noReplicas = new Error('NOREPLICAS Not enough good replicas to write');
  const valkey = fakeValkey([{ phase: 'exec', error: noReplicas }]);
  const writer = new StreamWriter(baseCfg, valkey, log);

  const ids = await writer.appendBatch([['evt', '{}']]);

  assert.deepEqual(ids, ['1-1']);
  assert.equal(valkey.calls, 2, 'failed once, succeeded on the second attempt');
  assert.equal(valkey.resets, 1, 'the client was reset so Sentinel is asked again');
});

test('the retry is bounded and the last error is thrown', async () => {
  const err = new Error('READONLY You can\'t write against a read only replica.');
  const valkey = fakeValkey([
    { phase: 'exec', error: err },
    { phase: 'exec', error: err },
    { phase: 'exec', error: err },
  ]);
  const writer = new StreamWriter(baseCfg, valkey, log);

  await assert.rejects(() => writer.appendBatch([['evt', '{}']]), /READONLY/);
  assert.equal(valkey.calls, 3, 'exactly ingestRetryAttempts attempts');
  assert.equal(valkey.resets, 2, 'reset only between attempts');
});

test('a short WAIT after EXEC is NOT retried', async () => {
  const valkey = fakeValkey([{ phase: 'wait' }]);
  const writer = new StreamWriter(baseCfg, valkey, log);

  await assert.rejects(() => writer.appendBatch([['evt', '{}']]), /acknowledged/);
  assert.equal(valkey.calls, 1, 'NOT_REPLICATED keeps the existing 503 contract');
  assert.equal(valkey.resets, 0);
});

test('the retry budget stops attempts before the attempt count', async () => {
  const err = new Error('NOREPLICAS Not enough good replicas');
  const valkey = fakeValkey([
    { phase: 'exec', error: err },
    { phase: 'exec', error: err },
    { phase: 'exec', error: err },
  ]);
  const writer = new StreamWriter(
    { ...baseCfg, ingestRetryAttempts: 5, ingestRetryDelayMs: 200, ingestRetryBudgetMs: 0 },
    valkey,
    log,
  );

  await assert.rejects(() => writer.appendBatch([['evt', '{}']]), /NOREPLICAS/);
  assert.equal(valkey.calls, 1, 'budget already spent, so no further attempt');
});

test('isRetryableAppendError classifies the failover errors', () => {
  assert.equal(isRetryableAppendError(new Error('NOREPLICAS Not enough good replicas')), true);
  assert.equal(isRetryableAppendError(new Error('READONLY You can\'t write against a read only replica.')), true);
  assert.equal(isRetryableAppendError(new Error('Connection is closed.')), true);
  const notReplicated = new Error('only 0/1 replicas acknowledged within 10000 ms');
  notReplicated.code = 'NOT_REPLICATED';
  assert.equal(isRetryableAppendError(notReplicated), false);
});
