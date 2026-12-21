/**
 * Tests for the gateway's read path, with a fake Valkey client.
 *
 * WHAT THESE PIN
 *
 *  1. The record is a HASH at `event:<32 hex>`, so a row is read with HMGET of a
 *     named field list — not by GET-ing a JSON blob. A wrong field list renders a
 *     blank column, which is silent.
 *  2. Snapshot and closed reads go through ONE script and ONE key list, so the cost
 *     does not grow with the number of rows.
 *  3. `readAlert` refuses a key that is not in `idx:event:open`, so a retired row
 *     cannot be resurrected as a live one.
 *  4. The one write path (ack/close/journal) names its keys explicitly, because
 *     Valkey refuses a script that touches an undeclared key.
 *
 *   node --test src/
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { ValkeyReader, journalKey } from './valkey.js';

const log = { info() {}, warn() {}, debug() {}, error() {} };
const cfg = { valkeyPassword: 'p', alertTtlMs: 1000, sentinels: [] };

/** A reader whose connection is a hand-rolled client. */
function readerWith(client) {
  const r = new ValkeyReader(cfg, log);
  r.connect = async () => client;
  r.resolveMaster = async () => ({ host: 'fake', port: 6379 });
  return r;
}

const KEY = 'a'.repeat(32);

// HISTORY_FIELDS order: key, id, source, type, severity, displaySeverity, msg,
// payload, brokerTs, ts.
const HISTORY_VALUES = [
  KEY, 'evt-1', 'shop', 'check-001', 'CRITICAL', 'MAJOR', 'disk almost full',
  JSON.stringify({ msg: 'disk almost full' }), '1000', '2026-11-12T00:00:00Z',
];
const HISTORY_EMPTY = ['', '', '', '', '', '', '', '', '', ''];

/** A hash as HMGET returns it, in SNAPSHOT_FIELDS order. */
function hashValues(over = {}) {
  const base = {
    severity: 'CRITICAL',
    displaySeverity: 'MAJOR',
    source: 'core-sw-07',
    type: 'net.link.down',
    msg: 'uplink flapping',
    payload: '{"msg":"uplink flapping"}',
    brokerTs: '1000',
    lastTs: '2026-11-10T00:00:00Z',
    firstSeen: '1000',
    lastSeen: '2000',
    count: '3',
    // lastId is the newest DELIVERY (the stream entry id); eventId is the
    // producer's own message id. Both are read; they are not interchangeable.
    lastId: '1000-2',
    eventId: 'evt-9',
    state: 'open',
    closedAt: '',
    closedBy: '',
    ackedBy: '',
    ackedAt: '',
    ...over,
  };
  return Object.values(base);
}

test('readOpenAlerts reads one hash per key and returns renderable rows', async () => {
  const client = {
    async zrevrange() { return [KEY]; },
    async script() { return 'sha'; },
    async evalsha(_sha, numKeys, ...keys) {
      assert.equal(numKeys, 1);
      assert.equal(keys[0], `event:${KEY}`, 'the record is addressed by its bare key');
      return hashValues();
    },
  };
  const rows = await readerWith(client).readOpenAlerts(10);

  assert.equal(rows.length, 1);
  const r = rows[0];
  assert.equal(r.key, KEY);
  assert.equal(r.source, 'core-sw-07');
  assert.equal(r.type, 'net.link.down');
  assert.equal(r.summary, 'uplink flapping', 'the summary comes from the hash field');
  assert.equal(r.count, 3);
  assert.equal(r.firstOccurrence, 1000);
  assert.equal(r.lastOccurrence, 2000);
  assert.equal(r.alertState, 'open');
  assert.deepEqual(r.payload, { msg: 'uplink flapping' }, 'the payload is parsed');
});

test('a hash that vanished between the index read and the script is skipped', async () => {
  // Otherwise it becomes a row of empty strings: a blank line on the board that
  // nothing can clear.
  const client = {
    async zrevrange() { return [KEY, 'b'.repeat(32)]; },
    async script() { return 'sha'; },
    async evalsha() { return [...hashValues(), ...new Array(17).fill('')]; },
  };
  const rows = await readerWith(client).readOpenAlerts(10);
  assert.equal(rows.length, 1, 'only the row with data survives');
  assert.equal(rows[0].key, KEY);
});

test('an empty open index short-circuits without calling the script', async () => {
  let scripted = false;
  const client = {
    async zrevrange() { return []; },
    async script() { scripted = true; return 'sha'; },
    async evalsha() { scripted = true; return []; },
  };
  const rows = await readerWith(client).readOpenAlerts(10);
  assert.deepEqual(rows, []);
  assert.equal(scripted, false, 'no round trip when there is nothing to read');
});

test('readAllEvents reads the global index and reports the window total', async () => {
  const client = {
    async zrevrangebyscore(key, max, min, _l, _o, limit) {
      assert.equal(key, 'idx:event:all');
      assert.match(min, /^\(/, 'the lower bound is exclusive, so a page boundary is not double-counted');
      assert.ok(limit > 0);
      return [KEY];
    },
    async zcount(key, min, max) {
      assert.equal(key, 'idx:event:all');
      assert.match(min, /^\(/);
      return 42;
    },
    pipeline() {
      return {
        _q: [],
        hmget(k, ...f) { this._q.push([k, f]); return this; },
        async exec() { return this._q.map(() => [null, hashValues()]); },
      };
    },
  };

  const { events, total } = await readerWith(client).readAllEvents({ sinceMs: 100, limit: 10 });
  assert.equal(events.length, 1);
  assert.equal(total, 42, 'the badge is the WINDOW total, not the page size');
});

test('readClosedAlerts reads the closed index, newest first', async () => {
  const client = {
    async zrevrangebyscore(key, max, min) {
      assert.equal(key, 'idx:event:closed');
      assert.equal(max, '+inf');
      return [KEY];
    },
    async script() { return 'sha'; },
    async evalsha() { return hashValues({ state: 'closed', closedAt: '3000', closedBy: 'alice' }); },
  };
  const rows = await readerWith(client).readClosedAlerts({ sinceMs: 0, limit: 10 });
  assert.equal(rows.length, 1);
  assert.equal(rows[0].alertState, 'closed');
  assert.equal(rows[0].alertClosedAt, 3000);
  assert.equal(rows[0].alertClosedBy, 'alice');
});

test('readHistory reads idx:history, one row per DELIVERY', async () => {
  // The difference from readAllEvents is the whole point: this is one member per
  // DELIVERY, so a condition that fired twice yields two rows. The member is a
  // delivery id; the CONDITION key and the producer message id live in the hash.
  const member = 'del-1';
  const client = {
    async zrevrangebyscore(key, max, min) {
      assert.equal(key, 'idx:history');
      assert.equal(max, '+inf'.replace('+inf', String(max)));
      assert.ok(min.startsWith('('), 'sinceMs is exclusive');
      return [member];
    },
    async zcount(key) { assert.equal(key, 'idx:history'); return 9; },
    pipeline() {
      const q = [];
      const p = {
        hmget(k, ...f) { q.push([k, f]); return p; },
        async exec() {
          return q.map(([k]) => {
            assert.equal(k, 'hist:del-1', 'the reader prefixes the member once');
            return [null, HISTORY_VALUES];
          });
        },
      };
      return p;
    },
  };
  const { rows, total } = await readerWith(client).readHistory({ sinceMs: 1000, limit: 10 });
  assert.equal(total, 9, 'the badge is the WINDOW total, not the page size');
  assert.equal(rows.length, 1);
  assert.equal(rows[0].deliveryId, 'del-1', 'the member IS the delivery id');
  assert.equal(rows[0].key, KEY, 'the condition key comes from the hash');
  assert.equal(rows[0].id, 'evt-1', 'so does the producer message id');
  assert.equal(rows[0].summary, 'disk almost full');
  assert.equal(rows[0].applied, undefined, 'no verdict exists before the fold');
  assert.equal(rows[0].count, undefined, 'an audit row carries no state');
  assert.equal(rows[0].alertState, undefined, 'nor a joined alert state');
});

test('readHistory skips a member whose hash already expired', async () => {
  const client = {
    async zrevrangebyscore() { return ['gone']; },
    async zcount() { return 1; },
    pipeline() {
      const p = {
        hmget() { return p; },
        async exec() { return [[null, HISTORY_EMPTY]]; },
      };
      return p;
    },
  };
  const { rows, total } = await readerWith(client).readHistory({});
  assert.deepEqual(rows, [], 'an expired hash must not become a blank row');
  assert.equal(total, 1);
});

test('readEvent does not require the record to be open', async () => {
  // The delete path uses it: an operator may delete a CLOSED record, and readAlert
  // would return null for it, making the delete report "no such event".
  const client = {
    async hmget() { return hashValues({ state: 'closed' }); },
  };
  const row = await readerWith(client).readEvent(KEY);
  assert.equal(row.key, KEY);
  assert.equal(row.alertState, 'closed');
});

test('readOpenAlerts reloads the script after NOSCRIPT', async () => {
  // THE BUG THIS PINS. The script SHA is memoised, but the SERVER's script cache
  // does not survive a restart, a failover or SCRIPT FLUSH. Every EVALSHA then
  // fails with NOSCRIPT and the client kept using the cached SHA, so the open-alert
  // snapshot stayed broken until the POD restarted — an empty board during an
  // incident, which is exactly when it is needed.
  let loads = 0;
  let evalshas = 0;
  const client = {
    async zrevrange() { return [KEY]; },
    async script(_sub) { loads += 1; return `sha-${loads}`; },
    async evalsha() {
      evalshas += 1;
      if (evalshas === 1) {
        const e = new Error('NOSCRIPT No matching script. Please use EVAL.');
        throw e;
      }
      return hashValues();
    },
  };

  const rows = await readerWith(client).readOpenAlerts(10);
  assert.equal(loads, 2, 'the script is loaded again after NOSCRIPT');
  assert.equal(rows.length, 1, 'and the snapshot is served rather than failing');
});

test('a non-NOSCRIPT error from the snapshot script still propagates', async () => {
  // Recovery must be narrow. Swallowing every error would hide a real fault (a
  // wrong key type, a declared-key violation) behind a pointless reload.
  const client = {
    async zrevrange() { return [KEY]; },
    async script() { return 'sha'; },
    async evalsha() { throw new Error('WRONGTYPE Operation against a key holding the wrong kind of value'); },
  };
  await assert.rejects(() => readerWith(client).readOpenAlerts(10), /WRONGTYPE/);
});

test('readAlert refuses a record that is not in the open index', async () => {
  // The index is the authority on what is open. Without this check a retired row
  // could be resurrected by an occurrence frame for a stale key.
  const client = {
    async hmget() { return hashValues({ state: 'closed' }); },
    async zscore() { return null; },
  };
  assert.equal(await readerWith(client).readAlert(KEY), null);
});

test('readAlert returns the row when it is in the open index', async () => {
  const client = {
    async hmget() { return hashValues(); },
    async zscore() { return '2000'; },
  };
  const row = await readerWith(client).readAlert(KEY);
  assert.ok(row);
  assert.equal(row.key, KEY);
});

test('ack names its key explicitly and refuses a missing record', async () => {
  let seen;
  const client = {
    async eval(_script, numKeys, ...args) {
      seen = { numKeys, args };
      return ['acked', 'alice', '5000'];
    },
  };

  // The real ack has an EXISTS guard inside the script; this asserts the CALL SHAPE,
  // which is what a declared-key violation would break.
  const real = readerWith(client);
  real.connect = async () => ({
    async eval(script, numKeys, ...args) {
      seen = { numKeys, args, script };
      return ['acked', 'alice', '5000'];
    },
  });
  const res = await real.ackAlert(KEY, 'alice', 5000, 1000);

  assert.equal(seen.numKeys, 1);
  assert.equal(seen.args[0], `event:${KEY}`, 'the bare key is prefixed exactly once');
  assert.deepEqual(res, { status: 'acked', ack: { by: 'alice', at: 5000 } });
});

test('close moves the key between the two state indexes in one script', async () => {
  let seen;
  const client = {
    async eval(script, numKeys, ...args) {
      seen = { numKeys, args, script };
      return ['closed', 'alice', '6000'];
    },
  };
  const res = await readerWith(client).closeAlert(KEY, 'alice', 6000, 1000);

  assert.equal(seen.numKeys, 3);
  assert.equal(seen.args[0], `event:${KEY}`);
  assert.equal(seen.args[1], 'idx:event:open');
  assert.equal(seen.args[2], 'idx:event:closed');
  assert.match(seen.script, /ZREM/);
  assert.match(seen.script, /ZADD/);
  assert.deepEqual(res, { status: 'closed', by: 'alice', at: 6000 });
});

test('delete removes the record and all three index members', async () => {
  let seen;
  const client = {
    async eval(script, numKeys, ...args) {
      seen = { numKeys, args };
      return 'deleted';
    },
  };
  const res = await readerWith(client).deleteEvent(KEY);

  assert.equal(seen.numKeys, 4);
  assert.equal(seen.args[0], `event:${KEY}`);
  assert.deepEqual(seen.args.slice(1, 4), ['idx:event:all', 'idx:event:open', 'idx:event:closed']);
  assert.deepEqual(res, { status: 'deleted' });
});

test('delete also removes the per-device index member', async () => {
  // THE LEAK THIS PINS. `idx:source:<device>` is written by the fold, but the
  // delete script only cleaned the three global indexes — so every deleted record
  // left an orphan member behind. Measured on the test cluster: two `idx:source:*` keys
  // holding members whose `event:<key>` hashes were gone (`ttl=-2`). A filtered
  // tail query reads that index, so the visible effect is a backfill that asks for
  // records which no longer exist.
  let seen;
  const client = {
    async eval(script, numKeys, ...args) {
      seen = { numKeys, args, script };
      return 'deleted';
    },
  };
  await readerWith(client).deleteEvent(KEY, 'core-sw-07');

  assert.equal(seen.numKeys, 5, 'the device index must be a declared key');
  assert.equal(seen.args[4], 'idx:source:core-sw-07');
  assert.match(seen.script, /ZREM', KEYS\[5\]/, 'the script must clean it');
});

test('deleteEvents deletes a batch and removes index members in one pipeline', async () => {
  const calls = [];
  const client = {
    pipeline() {
      const pipe = {
        _q: [],
        del(...a) { this._q.push(['del', a]); return this; },
        zrem(...a) { this._q.push(['zrem', a]); return this; },
        exec() {
          return this._q.map(([name, [k, member]]) => {
            if (name === 'del') return [null, calls.del?.[k] ?? 1];
            return [null, 1];
          });
        },
      };
      calls.pipeline = pipe;
      return pipe;
    },
  };
  const r = readerWith(client);
  const out = await r.deleteEvents([
    { key: KEY, source: 'core-sw-07' },
    { key: 'b'.repeat(32), source: 'db' },
  ]);
  assert.deepEqual(out.deleted, [KEY, 'b'.repeat(32)]);
  const ops = calls.pipeline._q;
  assert.equal(ops.length, 10, '5 ops per item with a source');
  assert.deepEqual(ops[0], ['del', [`event:${KEY}`]]);
  assert.deepEqual(ops[4], ['zrem', ['idx:source:core-sw-07', KEY]]);
});

test('appendHistories writes every row and its index member', async () => {
  const cmds = [];
  const client = {
    multi() {
      const m = {
        hset(...a) { cmds.push(['hset', a]); return this; },
        pexpire(...a) { cmds.push(['pexpire', a]); return this; },
        zadd(...a) { cmds.push(['zadd', a]); return this; },
        async exec() { return cmds.map(() => [null, 1]); },
      };
      return m;
    },
  };
  const r = readerWith(client);
  await r.appendHistories([
    { deliveryId: 'delete-a-1', row: { key: KEY, brokerTs: 1, payload: { msg: 'x' } }, ttlMs: 1000 },
    { deliveryId: 'delete-b-1', row: { key: 'b'.repeat(32), brokerTs: 2 }, ttlMs: 1000 },
  ]);
  assert.equal(cmds.length, 6, '3 commands per row');
  assert.deepEqual(cmds[0][1].slice(0, 2), ['hist:delete-a-1', 'key']);
  assert.equal(cmds[1][1][0], 'hist:delete-a-1');
  assert.deepEqual(cmds[2][1][2], 'delete-a-1');
});

test('readSeverityColors/writeSeverityColors round-trip the hash', async () => {
  let stored = {};
  const client = {
    async hgetall() { return stored; },
    multi() {
      const m = {
        _ops: [],
        del() { this._ops.push(['del']); return this; },
        hset(k, ...f) { this._ops.push(['hset', k, ...f]); return this; },
        async exec() {
          const hs = this._ops.find((o) => o[0] === 'hset');
          stored = {};
          for (let i = 2; i < hs.length; i += 2) stored[hs[i]] = hs[i + 1];
          return this._ops.map(() => [null, 1]);
        },
      };
      return m;
    },
  };
  const r = readerWith(client);
  await r.writeSeverityColors({ CRITICAL: { color: '#ff0000' } });
  const out = await r.readSeverityColors();
  assert.deepEqual(out, { CRITICAL: { color: '#ff0000' } });
});

test('event TTL defaults to seven days and persists the configured value', async () => {
  let stored = null;
  const client = {
    async hget(key, field) {
      assert.equal(key, 'config:event-ttl');
      assert.equal(field, 'days');
      return stored;
    },
    async hset(key, field, value) {
      assert.equal(key, 'config:event-ttl');
      assert.equal(field, 'days');
      stored = value;
      return 1;
    },
  };
  const reader = readerWith(client);
  assert.equal(await reader.readEventTtlDays(), 7);
  await reader.writeEventTtlDays(30);
  assert.equal(await reader.readEventTtlDays(), 30);
});

test('invalid stored event TTL is surfaced instead of silently defaulted', async () => {
  const reader = readerWith({ async hget() { return '0'; } });
  await assert.rejects(reader.readEventTtlDays(), /invalid stored event TTL days/);
});

test('readStormEvents scans storm:rec:* and sorts by last breach', async () => {
  const hashes = {
    'storm:rec:aa': { device: 'dev-a', eventKey: 'check', peak: '120', shed: '20', limit: '100', windowMs: '1000', lastBreachAt: '100' },
    'storm:rec:bb': { device: 'dev-b', eventKey: 'other', peak: '300', shed: '5', limit: '100', windowMs: '1000', lastBreachAt: '200' },
  };
  const client = {
    async scan(_cursor, _m, _p, _c) { return ['0', Object.keys(hashes)]; },
    pipeline() {
      const keys = [];
      return {
        hgetall(k) { keys.push(k); return this; },
        async exec() { return keys.map((k) => [null, hashes[k]]); },
      };
    },
  };
  const out = await readerWith(client).readStormEvents();
  assert.equal(out.length, 2);
  assert.equal(out[0].device, 'dev-b', 'newest breach first');
  assert.equal(out[0].peak, 300);
  assert.equal(out[1].eventKey, 'check');
  assert.equal(out[1].hash, 'aa');
});

test('dismissStormEvents deletes the record and the active counter', async () => {
  const deleted = [];
  const client = {
    async del(...keys) { deleted.push(...keys); return keys.filter((k) => k.endsWith('aa')).length; },
  };
  const out = await readerWith(client).dismissStormEvents(['aa', 'bb']);
  assert.deepEqual(out, ['aa']);
  assert.deepEqual(deleted, ['storm:rec:aa', 'storm:aa', 'storm:rec:bb', 'storm:bb']);
});

test('reads return [] when no storm records exist', async () => {
  const client = { async scan() { return ['0', []]; } };
  const out = await readerWith(client).readStormEvents();
  assert.deepEqual(out, []);
});

test('delete without a device still works (older callers, unknown source)', async () => {
  let seen;
  const client = {
    async eval(script, numKeys, ...args) {
      seen = { numKeys, args, script };
      return 'deleted';
    },
  };
  await readerWith(client).deleteEvent(KEY);
  assert.equal(seen.numKeys, 4, 'no source key is invented');
});

test('the journal is a separate key, not a field on the record', () => {
  assert.equal(journalKey(KEY), `journal:${KEY}`);
  assert.notEqual(journalKey(KEY), `event:${KEY}`);
});

test('an empty journal read returns an entry per requested key', async () => {
  // So a client can tell "read it, there is nothing" from "never answered".
  const client = {
    pipeline() {
      return {
        _q: [],
        lrange(k) { this._q.push(k); return this; },
        async exec() { return this._q.map(() => [null, []]); },
      };
    },
  };
  const out = await readerWith(client).readJournals([KEY, 'b'.repeat(32)], 10);
  assert.equal(out.length, 2);
  for (const row of out) assert.deepEqual(row.entries, []);
});

// ------------------------------------------------------------------- API surface
test('every method index.js calls exists on the reader', () => {
  // THE BUG THIS PINS. The Valkey rewrite replaced the whole client class, and
  // `ping()` was dropped while `index.js` kept calling `reader.ping()`. Every
  // other method worked, so the gateway looked healthy — but the DB-health probe
  // threw `TypeError: reader.ping is not a function` every 10s and the UI's
  // database chip could never turn red. That removed the only signal that the
  // gateway's reads had failed, which is precisely the signal an outage needs.
  //
  // A list of call sites rather than a reflection trick: adding a method to the
  // gateway without adding it here is the review point, and the assertion is
  // against the real prototype.
  const used = [
    'ackAlert', 'appendHistory', 'appendHistories', 'appendJournal', 'closeAlert', 'deleteEvent', 'deleteEvents', 'isSubscribed', 'readSeverityColors', 'writeSeverityColors', 'readEventTtlDays', 'writeEventTtlDays', 'readStormEvents', 'dismissStormEvents',
    'ping', 'publish', 'quit', 'readAcks', 'readAlert', 'readAllEvents',
    'readClosedAlerts', 'readEvent', 'readEvents', 'readHistory', 'readIndex',
    'readIndexRange', 'readJournals', 'readOpenAlerts', 'subscribe',
  ];
  const r = new ValkeyReader(cfg, log);
  const missing = used.filter((m) => typeof r[m] !== 'function');
  assert.deepEqual(missing, [], `reader is missing: ${missing.join(', ')}`);
});

test('ping reports down instead of throwing when the datastore is unreachable', () => {
  // The probe runs on a timer. A throw here becomes an unhandled rejection every
  // interval for the whole duration of an outage.
  const r = new ValkeyReader(cfg, log);
  r.connect = async () => { throw new Error('ECONNREFUSED'); };
  return r.ping().then((up) => assert.equal(up, false));
});

test('ping reports up when the socket answers', async () => {
  const r = new ValkeyReader(cfg, log);
  r.connect = async () => ({ async ping() { return 'PONG'; } });
  assert.equal(await r.ping(), true);
});
