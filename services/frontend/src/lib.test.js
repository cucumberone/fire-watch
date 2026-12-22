/**
 * Tests for the frontend's pure logic.
 *   node --test src/
 */
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { gunzipSync } from 'node:zlib';
import {
  resolveWsUrl,
  isCompressedField,
  decodeField,
  decodePayload,
  applyAlert,
  insertEvent,
  insertAllEvent,
  allEventRowKey,
  backoffDelay,
  isRetirement,
  resolveTheme,
  severityRowClass,
  colourSeverity,
  toViewEvent,
  recordEntries,
  formatClock,
  ENRICHED_FIELDS,
  ENRICHED_WIRE_KEY,
  COLUMN_DEFAULTS,
  COLUMN_KEYS,
  configuredColumns,
  mergeColumns,
  visibleColumns,
  normaliseHidden,
  defaultHidden,
  WIRE_FIELD,
  SEVERITY_RANK,
  isUnsupportedOpError,
  isTimeField,
  filterEvents,
  eventSeverities,
  tabBadgeCount,
  linkState,
  formatTimeValue,
  defaultIngestSchema,
  resolveIngestSchema,
  ingestSchemaKeys,
  ingestKeyLabel,
  identifierPolicyText,
  isValidIngestKey,
  INGEST_CORE_KEYS,
  INGEST_DEFAULT_KEYS,
  MAX_KEY_LEN,
  SEVERITY_COLOR_DEFAULTS,
  SEVERITY_COLOR_KEYS,
  mergeSeverityColors,
  defaultSeverityColors,
  DEFAULT_EVENT_TTL_DAYS,
  isValidEventTtlDays,
  DEFAULT_HISTORY_MAX_BYTES,
  HISTORY_MAX_BYTES_LIMITS,
  DEFAULT_JOURNAL_MAX_ENTRIES,
  JOURNAL_MAX_ENTRIES_LIMITS,
  isValidHistoryMaxBytes,
  isValidJournalMaxEntries,
  MB,
  STORM_CONFIG_DEFAULTS,
  STORM_CONFIG_LIMITS,
  isValidStormConfigValue,
  mergeStormConfig,
  isValidHistoryRange,
  formatDuration,
  sharePercent,
  cleanHexColor,
  contrastText,
  blendHex,
  severityPaletteVars,
} from './lib.js';

test('event TTL accepts positive whole days within the supported range', () => {
  assert.equal(DEFAULT_EVENT_TTL_DAYS, 7);
  assert.equal(isValidEventTtlDays(1), true);
  assert.equal(isValidEventTtlDays(30), true);
  assert.equal(isValidEventTtlDays(0), false);
  assert.equal(isValidEventTtlDays(1.5), false);
  assert.equal(isValidEventTtlDays(Number.MAX_SAFE_INTEGER), false);
});

test('history capacity guard and journal cap validators enforce their ranges', () => {
  assert.equal(DEFAULT_HISTORY_MAX_BYTES, 80 * MB);
  assert.equal(isValidHistoryMaxBytes(HISTORY_MAX_BYTES_LIMITS.min), true);
  assert.equal(isValidHistoryMaxBytes(HISTORY_MAX_BYTES_LIMITS.max), true);
  assert.equal(isValidHistoryMaxBytes(HISTORY_MAX_BYTES_LIMITS.min - 1), false);
  assert.equal(isValidHistoryMaxBytes(1.5), false);
  assert.equal(DEFAULT_JOURNAL_MAX_ENTRIES, 200);
  assert.equal(isValidJournalMaxEntries(JOURNAL_MAX_ENTRIES_LIMITS.min), true);
  assert.equal(isValidJournalMaxEntries(JOURNAL_MAX_ENTRIES_LIMITS.max), true);
  assert.equal(isValidJournalMaxEntries(0), false);
  assert.equal(isValidJournalMaxEntries(5001), false);
});

test('history capacity and journal cap are shared configuration pages', () => {
  assert.match(appSrc, /ws\.send\(JSON\.stringify\(\{ op: 'historyMaxBytes' \}\)\)/);
  assert.match(appSrc, /ws\.send\(JSON\.stringify\(\{ op: 'journalConfig' \}\)\)/);
  assert.match(appSrc, /op: 'setHistoryMaxBytes'/);
  assert.match(appSrc, /op: 'setJournalConfig'/);
  assert.match(appSrc, /\['journal-config', 'Journal', StickyNote2Icon\]/);
  assert.match(appSrc, /\{area === 'journal-config' \?/);
});

test('storm config accepts valid values and falls back to defaults', () => {
  assert.deepEqual(STORM_CONFIG_DEFAULTS, {
    enabled: true, maxPerWindow: 100, windowMs: 1000, recordTtlMs: 3600000,
  });
  assert.equal(isValidStormConfigValue('maxPerWindow', STORM_CONFIG_LIMITS.maxPerWindow.min), true);
  assert.equal(isValidStormConfigValue('maxPerWindow', 0), false);
  assert.equal(isValidStormConfigValue('windowMs', 99), false);
  assert.equal(isValidStormConfigValue('recordTtlMs', 999), false);
  assert.deepEqual(mergeStormConfig({ enabled: false, maxPerWindow: 50, windowMs: 500, recordTtlMs: 60000 }), {
    enabled: false, maxPerWindow: 50, windowMs: 500, recordTtlMs: 60000,
  });
  assert.deepEqual(mergeStormConfig({ enabled: 'yes', maxPerWindow: 0 }), STORM_CONFIG_DEFAULTS);
});

const gunzip = async (bytes) => gunzipSync(Buffer.from(bytes));
import { gzipSync } from 'node:zlib';
const gzField = (s) => ({ __gz: gzipSync(Buffer.from(s, 'utf8')).toString('base64') });

// ------------------------------------------------------------------ ws url
test('resolveWsUrl returns the configured URL when not resolving from page', () => {
  const url = resolveWsUrl(
    { wsUrl: 'wss://ws.example.com', resolveWsHostFromPage: false },
    '192.168.1.5',
    true,
  );
  assert.equal(url, 'wss://ws.example.com/');
});

test('resolveWsUrl substitutes the page host when asked', () => {
  const url = resolveWsUrl(
    { wsUrl: 'ws://127.0.0.1:30300', resolveWsHostFromPage: true },
    '192.168.50.4',
    false,
  );
  assert.equal(url, 'ws://192.168.50.4:30300/');
});

test('resolveWsUrl upgrades ws to wss on an https page', () => {
  // A ws:// URL on an https page is blocked as mixed content. Upgrading is
  // better than a silent failure.
  const url = resolveWsUrl(
    { wsUrl: 'ws://127.0.0.1:30300', resolveWsHostFromPage: true },
    'example.com',
    true,
  );
  assert.ok(url.startsWith('wss://'), url);
});

test('resolveWsUrl returns empty for a missing or invalid url', () => {
  assert.equal(resolveWsUrl({}, 'h', false), '');
  assert.equal(resolveWsUrl({ wsUrl: 'not a url' }, 'h', false), '');
});

// ------------------------------------------------------------------- decoding
test('isCompressedField recognises the wire shape', () => {
  assert.equal(isCompressedField({ __gz: 'abc' }), true);
  assert.equal(isCompressedField('plain'), false);
  assert.equal(isCompressedField({ other: 1 }), false);
  assert.equal(isCompressedField(null), false);
});

test('decodeField passes plain values straight through', async () => {
  assert.equal(await decodeField('hello', gunzip, 1024), 'hello');
});

test('decodeField decompresses a gzip field', async () => {
  const original = 'line\n'.repeat(100);
  const decoded = await decodeField(gzField(original), gunzip, 1_000_000);
  assert.equal(decoded, original);
});

test('decodeField degrades to a marker on corrupt data instead of throwing', async () => {
  const bad = { __gz: Buffer.from('not gzip at all').toString('base64') };
  const decoded = await decodeField(bad, gunzip, 1024);
  assert.equal(decoded, '[undecodable payload]');
});

test('decodeField truncates an oversized expansion', async () => {
  const big = 'a'.repeat(5000);
  const decoded = await decodeField(gzField(big), gunzip, 100);
  assert.ok(decoded.startsWith('aaaa'));
  assert.ok(decoded.includes('truncated'), decoded.slice(-40));
});

test('decodePayload decodes only the compressed fields', async () => {
  const msgc = 'trace\n'.repeat(500);
  const payload = { msg: 'disk failing', msgc: gzField(msgc) };
  const out = await decodePayload(payload, gunzip, 1_000_000);
  assert.equal(out.msg, 'disk failing');
  assert.equal(out.msgc, msgc);
});

// --------------------------------------------------------------- alert folding
test('applied=0 leaves alert state untouched', () => {
  const map = new Map([['a:t', { key: 'a:t', severity: 'CRITICAL', count: 1 }]]);
  const next = applyAlert(map, { key: 'a:t', applied: 0, event: { severity: 'CLOSE' } });
  assert.deepEqual([...next.keys()], ['a:t']);
  assert.equal(next.get('a:t').severity, 'CRITICAL');
});

test('applied=1 creates and then increments an alert', () => {
  let map = new Map();
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'CRITICAL', brokerTs: 1000 } });
  assert.equal(map.get('a:t').count, 1);
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'CRITICAL', brokerTs: 2000 } });
  assert.equal(map.get('a:t').count, 2);
  assert.equal(map.get('a:t').lastSeen, 2000);
  assert.equal(map.get('a:t').firstSeen, 1000);
});

test('applied=2 moves lastSeen and DOES increment count', () => {
  // 2 is kept as an alias for 1 so a gateway on the previous build cannot freeze
  // a row mid-rollout. Both mean "applied"; duplicates never reach this branch
  // because the fold drops them and returns 0.
  let map = new Map([['a:t', { key: 'a:t', severity: 'WARNING', count: 5, firstSeen: 1, lastSeen: 100 }]]);
  map = applyAlert(map, { key: 'a:t', applied: 2, event: { severity: 'CRITICAL', brokerTs: 900 } });
  assert.equal(map.get('a:t').count, 6, 'an applied event is counted');
  assert.equal(map.get('a:t').lastSeen, 900, 'last occurrence always moves');
  assert.equal(map.get('a:t').severity, 'CRITICAL', 'severity escalation is still shown');
});

test('lastSeen never moves BACKWARDS, whatever the frame carries', () => {
  // THE BUG THIS PINS. One arrival produces TWO frames — `op: event` (carrying
  // brokerTs) and `op: alert` (usually carrying neither `event` nor `row`). If the
  // alert frame lands second with an older timestamp, or with a `row` whose
  // lastSeen predates what the event frame already wrote, the column went
  // backwards: measured 21:51:11 -> 21:51:07 while Count climbed 2 -> 3.
  //
  // "Last occurrence" is read as a monotonic clock. It must never retreat.
  let map = new Map();
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'WARNING', brokerTs: 2000 } });
  assert.equal(map.get('a:t').lastSeen, 2000);

  // An `op: alert` frame with a STALE row must not pull it back.
  map = applyAlert(map, { key: 'a:t', applied: 1, row: { severity: 'WARNING', lastSeen: 1000, count: 2 } });
  assert.equal(map.get('a:t').lastSeen, 2000, 'a stale row cannot rewind lastSeen');

  // Nor can an older event brokerTs.
  map = applyAlert(map, { key: 'a:t', applied: 2, event: { severity: 'WARNING', brokerTs: 1500 } });
  assert.equal(map.get('a:t').lastSeen, 2000);

  // A newer value always wins.
  map = applyAlert(map, { key: 'a:t', applied: 1, row: { severity: 'WARNING', lastSeen: 3000, count: 3 } });
  assert.equal(map.get('a:t').lastSeen, 3000);
});

test('an applied frame with no event and no row still moves lastSeen forward', () => {
  // The common case: `op: alert` for a NEW occurrence carries neither. Falling
  // back to Date.now() is what keeps the column alive, so it must not be
  // defeated by the "never rewind" clamp when the stored value is older.
  let map = new Map([['a:t', { key: 'a:t', severity: 'WARNING', count: 1, firstSeen: 1, lastSeen: 1000 }]]);
  const before = Date.now();
  map = applyAlert(map, { key: 'a:t', applied: 1 });
  const got = map.get('a:t').lastSeen;
  assert.ok(got >= before, `lastSeen must advance to now, got ${got}`);
  assert.equal(map.get('a:t').count, 2);
});

// --------------------------------------------------- duplicate handling (drop)
// A true duplicate never reaches the client: the fold's (timestamp, id)
// watermark returns 0 for it, so there is no "coalesced" concept and no "+N"
// marker. Count counts events; Last occurrence is the newest event's arrival.
test('applied=0 (a dropped duplicate) changes nothing at all', () => {
  const before = { key: 'a:t', severity: 'CRITICAL', count: 4, firstSeen: 1, lastSeen: 500 };
  const map = applyAlert(new Map([['a:t', before]]), {
    key: 'a:t',
    applied: 0,
    event: { severity: 'CLOSE', brokerTs: 999 },
  });
  const after = map.get('a:t');
  assert.equal(after.count, 4, 'a duplicate must not increment count');
  assert.equal(after.lastSeen, 500, 'a duplicate must not move last occurrence');
  assert.equal(after.severity, 'CRITICAL', 'a duplicate must not change severity');
});

test('every counted event advances last occurrence', () => {
  let map = new Map();
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'WARNING', brokerTs: 1000 } });
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'WARNING', brokerTs: 2000 } });
  map = applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'WARNING', brokerTs: 3000 } });
  assert.equal(map.get('a:t').count, 3);
  assert.equal(map.get('a:t').firstSeen, 1000, 'first occurrence never moves');
  assert.equal(map.get('a:t').lastSeen, 3000, 'last occurrence tracks the newest event');
});

test('applied=3 removes the alert', () => {
  const map = new Map([['a:t', { key: 'a:t' }]]);
  const next = applyAlert(map, { key: 'a:t', applied: 3, event: {} });
  assert.equal(next.has('a:t'), false);
});

test('applyAlert never mutates the input map', () => {
  const map = new Map([['a:t', { key: 'a:t', count: 1, severity: 'CRITICAL' }]]);
  const before = map.get('a:t').count;
  applyAlert(map, { key: 'a:t', applied: 1, event: { severity: 'CRITICAL', brokerTs: 5 } });
  assert.equal(map.get('a:t').count, before);
});

// ------------------------------------------------------------------ event list
test('insertEvent keeps the list sorted by broker timestamp', () => {
  let list = [];
  list = insertEvent(list, { id: 'b', brokerTs: 200 }, 10);
  list = insertEvent(list, { id: 'a', brokerTs: 100 }, 10);
  list = insertEvent(list, { id: 'c', brokerTs: 300 }, 10);
  assert.deepEqual(list.map((e) => e.id), ['a', 'b', 'c']);
});

test('insertEvent ignores a true duplicate (same id AND brokerTs)', () => {
  // It previously ignored any repeated id, which was wrong: an absorbed repeat
  // keeps the original id and only differs by brokerTs, and the tail must show
  // each arrival. Only an identical frame is a duplicate.
  let list = insertEvent([], { id: 'a', brokerTs: 1 }, 10);
  list = insertEvent(list, { id: 'a', brokerTs: 1 }, 10);
  assert.equal(list.length, 1);
});

test('insertEvent trims to the limit, keeping the newest', () => {
  let list = [];
  for (let i = 0; i < 10; i += 1) list = insertEvent(list, { id: `e${i}`, brokerTs: i }, 3);
  assert.equal(list.length, 3);
  assert.deepEqual(list.map((e) => e.id), ['e7', 'e8', 'e9']);
});

// ------------------------------------------------------------- all-events list
test('insertAllEvent de-duplicates on the RECORD KEY, not the message id', () => {
  // The All Events tab is "what is STORED", and storage is ONE record per
  // CONDITION. Two arrivals of the same condition — different message ids, same
  // record key — are one row here, because the query behind this tab returns one
  // row for them. Keeping both would make the list disagree with its own query.
  const KEY = 'a'.repeat(32);
  let list = insertAllEvent([], { id: 'msg-1', key: KEY, brokerTs: 1000 }, 10);
  list = insertAllEvent(list, { id: 'msg-2', key: KEY, brokerTs: 2000 }, 10);
  assert.equal(list.length, 1);
  assert.equal(list[0].brokerTs, 1000);
});

test('a live row and a queried row for one record collapse to ONE row', () => {
  // THE BUG THIS PINS. The two sources carry different identities for the same
  // record:
  //
  //   a queried row (gateway _row())     id === key === <32-hex>
  //   a live row    (worker op: event)   id === <message id>, key === <32-hex>
  //
  // De-duplicating on `id` therefore failed to collapse them, so any record that
  // arrived live and was later returned by an `op: allEvents` query appeared
  // TWICE — once with a message id, once with the record key.
  const KEY = 'b'.repeat(32);
  const queried = { id: KEY, key: KEY, brokerTs: 1000 };
  const live = { id: 'mwdsycxk-0002-mcgau7', key: KEY, brokerTs: 1000 };
  const list = insertAllEvent([queried], live, 10);
  assert.equal(list.length, 1, 'one record, one row, whichever way it arrived');
});

test('a frame from an older worker with no key still de-duplicates on id', () => {
  // Rolling update: an older worker publishes no `key`. Falling back to `id` keeps
  // such a frame from adding a duplicate row on every redelivery.
  let list = insertAllEvent([], { id: 'old-1', brokerTs: 1000 }, 10);
  list = insertAllEvent(list, { id: 'old-1', brokerTs: 2000 }, 10);
  assert.equal(list.length, 1);
});

test('allEventRowKey uses the record key, so every row lookup agrees', () => {
  // The selection list, the React key and the right-click lookup all build this
  // string. When they were three copies (`id` in one place, `key` in another) a
  // freshly-selected live row could not be found again, so Delete acted on
  // nothing.
  const KEY = 'c'.repeat(32);
  const live = { id: 'msg-1', key: KEY, brokerTs: 1000 };
  const queried = { id: KEY, key: KEY, brokerTs: 1000 };
  assert.equal(allEventRowKey(live), allEventRowKey(queried));
  assert.equal(allEventRowKey(live), `${KEY}@1000`);
  // An older frame with no `key` still produces a usable, unique key.
  assert.equal(allEventRowKey({ id: 'old-1', brokerTs: 5 }), 'old-1@5');
});

test('allEventRowKey keeps same-millisecond records distinct', () => {
  // Two conditions reported in the same millisecond share brokerTs. React needs
  // unique keys, so the record key has to stay in the composition.
  const a = { key: 'a'.repeat(32), brokerTs: 1000 };
  const b = { key: 'b'.repeat(32), brokerTs: 1000 };
  assert.notEqual(allEventRowKey(a), allEventRowKey(b));
});

test('insertAllEvent keeps the list sorted and trims the oldest', () => {
  let list = [];
  list = insertAllEvent(list, { id: 'c', brokerTs: 300 }, 10);
  list = insertAllEvent(list, { id: 'a', brokerTs: 100 }, 10);
  list = insertAllEvent(list, { id: 'b', brokerTs: 200 }, 10);
  assert.deepEqual(list.map((e) => e.id), ['a', 'b', 'c']);
  for (let i = 0; i < 10; i += 1) list = insertAllEvent(list, { id: `x${i}`, brokerTs: 1000 + i }, 3);
  assert.equal(list.length, 3);
  assert.deepEqual(list.map((e) => e.id), ['x7', 'x8', 'x9']);
});

// -------------------------------------------------------------------- severity
test('retirement severities are recognised', () => {
  assert.equal(isRetirement('CLOSE'), true);
  assert.equal(isRetirement('HARMLESS'), true);
  assert.equal(isRetirement('CRITICAL'), false);
});

test('severity ranks order FATAL first and retirement last', () => {
  assert.ok(SEVERITY_RANK.FATAL < SEVERITY_RANK.CRITICAL);
  assert.ok(SEVERITY_RANK.CRITICAL < SEVERITY_RANK.WARNING);
  assert.ok(SEVERITY_RANK.WARNING < SEVERITY_RANK.HARMLESS);
});

// -------------------------------------------------------------------- backoff
test('backoffDelay grows and is capped', () => {
  const first = backoffDelay(0, { base: 500, cap: 30000 });
  assert.ok(first >= 250 && first <= 500, String(first));
  const later = backoffDelay(20, { base: 500, cap: 30000 });
  assert.ok(later <= 30000, String(later));
});

// ---------------------------------------------------------------------- theme
test('resolveTheme follows the system setting on auto', () => {
  assert.equal(resolveTheme('auto', true), 'dark');
  assert.equal(resolveTheme('auto', false), 'light');
});

test('resolveTheme honours an explicit choice over the system setting', () => {
  assert.equal(resolveTheme('dark', false), 'dark');
  assert.equal(resolveTheme('light', true), 'light');
});

test('resolveTheme treats an unknown preference as auto', () => {
  assert.equal(resolveTheme(undefined, true), 'dark');
  assert.equal(resolveTheme('purple', false), 'light');
});

// ------------------------------------------------------------- row colouring
test('severityRowClass lowercases the severity', () => {
  assert.equal(severityRowClass('FATAL'), 'row-fatal');
  assert.equal(severityRowClass('HARMLESS'), 'row-harmless');
});

test('severityRowClass appends extra classes and survives a missing severity', () => {
  assert.equal(severityRowClass('CLOSE', 'retirement'), 'row-close retirement');
  // An unknown severity must still get a class, or the row-colour mode would
  // silently leave it unstyled.
  assert.equal(severityRowClass(undefined), 'row-unknown');
});

// --------------------------------------------------------- wire → view rename
test('WIRE_FIELD is the single source of the rename', () => {
  assert.equal(WIRE_FIELD.summary, 'msg');
  assert.equal(WIRE_FIELD.msgCompleteString, 'msgc');
});

test('toViewEvent renames msg and msgc to summary and msgCompleteString', () => {
  const view = toViewEvent({
    id: 'e1',
    severity: 'CRITICAL',
    payload: { msg: 'disk failing', msgc: 'full trace' },
  });
  assert.equal(view.summary, 'disk failing');
  assert.equal(view.msgCompleteString, 'full trace');
  assert.equal(view.id, 'e1');
  assert.equal(view.severity, 'CRITICAL');
});

test('toViewEvent keeps the wire fields so nothing downstream breaks', () => {
  // A caller that still reads evt.payload.msg must not suddenly get undefined.
  const view = toViewEvent({ payload: { msg: 'a', msgc: 'b' } });
  assert.equal(view.payload.msg, 'a');
  assert.equal(view.payload.msgc, 'b');
});

test('toViewEvent yields empty strings, never undefined', () => {
  // A row must never render the literal text "undefined".
  for (const input of [undefined, null, {}, { payload: null }, { payload: {} }]) {
    const view = toViewEvent(input);
    assert.equal(view.summary, '', JSON.stringify(input));
    assert.equal(view.msgCompleteString, '', JSON.stringify(input));
  }
});

test('toViewEvent never stringifies a compressed field into "[object Object]"', () => {
  // A compressed field is `{__gz: "<base64>"}`. `String({})` is "[object Object]",
  // and that is literally what the All events details fold rendered: the QUERY
  // paths mapped events with `toViewEvent` and skipped `decodePayload`, so `msgc`
  // reached this function still compressed. A field with no text yet must yield
  // '' so the row hides its disclosure rather than offering garbage — and a plain
  // object where a string was expected must do the same.
  const gz = { __gz: 'H4sIAAAAAAAAA0tMSgYAAAD//wMA' };
  const view = toViewEvent({ payload: { msg: 'summary ok', msgc: gz } });
  assert.equal(view.msgCompleteString, '');
  assert.equal(view.summary, 'summary ok', 'an uncompressed sibling still renders');

  // A compressed SUMMARY likewise must not render as an object.
  assert.equal(toViewEvent({ payload: { msg: gz } }).summary, '');

  // Any other stray object, e.g. a producer that sent a nested structure.
  assert.equal(toViewEvent({ payload: { msgc: { a: 1 } } }).msgCompleteString, '');
});

test('toViewEvent keeps the untouched wire record for the inspector', () => {
  // Without this the right-click panel would list every field twice: once as
  // `payload.CIF` and once as the derived `cif`.
  const wire = { id: 'e1', payload: { msg: 'a', CIF: 'c1' } };
  const view = toViewEvent(wire);
  assert.equal(view.wire, wire);
  assert.equal(view.wire.payload.CIF, 'c1');
  // The wire record must not itself gain the derived keys.
  assert.ok(!('cif' in view.wire));
});

test('toViewEvent never mutates the input event', () => {
  const evt = { payload: { msg: 'x', msgc: 'y' } };
  const snapshot = JSON.parse(JSON.stringify(evt));
  toViewEvent(evt);
  assert.deepEqual(evt, snapshot);
});

// ------------------------------------------------------ occurrence + enrichment
test('toViewEvent falls back to the event time for both occurrences', () => {
  // One raw event is its own first and last occurrence, count 1. That is the
  // honest answer; inventing a wider window would be a guess.
  const view = toViewEvent({ brokerTs: 1_700_000_000_000, payload: {} });
  assert.equal(view.firstOccurrence, 1_700_000_000_000);
  assert.equal(view.lastOccurrence, 1_700_000_000_000);
  assert.equal(view.count, 1);
});

test('toViewEvent prefers worker-enriched occurrence fields', () => {
  const view = toViewEvent({
    brokerTs: 5000,
    payload: {
      FirstOccurrence: 1000,
      LastOccurrence: 4000,
      Count: 7,
    },
  });
  assert.equal(view.firstOccurrence, 1000);
  assert.equal(view.lastOccurrence, 4000);
  assert.equal(view.count, 7);
});

test('toViewEvent keeps the RECORD episode bounds when the payload has none', () => {
  // Regression: All events rendered `firstOccurrence` straight from this mapper,
  // which only consulted the payload and then fell back to `brokerTs`. `brokerTs`
  // is rewritten on every delivery, so after three identical events the All events
  // tab showed first == last == the newest delivery while Count was 3 — and the
  // Open alerts tab, which reads `firstSeen` off the row, showed the true start.
  // Two tabs, one record, disagreeing. The fold's values must win over `brokerTs`.
  const view = toViewEvent({
    brokerTs: 3000,          // newest delivery, NOT the episode start
    firstOccurrence: 1000,   // the fold's `firstSeen`
    lastOccurrence: 3000,    // the fold's `lastSeen`
    payload: {},
  });
  assert.equal(view.firstOccurrence, 1000, 'must not use brokerTs as the start');
  assert.equal(view.lastOccurrence, 3000);
});

test('toViewEvent falls back to lastSeen when the row only carries that', () => {
  const view = toViewEvent({ brokerTs: 3000, lastSeen: 2500, payload: {} });
  assert.equal(view.lastOccurrence, 2500);
});

test('a payload occurrence field still beats the record field', () => {
  // A producer that reports its own window is authoritative: the fold bounds are
  // when the BROKER saw the condition, not when the device observed it.
  const view = toViewEvent({
    brokerTs: 3000,
    firstOccurrence: 1000,
    payload: { FirstOccurrence: 500 },
  });
  assert.equal(view.firstOccurrence, 500);
});

test('toViewEvent maps the record count onto alertCount', () => {
  // The All events table renders `alertCount` — a name left over from when that
  // column was a rollup joined in from a separate alert hash. The row IS the record
  // now, so the fold's `count` is that same number, but nothing copied it across and
  // the column read `—` on every row: the `EVT_*` schema has no producer `Count`
  // field, so the payload never supplied one.
  const view = toViewEvent({ brokerTs: 3000, count: 3, payload: {} });
  assert.equal(view.alertCount, 3, 'the row count must reach the column that renders it');
});

test('alertCount is null when nothing has told us the count', () => {
  // `null` renders as `—`, which is the honest answer. Falling back to 1 would
  // claim "reported once" for a record we know nothing about.
  const view = toViewEvent({ brokerTs: 3000, payload: {} });
  assert.equal(view.alertCount, null);
});

test('a producer Count wins over the record count', () => {
  const view = toViewEvent({ brokerTs: 3000, count: 5, payload: { Count: 9 } });
  assert.equal(view.alertCount, 9);
});
test('toViewEvent accepts snake_case and camelCase occurrence spellings', () => {
  const snake = toViewEvent({ payload: { first_occurrence: 10, last_occurrence: 20, count: 3 } });
  assert.equal(snake.firstOccurrence, 10);
  assert.equal(snake.lastOccurrence, 20);
  assert.equal(snake.count, 3);

  const camel = toViewEvent({ payload: { firstOccurrence: 11, lastOccurrence: 21, count: 4 } });
  assert.equal(camel.firstOccurrence, 11);
  assert.equal(camel.count, 4);
});

test('toViewEvent parses ISO occurrence strings', () => {
  const view = toViewEvent({
    payload: { FirstOccurrence: '2026-11-09T12:00:00.000Z', LastOccurrence: '2026-11-09T12:05:00.000Z' },
  });
  assert.equal(view.firstOccurrence, Date.parse('2026-11-09T12:00:00.000Z'));
  assert.equal(view.lastOccurrence, Date.parse('2026-11-09T12:05:00.000Z'));
});

test('toViewEvent rejects a nonsense count instead of rendering NaN', () => {
  for (const bad of [0, -3, 'lots', '', null, undefined, NaN]) {
    assert.equal(toViewEvent({ payload: { Count: bad } }).count, 1, JSON.stringify(bad));
  }
});

test('toViewEvent maps the five enriched producer fields', () => {
  const view = toViewEvent({
    payload: {
      EVT_Device: 'core-sw-07',
      EVT_Agent: 'Prometheus',
      EVT_AgentOwner: 'AM-000042',
      EVT_EventKey: 'net.link.down',
      EVT_Environment: 'production',
    },
  });
  assert.equal(view.device, 'core-sw-07');
  assert.equal(view.agent, 'Prometheus');
  assert.equal(view.agentOwner, 'AM-000042');
  assert.equal(view.eventKey, 'net.link.down');
  assert.equal(view.environment, 'production');
});

test('toViewEvent tolerates lowerCamel spellings of the same fields', () => {
  // A producer that has already normalised its own casing should still render.
  const view = toViewEvent({
    payload: {
      device: 'd1',
      agent: 'a1',
      agentOwner: 'o1',
      eventKey: 'k1',
      environment: 'stage',
    },
  });
  assert.equal(view.device, 'd1');
  assert.equal(view.agent, 'a1');
  assert.equal(view.agentOwner, 'o1');
  assert.equal(view.eventKey, 'k1');
  assert.equal(view.environment, 'stage');
});

test('toViewEvent does not confuse the event key with the agent owner', () => {
  const view = toViewEvent({ payload: { EVT_EventKey: 'k1' } });
  assert.equal(view.eventKey, 'k1');
  assert.equal(view.agentOwner, '', 'only the event key was sent');
});

test('toViewEvent leaves enriched fields empty when the producer did not send them', () => {
  const view = toViewEvent({ payload: { msg: 'x' } });
  for (const f of ENRICHED_FIELDS) {
    assert.equal(view[f.key], '', f.key);
  }
});

test('ENRICHED_FIELDS covers exactly the fields the inspector relies on', () => {
  const view = toViewEvent({
    payload: {
      EVT_Device: 'd',
      EVT_Agent: 'a',
      EVT_AgentOwner: 'o',
      EVT_EventKey: 'k',
      EVT_Environment: 'e',
      EVT_Identifier: 'i',
      EVT_Details: 'x',
      EVT_URL: 'u',
    },
  });
  for (const f of ENRICHED_FIELDS) {
    assert.ok(f.key in view, `${f.key} is mapped`);
    // The wire spelling is not derivable from the view name: `url` maps to `EVT_URL`,
    // not `EVT_Url`, and `details` to `EVT_Details` which the ingress stores as
    // `msgc`. So the mapping is asserted against ENRICHED_WIRE_KEY, the one place
    // that states it.
    assert.ok(f.wire.includes(ENRICHED_WIRE_KEY[f.key]),
      `${f.key} lists the EVT_ wire spelling`);
  }
});

// ------------------------------------------------------------------- inspector
test('recordEntries flattens nested payloads with dotted paths', () => {
  const entries = recordEntries({
    id: 'e1',
    payload: { msg: 'disk failing', nested: { depth: 2 } },
  });
  const map = Object.fromEntries(entries);
  assert.equal(map.id, 'e1');
  assert.equal(map['payload.msg'], 'disk failing');
  assert.equal(map['payload.nested.depth'], '2');
  // The nested object itself must NOT appear as "[object Object]".
  assert.ok(!entries.some(([k]) => k === 'payload.nested'), 'container key leaked');
});

test('recordEntries indexes arrays and keeps empty containers visible', () => {
  const map = Object.fromEntries(recordEntries({
    tags: ['a', 'b'],
    empty: [],
    nothing: {},
  }));
  assert.equal(map['tags[0]'], 'a');
  assert.equal(map['tags[1]'], 'b');
  assert.equal(map.empty, '[]');
  assert.equal(map.nothing, '{}');
});

test('recordEntries omits undefined but shows null', () => {
  const entries = recordEntries({ absent: undefined, present: null, zero: 0 });
  const map = Object.fromEntries(entries);
  assert.ok(!('absent' in map), 'undefined should be omitted');
  assert.equal(map.present, 'null');
  assert.equal(map.zero, '0', '0 is a value, not absence');
});

test('recordEntries labels a still-compressed field rather than base64 noise', () => {
  const map = Object.fromEntries(recordEntries({ payload: { msgc: { __gz: 'AAAA' } } }));
  assert.ok(map['payload.msgc'].startsWith('[gzip'), map['payload.msgc']);
});

test('recordEntries survives a circular reference', () => {
  const cyclic = { a: 1 };
  cyclic.self = cyclic;
  // Cycles are not expected on the wire, but a stack overflow here would blank
  // the whole UI on a right-click.
  const map = Object.fromEntries(recordEntries(cyclic));
  assert.equal(map.a, '1');
  assert.equal(map.self, '[circular]');
  assert.deepEqual(recordEntries({}), []);
  assert.deepEqual(recordEntries(null), []);
});

// ---------------------------------------------------------------- formatClock
// The format is fixed at YYYY-MM-DD HH:MM:SS in 24-hour LOCAL time. It is
// hand-rolled rather than locale-based so every operator sees the same string,
// and so a 12-hour clock cannot hide the AM/PM distinction off the edge of a
// narrow column.
test('formatClock returns empty for unusable times', () => {
  assert.equal(formatClock(undefined), '');
  assert.equal(formatClock(NaN), '');
  assert.equal(formatClock(null), '');
  assert.equal(formatClock('not a number'), '');
});

test('formatClock renders YYYY-MM-DD HH:MM:SS', () => {
  // Built from local components so the assertion is timezone-independent.
  const d = new Date(2026, 10, 9, 13, 5, 7); // 9 Nov 2026, 13:05:07 local
  assert.equal(formatClock(d.getTime()), '2026-11-09 13:05:07');
});

test('formatClock is 24-hour, so 1pm is 13 not 01', () => {
  const am = new Date(2026, 0, 2, 1, 4, 9);
  const pm = new Date(2026, 0, 2, 13, 4, 9);
  assert.equal(formatClock(am.getTime()), '2026-01-02 01:04:09');
  assert.equal(formatClock(pm.getTime()), '2026-01-02 13:04:09');
});

test('formatClock zero-pads every component', () => {
  const d = new Date(2026, 0, 2, 3, 4, 5);
  assert.equal(formatClock(d.getTime()), '2026-01-02 03:04:05');
});

// ---------------------------------------------- deploy skew: unsupported ops
test('an unknown-op rejection is recognised for the op we sent', () => {
  // The exact frame a gateway older than this bundle returns for `resync`.
  assert.equal(
    isUnsupportedOpError({ op: 'error', code: 'bad_op', message: 'unknown op resync' }, 'resync'),
    true,
  );
});

test('a bad_op for a DIFFERENT op is not mistaken for resync', () => {
  // Otherwise an ack bug would silently disable the auto-refresh.
  assert.equal(
    isUnsupportedOpError({ op: 'error', code: 'bad_op', message: 'unknown op ack' }, 'resync'),
    false,
  );
});

test('other error frames are never treated as an unsupported op', () => {
  assert.equal(isUnsupportedOpError({ op: 'error', code: 'rate_limited', message: 'too many frames' }, 'resync'), false);
  assert.equal(isUnsupportedOpError({ op: 'error', code: 'bad_op' }, 'resync'), false);
  assert.equal(isUnsupportedOpError({ op: 'alert', key: 'a:b' }, 'resync'), false);
  assert.equal(isUnsupportedOpError(null, 'resync'), false);
  assert.equal(isUnsupportedOpError(undefined, 'resync'), false);
});

test('a malformed bad_op message does not arm the disable', () => {
  assert.equal(isUnsupportedOpError({ op: 'error', code: 'bad_op', message: 'unknown operation' }, 'resync'), false);
});

// -------------------------------- the blank-page regression (content duplicates)
test('an eventless frame for an UNSEEN key creates no row', () => {
  // This is the exact frame the gateway fans out when the worker absorbs a
  // content duplicate: {kind:'occurrence'} has no event attached. Creating a row
  // from it produced one with `severity: undefined`, and rendering that threw
  // inside Badge, which unmounted the entire tree and left a blank page.
  const out = applyAlert(new Map(), { key: 'probe-device:static.probe', applied: 1 });
  assert.equal(out.size, 0);
});

test('an eventless frame still increments a row that already exists', () => {
  // The count is owned by the fold, so a repeat must move it even though the
  // client has no event to attach.
  const first = applyAlert(new Map(), {
    key: 'd:probe', applied: 1,
    event: { severity: 'WARNING', brokerTs: 1000 },
  });
  const out = applyAlert(first, { key: 'd:probe', applied: 1 });
  assert.equal(out.size, 1);
  assert.equal(out.get('d:probe').count, 2);
  assert.equal(out.get('d:probe').severity, 'WARNING'); // never downgraded
  assert.ok(out.get('d:probe').lastSeen > 0);
});

test('a row is never left without a severity', () => {
  // Whatever sequence of frames arrives, every row must be renderable.
  let map = new Map();
  const frames = [
    { key: 'a:b', applied: 1 },                                  // unseen, no event
    { key: 'a:b', applied: 1, event: { severity: 'FATAL', brokerTs: 1 } },
    { key: 'a:b', applied: 1 },                                  // repeat, no event
    { key: 'a:b', applied: 2 },                                  // coalesced alias
  ];
  for (const f of frames) map = applyAlert(map, f);
  for (const row of map.values()) {
    assert.equal(typeof row.severity, 'string', `row ${row.key} has no severity`);
    assert.ok(row.severity.length > 0);
  }
});

// ------------------- a repeat after a CLEAR must appear without a page refresh
test('an occurrence frame carrying a server row CREATES the missing row', () => {
  // The reported bug: probe -> CLEAR retires the alert -> probe again. The
  // repeat is absorbed as a content duplicate, so the frame has no event. Before
  // the row was attached, a client that had dropped the alert on the CLEAR had
  // nothing to rebuild from and the row only appeared on the next snapshot,
  // i.e. a browser refresh.
  const out = applyAlert(new Map(), {
    key: 'probe-device:static.probe',
    applied: 1,
    row: {
      key: 'probe-device:static.probe',
      severity: 'WARNING',
      firstSeen: 1000,
      lastSeen: 2000,
      count: 4,
      event: { id: 'static-probe-0001', severity: 'WARNING', brokerTs: 2000 },
    },
  });
  assert.equal(out.size, 1);
  const row = out.get('probe-device:static.probe');
  assert.equal(row.severity, 'WARNING');
  assert.equal(row.firstSeen, 1000);
  assert.equal(row.lastSeen, 2000);
  assert.ok(row.count >= 4);              // server's count, plus this occurrence
  assert.ok(row.event);                   // so the Summary column is filled
});

test('a server row never blanks a known severity', () => {
  const first = applyAlert(new Map(), {
    key: 'd:k', applied: 1, event: { severity: 'FATAL', brokerTs: 10 },
  });
  const out = applyAlert(first, { key: 'd:k', applied: 1, row: { count: 9 } });
  assert.equal(out.get('d:k').severity, 'FATAL');
  assert.equal(out.get('d:k').firstSeen, first.get('d:k').firstSeen);
});

test('row-supplied event fills the Summary when the frame has none', () => {
  const out = applyAlert(new Map(), {
    key: 'd:k', applied: 1,
    row: { severity: 'WARNING', count: 1, event: { id: 'e1', brokerTs: 5 } },
  });
  assert.equal(out.get('d:k').event.id, 'e1');
});

// ------------------------ the fold's count is authoritative, never added to
test('a re-fire after a CLEAR shows Count 1, not 2', () => {
  // Reported bug: probe -> CLEAR -> probe again showed Count 2. The fold resets
  // count to 1 at the start of a new episode (event-fold.lua), and the row the
  // gateway attaches already reflects that, so adding one on the client made it 2.
  const KEY = 'probe-device:static.probe';
  let map = new Map();

  // 1. opens
  map = applyAlert(map, {
    key: KEY, applied: 1,
    event: { severity: 'WARNING', brokerTs: 1000 },
  });
  assert.equal(map.get(KEY).count, 1);

  // 2. retired by a CLEAR
  map = applyAlert(map, { key: KEY, applied: 3 });
  assert.equal(map.has(KEY), false);

  // 3. re-fired: new episode, the row from the server has count 1
  map = applyAlert(map, {
    key: KEY, applied: 1,
    row: { severity: 'WARNING', count: 1, firstSeen: 2000, lastSeen: 2000 },
  });
  assert.equal(map.get(KEY).count, 1, 'a new episode starts at 1');
});

test('a repeat within the same episode follows the server count', () => {
  const KEY = 'd:k';
  let map = applyAlert(new Map(), {
    key: KEY, applied: 1, event: { severity: 'WARNING', brokerTs: 1 },
  });
  assert.equal(map.get(KEY).count, 1);
  // The fold's own count is 2 now, and the row carries it.
  map = applyAlert(map, { key: KEY, applied: 1, row: { count: 2 } });
  assert.equal(map.get(KEY).count, 2, 'not 3 — the row already counted this one');
});

test('without a row the client still increments a known row', () => {
  // A gateway that predates the row attachment sends bare frames; the count must
  // keep moving rather than freezing.
  const KEY = 'd:k';
  let map = applyAlert(new Map(), {
    key: KEY, applied: 1, event: { severity: 'WARNING', brokerTs: 1 },
  });
  map = applyAlert(map, { key: KEY, applied: 1 });
  assert.equal(map.get(KEY).count, 2);
});

// ---------------------- the live tail shows ARRIVALS, not unique records
test('an absorbed repeat with a new brokerTs is a distinct arrival', () => {
  // A repeat keeps the original's id (the copy was never stored), so deduping on
  // id alone hid every repeat after the first: two runs of the same probe showed
  // one row in the tail.
  let list = [];
  list = insertEvent(list, { id: 'p1', brokerTs: 1000 }, 500);
  list = insertEvent(list, { id: 'p1', brokerTs: 2000 }, 500);
  assert.equal(list.length, 2, 'both arrivals are shown');
  assert.deepEqual(list.map((e) => e.brokerTs), [1000, 2000]);
});

test('a redelivered frame (same id and brokerTs) is still dropped', () => {
  let list = [];
  list = insertEvent(list, { id: 'p1', brokerTs: 1000 }, 500);
  list = insertEvent(list, { id: 'p1', brokerTs: 1000 }, 500);
  assert.equal(list.length, 1);
});

test('the limit still bounds a stream of repeats', () => {
  let list = [];
  for (let i = 0; i < 10; i += 1) list = insertEvent(list, { id: 'p1', brokerTs: i + 1 }, 3);
  assert.equal(list.length, 3);
  assert.deepEqual(list.map((e) => e.brokerTs), [8, 9, 10]);
});

// ------------------------------- the badge shows what the PRODUCER reported
test('a CLEAR retired event is displayed as CLEAR, not the internal CLOSE', () => {
  // The ingress maps a producer's CLEAR onto the internal CLOSE. Showing the
  // mapped name presented a severity the producer never sends.
  const evt = {
    id: 'c1', source: 's', type: 't', severity: 'CLOSE',
    payload: { msg: 'cleared', EVT_Severity: 'CLEAR' },
  };
  const v = toViewEvent(evt);
  assert.equal(v.severity, 'CLOSE', 'internal severity is untouched, for styling');
  assert.equal(v.displaySeverity, 'CLEAR', 'the badge shows the producer value');
});

test('an untouched severity displays as itself', () => {
  const v = toViewEvent({
    id: 'w1', source: 's', type: 't', severity: 'CRITICAL',
    payload: { msg: 'x', EVT_Severity: 'MAJOR' },
  });
  assert.equal(v.displaySeverity, 'MAJOR');
});

test('a legacy event with no producer severity falls back to the internal one', () => {
  const v = toViewEvent({ id: 'l1', source: 's', type: 't', severity: 'WARNING', payload: {} });
  assert.equal(v.displaySeverity, 'WARNING');
});

test('retirement styling still keys off the internal severity', () => {
  const v = toViewEvent({
    id: 'c2', source: 's', type: 't', severity: 'CLOSE',
    payload: { msg: 'cleared', EVT_Severity: 'CLEAR' },
  });
  assert.equal(isRetirement(v.severity), true, 'row still dims as a retirement');
});

// ------------------------------------------- badge colour follows the badge text
test('colourSeverity gives a closed WARNING row an amber colour', () => {
  // THE REPORTED BUG. An operator close writes `severity: CLOSE` on the record but
  // leaves the payload alone, so the badge said WARNING — in GREEN, because the
  // colour was taken from the internal CLOSE. Colour is the primary signal here, so
  // it must agree with the word beside it.
  assert.equal(colourSeverity('CLOSE', 'WARNING'), 'WARNING');
  assert.equal(colourSeverity('CLOSE', 'MAJOR'), 'CRITICAL');
  assert.equal(colourSeverity('CLOSE', 'MINOR'), 'WARNING');
  assert.equal(colourSeverity('CLOSE', 'FATAL'), 'FATAL');
  assert.equal(colourSeverity('CLOSE', 'INDETERMINATE'), 'WARNING');
});

test('a genuine clear still renders green', () => {
  // The retirement colour is not lost by this change: CLEAR and HARMLESS both map
  // onto CLOSE, which is the documented retirement colour (docs/frontend.md §5.1).
  assert.equal(colourSeverity('CLOSE', 'CLEAR'), 'CLOSE');
  assert.equal(colourSeverity('CLOSE', 'HARMLESS'), 'CLOSE');
  assert.equal(colourSeverity('HARMLESS', 'INFORMATION'), 'HARMLESS');
  assert.equal(colourSeverity('CLOSE', 'CLOSE'), 'CLOSE');
});

test('colourSeverity falls back to the stored severity for an unknown label', () => {
  // A producer inventing its own value, a legacy record and an absent label must
  // all keep the internal colour rather than losing it.
  assert.equal(colourSeverity('CRITICAL', 'PANIC'), 'CRITICAL');
  assert.equal(colourSeverity('WARNING', ''), 'WARNING');
  assert.equal(colourSeverity('WARNING', undefined), 'WARNING');
  assert.equal(colourSeverity('WARNING'), 'WARNING');
});

test('colourSeverity is case- and whitespace-insensitive in the label', () => {
  assert.equal(colourSeverity('CLOSE', ' warning '), 'WARNING');
  assert.equal(colourSeverity('CLOSE', 'clear'), 'CLOSE');
});

// --------------------- the Information panel renders every time the same way
test('epoch ms, ISO and nested time fields all render as the local clock', () => {
  const entries = recordEntries({
    id: 'e1', brokerTs: 1794319171950, closedAt: 1794319171950,
    ts: '2026-11-10T10:00:00.000Z',
    payload: { FirstOccurrence: '2026-11-10T09:00:00Z' },
  });
  const by = Object.fromEntries(entries);
  // Each begins with the same YYYY-MM-DD HH:MM:SS shape...
  for (const k of ['brokerTs', 'closedAt', 'ts', 'payload.FirstOccurrence']) {
    assert.match(by[k], /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}\s+\(/, `${k} not formatted: ${by[k]}`);
  }
  // ...and keeps the raw value so nothing is lost.
  assert.match(by.brokerTs, /\(1794319171950\)$/);
  assert.match(by.ts, /\(2026-11-10T10:00:00\.000Z\)$/);
});

test('a NON-time field keeps its raw value even if it looks like an epoch', () => {
  // Guessing by value would rewrite a legitimate number. Matching is by name.
  const by = Object.fromEntries(recordEntries({ count: 1794319171950, size: '1794319171950' }));
  assert.equal(by.count, '1794319171950');
  assert.equal(by.size, '1794319171950');
});

test('separator and case variants of a time field are recognised', () => {
  for (const name of ['brokerTs', 'broker_ts', 'broker-ts', 'BROKERTS']) {
    assert.equal(isTimeField(name), true, `${name} should be a time field`);
  }
  for (const name of ['count', 'severity', 'msg', 'id']) {
    assert.equal(isTimeField(name), false, `${name} should not be a time field`);
  }
});

test('a time field holding something unparseable falls back to the raw string', () => {
  // Better a plain value than "Invalid Date".
  const by = Object.fromEntries(recordEntries({ brokerTs: 'not-a-date' }));
  assert.equal(by.brokerTs, 'not-a-date');
});

test('epoch SECONDS are read as seconds, not as 1970', () => {
  const by = Object.fromEntries(recordEntries({ brokerTs: 1794319171 }));
  assert.match(by.brokerTs, /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/);
  assert.ok(!by.brokerTs.startsWith('1970'), by.brokerTs);
});

test('formatTimes:false leaves the record completely raw', () => {
  const by = Object.fromEntries(recordEntries({ brokerTs: 1794319171950 }, { formatTimes: false }));
  assert.equal(by.brokerTs, '1794319171950');
});

// --------------------------------------------------- All Events free-text search
test('filterEvents matches across the visible fields', () => {
  const list = [
    { id: 'e1', source: 'core-sw-07', type: 'net.link.down', summary: 'uplink flapping', agent: 'Prometheus' },
    { id: 'e2', source: 'db-node-03', type: 'hw.psu.voltage', summary: 'PSU out of range', agent: 'Zabbix' },
  ];
  assert.equal(filterEvents(list, 'flapping').length, 1);
  assert.equal(filterEvents(list, 'zabbix').length, 1);
  assert.equal(filterEvents(list, 'core-sw').length, 1);
  assert.equal(filterEvents(list, 'nothing').length, 0);
});

test('filterEvents is case-insensitive and tolerates empty input', () => {
  const list = [{ id: 'e1', source: 'A', summary: 'X' }];
  assert.equal(filterEvents(list, '  a  ').length, 1);
  assert.equal(filterEvents(list, '').length, 1, 'an empty filter matches everything');
  assert.deepEqual(filterEvents(null, 'x'), []);
  assert.deepEqual(filterEvents([], 'x'), []);
});

test('eventSeverities offers what the badge SHOWS, from the data only', () => {
  // The badge renders displaySeverity, so offering internal names would give the
  // operator `CLOSE` as an option for a row labelled `CLEAR`.
  const list = [
    { id: 'a', severity: 'CLOSE', displaySeverity: 'CLEAR' },
    { id: 'b', severity: 'CRITICAL', displaySeverity: 'MAJOR' },
    { id: 'c', severity: 'CRITICAL', displaySeverity: 'MAJOR' },
    { id: 'd', severity: 'WARNING' },   // no producer value: falls back
  ];
  assert.deepEqual(eventSeverities(list), ['CLEAR', 'MAJOR', 'WARNING']);
  assert.deepEqual(eventSeverities([]), []);
  assert.deepEqual(eventSeverities(null), []);
});

test('filterEvents applies the severity cut and the text cut together', () => {
  const list = [
    { id: 'a', severity: 'CRITICAL', displaySeverity: 'MAJOR', summary: 'psu fault' },
    { id: 'b', severity: 'WARNING', displaySeverity: 'MINOR', summary: 'link flap' },
    { id: 'c', severity: 'CLOSE', displaySeverity: 'CLEAR', summary: 'link restored' },
  ];
  assert.equal(filterEvents(list, '', '').length, 3, 'no cut at all');
  assert.deepEqual(filterEvents(list, '', 'MAJOR').map((e) => e.id), ['a']);
  // Selecting a DISPLAYED label matches only rows showing it. `MAJOR` maps down to
  // internal CRITICAL, so matching the internal field too would have pulled in `a`
  // when the operator asked for CRITICAL — a filter that returns rows labelled
  // something else.
  assert.deepEqual(filterEvents(list, '', 'CRITICAL'), []);
  assert.deepEqual(filterEvents(list, '', 'CLEAR').map((e) => e.id), ['c']);
  // The internal name is not an offered option and does not match either.
  assert.deepEqual(filterEvents(list, '', 'CLOSE'), []);
  // A row with no producer value falls back to the internal name, which is what its
  // badge renders, so that label is selectable.
  assert.deepEqual(filterEvents([{ id: 'x', severity: 'WARNING' }], '', 'WARNING').map((e) => e.id), ['x']);
  assert.deepEqual(filterEvents(list, 'link', 'MINOR').map((e) => e.id), ['b']);
  assert.deepEqual(filterEvents(list, 'psu', 'MINOR'), []);
});

// ------------------------------------------- tab badges are per-tab, never shared
test('each tab reports its OWN count', () => {
  const counts = { alerts: 1, events: 2, allEvents: 3, storm: 4 };
  assert.equal(tabBadgeCount('alerts', counts), 1);
  assert.equal(tabBadgeCount('events', counts), 2);
  assert.equal(tabBadgeCount('all', counts), 3);
  assert.equal(tabBadgeCount('storm', counts), 4);
});

test('History has no badge, and asking for one throws', () => {
  // Its count would be the operator's own page size (50/100/200), not a fact about
  // the system. A number reporting the limit you just set is noise, so the branch
  // was removed AND the tab opts out. If someone re-adds a `history` branch without
  // re-adding the badge, this test is the tripwire.
  assert.throws(() => tabBadgeCount('history', { alerts: 1, events: 2, allEvents: 3 }),
    /unknown tab/, 'history must not have a badge count');
});

test('an unknown tab throws instead of borrowing another tab count', () => {
  // Regression: the badge was a ternary chain ending in `: closed.count`, so the
  // All events tab silently showed the CLOSED count — a number beside an empty
  // table, which reads as a broken query rather than a wrong badge.
  assert.throws(() => tabBadgeCount('nope', { alerts: 1, events: 2, allEvents: 3 }),
    /unknown tab/);
});

test('the All events badge is 0 when its own list is empty, whatever the others hold', () => {
  // The exact reported symptom: All events showed another tab's number beside an
  // empty table.
  const counts = { alerts: 5, events: 77, allEvents: 0 };
  assert.equal(tabBadgeCount('all', counts), 0);
  assert.equal(tabBadgeCount('events', counts), 77);
});

// ---------------------------------------------- the chip link reflects BOTH chips
test('the link is ok only when the socket AND the database are healthy', () => {
  // The whole point of the pair: a connected socket with failing reads is a stale
  // board behind a green chip.
  assert.equal(linkState('connected', true), 'ok');
  assert.equal(linkState('connected', false), 'bad', 'socket fine, database down');
  assert.equal(linkState('reconnecting', true), 'bad', 'database fine, socket down');
  assert.equal(linkState('reconnecting', false), 'bad');
});

test('an unreported database state is unknown, not ok and not bad', () => {
  // Rendering unknown as red would cry wolf on every page load; rendering it green
  // would be a lie.
  assert.equal(linkState('connected', null), 'unknown');
  assert.equal(linkState('connected', undefined), 'unknown');
  assert.equal(linkState('idle', null), 'unknown');
});

// --------------------------------------------------- row shape and count authority
test('applyAlert takes timestamps from a gateway row (firstOccurrence/lastOccurrence)', () => {
  // The gateway's row is the record itself, and its timestamp fields are
  // `firstOccurrence` / `lastOccurrence`. Reading only `firstSeen` ignored them and
  // fell through to `Date.now()`, so "First occurrence" was the moment the browser
  // got the frame — different on every reload.
  const map = applyAlert(new Map(), {
    key: 'k', applied: 1,
    row: { severity: 'WARNING', firstOccurrence: 1000, lastOccurrence: 5000, count: 4 },
  });
  const row = map.get('k');
  assert.equal(row.firstSeen, 1000);
  assert.equal(row.lastSeen, 5000);
  assert.equal(row.count, 4);
});

test('the server count wins over a local increment', () => {
  // Count 6 for three arrivals was the reported bug. Preferring the fold's own
  // number removes the whole class: two increments can disagree, one number cannot.
  let map = new Map();
  map = applyAlert(map, { key: 'k', applied: 1, row: { count: 1, lastSeen: 100 } });
  // A LOCAL fold (no row) must still advance, for a frame that carries nothing.
  map = applyAlert(map, { key: 'k', applied: 1, event: { brokerTs: 200 } });
  assert.equal(map.get('k').count, 2);
  // But when the server states the number, it is used verbatim — not 3.
  map = applyAlert(map, { key: 'k', applied: 1, row: { count: 3, lastSeen: 300 } });
  assert.equal(map.get('k').count, 3);
});

test('a row with no firstOccurrence falls back to the event broker timestamp', () => {
  // Falling back to Date.now() is only acceptable when there is NO server value and
  // NO event timestamp — otherwise the column drifts on every reload.
  const map = applyAlert(new Map(), { key: 'k', applied: 1, event: { brokerTs: 777 } });
  assert.equal(map.get('k').firstSeen, 777);
});

// ---------------------------------- an OPERATOR close carries the label CLOSED
test('an operator close is displayed as CLOSED, not as a source CLEAR', () => {
  // The gateway injects a real event with the internal severity CLOSE and the
  // display label CLOSED, so an operator can tell a human-ended incident from one
  // the monitoring resolved.
  const v = toViewEvent({
    id: 'operator-close-1', source: 'shop', type: 'check-001', severity: 'CLOSE',
    payload: { msg: 'disk almost full', EVT_Severity: 'CLOSED' },
  });
  assert.equal(v.severity, 'CLOSE', 'the stored severity stays internal');
  assert.equal(v.displaySeverity, 'CLOSED', 'the badge says a human closed it');
});

test('CLOSED and CLEAR both read as a retirement', () => {
  // `isRetirement` drives the dimming, so it must accept the display spelling as
  // well as the internal one — callers hold one or the other depending on the path.
  assert.equal(isRetirement('CLOSED'), true);
  assert.equal(isRetirement('CLOSE'), true);
  assert.equal(isRetirement('CLEAR'), false, 'CLEAR is a display label, not internal');
});

test('CLOSED takes the retirement colour, not the unknown colour', () => {
  assert.equal(colourSeverity('CLOSE', 'CLOSED'), 'CLOSE');
});

// ---------------------------------- an operator DELETE is recorded in History
test('a DELETED row is displayed and coloured as itself, not as a retirement', () => {
  // Erasing a record is an ACTION, not a resolution. Mapping it onto the green
  // retirement colour would claim the incident ended properly, when it was erased.
  const v = toViewEvent({
    id: 'delete-1', source: 'shop', type: 'check-001', severity: 'DELETED',
    payload: { msg: 'disk almost full', EVT_Severity: 'DELETED' },
  });
  assert.equal(v.severity, 'DELETED');
  assert.equal(v.displaySeverity, 'DELETED');
  assert.equal(colourSeverity('DELETED', 'DELETED'), 'DELETED');
  assert.equal(isRetirement('DELETED'), false, 'a delete is not a retirement');
});

test('DELETED ranks below every real severity', () => {
  // It is a trail entry, never something to triage.
  assert.ok(SEVERITY_RANK.DELETED > SEVERITY_RANK.CLOSE);
  assert.ok(SEVERITY_RANK.DELETED > SEVERITY_RANK.FATAL);
});

test('a DELETED row keeps the severity it HAD, in the payload', () => {
  // Otherwise deleting a CRITICAL and deleting a WARNING leave identical rows and
  // the trail stops answering "what did we lose".
  const v = toViewEvent({
    id: 'delete-2', source: 'shop', type: 'check-001', severity: 'DELETED',
    payload: {
      msg: 'disk almost full', EVT_Severity: 'DELETED', EVT_WasSeverity: 'MAJOR',
    },
  });
  assert.equal(v.payload.EVT_WasSeverity, 'MAJOR');
});

// ------------------------------------------------ data-to-columns configuration
test('the column list matches the ingest schema exactly', () => {
  // The configuration must not offer a key the schema does not define, and must not
  // miss one it does — otherwise a key added to the contract would silently have no
  // rename and no visibility toggle.
  const schema = JSON.parse(
    readFileSync(new URL('../../../schemas/event-ingest.schema.json', import.meta.url), 'utf8'),
  );
  const schemaKeys = Object.keys(schema.properties).filter((k) => k.startsWith('EVT_')).sort();
  assert.deepEqual([...COLUMN_KEYS].sort(), schemaKeys);
});

test('mergeColumns fills in the defaults for anything not stored', () => {
  // An empty store is "all defaults", not "no columns" — that is what makes this
  // safe to deploy onto a running system.
  const merged = mergeColumns({});
  assert.equal(merged.EVT_Agent.label, 'Agent');
  assert.equal(merged.EVT_Identifier.locked, false);
  // The DEFAULT VISIBLE set: Severity, Summary and the Event Key. Stated as the
  // default HIDDEN set applied, because visibility is explicit — an empty hidden list
  // means "hide nothing", which is what a browser with no stored preference gets only
  // after `defaultHidden()` is written on first run.
  const visible = visibleColumns({}, defaultHidden()).map((c) => c.key);
  assert.deepEqual(visible, ['EVT_Severity', 'EVT_Summary', 'EVT_EventKey']);
});

test('mergeColumns applies a stored RENAME but not a stored visibility', () => {
  // Labels are a team convention; visibility is per-operator and lives in
  // localStorage. A stored `asColumn` is ignored — honouring it would let one
  // operator's rename change what everyone else sees.
  const merged = mergeColumns({
    EVT_Agent: { label: 'Tool', asColumn: false },
    EVT_URL: { label: 'Link', asColumn: true },
  });
  assert.equal(merged.EVT_Agent.label, 'Tool');
  assert.equal(merged.EVT_URL.label, 'Link');
  // The field still exists (it is the DEFAULT visibility), but the stored value did
  // not move it: Agent stays off by default and URL stays off regardless of the
  // `asColumn: true` the store claims.
  assert.equal(merged.EVT_Agent.asColumn, false, 'stored visibility is not applied');
  assert.equal(merged.EVT_URL.asColumn, false, 'and not for a stored true either');
  // Untouched keys keep their defaults.
  assert.equal(merged.EVT_Device.label, 'Device');
});

test('mergeColumns cannot UNLOCK a core column', () => {
  // `locked` describes what the table can render, not a preference, so a stored
  // value must not be able to hide the severity badge or the summary cell.
  const merged = mergeColumns({
    EVT_Severity: { label: 'Sev', asColumn: false, locked: false },
  });
  assert.equal(merged.EVT_Severity.locked, true, 'stored locked must be ignored');
});

test('mergeColumns ignores keys that are not in the schema', () => {
  const merged = mergeColumns({ EVT_Nonsense: { label: 'x', asColumn: true } });
  assert.equal(merged.EVT_Nonsense, undefined);
});

test('mergeColumns tolerates junk without throwing', () => {
  assert.deepEqual(Object.keys(mergeColumns(null)), COLUMN_KEYS);
  assert.deepEqual(Object.keys(mergeColumns('nope')), COLUMN_KEYS);
  const weird = mergeColumns({ EVT_Agent: null, EVT_URL: 'x' });
  assert.equal(weird.EVT_Agent.label, 'Agent', 'a null entry falls back to default');
});

test('mergeColumns ignores a blank rename', () => {
  // An empty header is unusable, and applying it would look like the column vanished.
  const merged = mergeColumns({ EVT_Agent: { label: '   ', asColumn: true } });
  assert.equal(merged.EVT_Agent.label, 'Agent');
});

test('visibleColumns keeps locked ones and honours the LOCAL hidden list', () => {
  const cols = visibleColumns(
    { EVT_Agent: { label: 'Tool' }, EVT_Identifier: { label: 'ID' } },
    ['EVT_EventKey', 'EVT_Identifier', 'EVT_Severity'],   // the last is locked
  );
  const keys = cols.map((c) => c.key);
  assert.ok(keys.includes('EVT_Severity'), 'locked columns are always rendered');
  assert.ok(keys.includes('EVT_Summary'), 'including the summary cell');
  assert.ok(!keys.includes('EVT_EventKey'), 'a hidden column is dropped');
  // A hidden unlocked key is gone; an UNhidden one is present with its rename.
  assert.ok(!keys.includes('EVT_Identifier'), 'a hidden enriched key is dropped');
  assert.equal(cols.find((c) => c.key === 'EVT_Agent').label, 'Tool');
});

test('an unlocked key is visible unless it is explicitly hidden', () => {
  // "hidden" is the smaller set and the one worth storing: a key ADDED to the
  // schema then arrives visible instead of needing an entry to appear.
  const visibleWithNothingStored = visibleColumns({}, []).map((c) => c.key);
  assert.ok(visibleWithNothingStored.includes('EVT_Device'));
  assert.deepEqual(normaliseHidden(['EVT_Severity', 'EVT_Severity', 'nope', 42]),
    ['nope'], 'locked and non-string entries are dropped, duplicates collapsed');
});

test('visibleColumns preserves schema order, not storage order', () => {
  // Stored hashes come back in arbitrary order; a table whose columns reshuffle
  // between reloads would be maddening.
  const cols = visibleColumns({}, []);
  assert.deepEqual(cols.map((c) => c.key), [...COLUMN_KEYS]);
});

test('the default hidden set is everything unlocked that is not defaultOn', () => {
  const hidden = defaultHidden();
  assert.ok(!hidden.includes('EVT_Severity'), 'locked keys are never hidden');
  assert.ok(!hidden.includes('EVT_Summary'));
  assert.ok(!hidden.includes('EVT_EventKey'), 'the event key is on by default');
  assert.ok(hidden.includes('EVT_Device'));
  assert.ok(hidden.includes('EVT_URL'));
  // And the two views agree: default hidden + visibleColumns == the defaultOn set.
  assert.deepEqual(visibleColumns({}, hidden).map((c) => c.key),
    ['EVT_Severity', 'EVT_Summary', 'EVT_EventKey']);
});

// ------------------------------------------------------------ ingest schema page
// The client carries a LITERAL copy of the default contract because the browser
// cannot read `schemas/`, and the form must render before the first reply. These
// tests are what keep that copy honest.
const fileSchema = JSON.parse(
  readFileSync(new URL('../../../schemas/event-ingest.schema.json', import.meta.url), 'utf8'),
);

test('the client default schema has the same keys as the schema file', () => {
  const built = defaultIngestSchema();
  assert.deepEqual(
    Object.keys(built.properties).sort(),
    Object.keys(fileSchema.properties).sort(),
    'add the key to INGEST_DEFAULT_KEYS as well as schemas/event-ingest.schema.json',
  );
});

test('the client default schema has the same required list as the file', () => {
  assert.deepEqual([...defaultIngestSchema().required].sort(), [...fileSchema.required].sort());
});

test('the client default schema has the same severities as the file', () => {
  const built = defaultIngestSchema();
  assert.deepEqual(built.properties.EVT_Severity.enum, fileSchema.properties.EVT_Severity.enum);
});

test('every client default key is a valid key', () => {
  // The picker offers these to the operator and the gateway validates them, so an
  // invalid one here would be a row that cannot be saved.
  for (const key of INGEST_DEFAULT_KEYS) assert.equal(isValidIngestKey(key), true, key);
  assert.equal(isValidIngestKey('NotPrefixed'), false);
  assert.equal(isValidIngestKey('EVT_With-Dash'), false);
  assert.equal(isValidIngestKey('EVT_' + 'X'.repeat(MAX_KEY_LEN)), false, 'too long');
});

test('the core keys the form pins are the ones the file requires', () => {
  // The form disables "Remove" for these, so they have to be exactly the required
  // set — a mismatch either blocks a removable key or lets a load-bearing one go.
  assert.deepEqual([...INGEST_CORE_KEYS].sort(), [...fileSchema.required].sort());
});

test('a stored document replaces the default rather than merging with it', () => {
  // Merging would resurrect a key the operator removed, and the ingress would still
  // not accept it — the form would show a key that 400s.
  const stored = {
    type: 'object',
    properties: { EVT_Device: { type: 'string' } },
    required: ['EVT_Device'],
  };
  assert.deepEqual(ingestSchemaKeys(resolveIngestSchema(stored, 'postgres')), ['EVT_Device']);
  assert.deepEqual(ingestSchemaKeys(resolveIngestSchema(stored, 'valkey')), ['EVT_Device']);
  assert.equal(resolveIngestSchema(null, 'file').properties.EVT_Agent.type, 'string');
});

test('an absent store renders the built-in default, not an empty form', () => {
  const schema = resolveIngestSchema(null, 'file');
  assert.deepEqual(ingestSchemaKeys(schema), INGEST_DEFAULT_KEYS);
});

test('a key with no title is labelled by its own name', () => {
  // An operator-added key starts with its name as the title. Falling back to '' would
  // render an invisible description cell.
  const schema = { properties: { EVT_NewKey: { type: 'string' } } };
  assert.equal(ingestKeyLabel(schema, 'EVT_NewKey'), 'EVT_NewKey');
  assert.equal(ingestKeyLabel(schema, 'EVT_Missing'), 'EVT_Missing');
});

test('the identifier policy text names the legacy behaviour when nothing is picked', () => {
  assert.match(identifierPolicyText([]), /device \+ summary/);
  assert.match(identifierPolicyText(null), /device \+ summary/);
  assert.match(identifierPolicyText(['EVT_Device', 'EVT_EventKey']), /EVT_Device \+ EVT_EventKey/);
});

// ------------------------------------------------- query-backed tab refresh
// `app.jsx` is JSX and has no unit-test harness, so these pin the behaviour
// statically. They exist because the failure mode is invisible: the pane looks
// freshly opened while showing rows from minutes ago.
const appSrc = readFileSync(new URL('./app.jsx', import.meta.url), 'utf8');

test('a click on the already-selected tab refreshes it', () => {
  // MUI will not report this through onChange: `Tab.handleClick` only calls it when
  // `!selected`. Measured in the browser: one `allEvents` frame for the first click,
  // none for the second. `onClick` is always called, so the tab must use it.
  //
  // Matched as `<Tab\n` (the element open tag inside the Tabs map) because a plain
  // `<Tab` search hits `<Tabs` first and would assert against the wrong tag.
  const openTag = appSrc.indexOf('<Tab\n');
  assert.ok(openTag > 0, 'the per-tab <Tab> element should still exist');
  assert.match(appSrc.slice(openTag, openTag + 1500), /onClick=\{\(\) => onTabClick\(t\.id\)\}/,
    'the Tab element must report re-clicks through onClick');
  assert.match(appSrc, /if \(id === 'all' \|\| id === 'history' \|\| id === 'storm'\) setTabNonce/,
    'only the query-backed tabs need the nonce');
});

test('the query-backed tab effects key on the nonce', () => {
  // Keyed on `tab` alone, a re-click changes nothing and the effect never runs —
  // which is exactly how the pane kept stale rows.
  assert.match(appSrc, /const sig = `\$\{status\}\|\$\{allEvents\.range\}\|\$\{tabNonce\}`/,
    'the All events signature must include tabNonce');
  assert.match(appSrc, /const sig = `\$\{status\}\|\$\{history\.customRange \? `\$\{history\.sinceMs\}\|\$\{history\.untilMs\}` : history\.range\}\|\$\{history\.limit\}\|\$\{historySeverity\}\|\$\{tabNonce\}`/,
    'the History signature must include tabNonce, severity and the custom range');
  assert.match(appSrc, /\}, \[tab, tabNonce, status, allEvents\.range, loadAllEvents\]\);/);
  assert.match(appSrc, /\}, \[tab, tabNonce, status, history\.range, history\.customRange, history\.sinceMs, history\.untilMs, history\.limit, historySeverity, loadHistory\]\);/);
});

test('changing the window does not fetch on its own', () => {
  // One interaction must not produce two identical queries. The picker used to call
  // `loadAllEvents` while the effect also fired on `allEvents.range` — measured as
  // two frames per range change, on the pre-fix build too.
  assert.match(appSrc, /onChange=\{\(e\) => setAllEventsRange\(e\.target\.value\)\}/,
    'the Window picker must only set state');
  assert.doesNotMatch(appSrc, /onChange=\{\(e\) => loadAllEvents\(e\.target\.value\)\}/,
    'the Window picker must not fetch directly');
  // History also records the range in state; the custom menu item opens the
  // date picker instead of issuing a query immediately.
  assert.match(appSrc, /if \(value === 'custom'\) \{\n\s+setHistoryCustomOpen\(true\);/);
  assert.match(appSrc, /setHistoryQuery\(\{ range: value, customRange: false, sinceMs: null, untilMs: null \}\)/);
});

// ---------------------------------------------- All events counts CONDITIONS
// `op: allEvents` reads `idx:event:all`, whose members are record keys: the worker
// ZADDs the same condition again instead of adding a second member. So a repeat does
// NOT move the badge, and the live tail (per-arrival) legitimately runs ahead of it.
// Verified on the cluster: 3 repeats of one condition + 1 new one -> total 2,
// idx:history +4.
test('insertAllEvent folds a repeat instead of appending it', () => {
  // The badge is derived from what the list actually gained, so this is the rule the
  // frozen badge follows.
  let list = [];
  list = insertAllEvent(list, { key: 'a', brokerTs: 10 }, 100);
  list = insertAllEvent(list, { key: 'a', brokerTs: 20 }, 100);
  assert.equal(list.length, 1, 'a repeat of one condition is one row');

  list = insertAllEvent(list, { key: 'b', brokerTs: 30 }, 100);
  assert.equal(list.length, 2, 'a new condition adds a row');
});

test('the dev harness answers allEvents per CONDITION, like the gateway', () => {
  // The harness answering per ARRIVAL was the reason a frozen All events badge could
  // not be reproduced locally. If it ever regresses, local testing starts lying about
  // the one behaviour this tab is subtle about.
  const src = readFileSync(new URL('../devserver.js', import.meta.url), 'utf8');
  assert.match(src, /const byCondition = new Map\(\);/, 'the harness must fold by record key');
  assert.match(src, /One MEMBER PER CONDITION|ONE MEMBER PER CONDITION/i);
});

test('the dev harness live generator emits a new condition per tick', () => {
  // It rotated 4 sources x 6 summaries on the same period, so it could only ever
  // produce 12 distinct record keys and All events looked stuck for a different
  // reason than production's.
  const src = readFileSync(new URL('../devserver.js', import.meta.url), 'utf8');
  assert.match(src, /payload: \{ msg: `live condition #\$\{n\}` \}/,
    'each tick needs its own summary so it is its own condition');
});

test('a closed row still shows its Event key, from the record field', () => {
  // An operator close builds its own envelope, and until it copied `type` into
  // `payload.EVT_EventKey` a closed row rendered a blank Event key while the
  // record's `type` held exactly that value. This is the display half of the fix, and
  // it also repairs rows closed BEFORE the fix without rewriting history.
  const closedOld = {
    key: 'a'.repeat(32),
    type: 'unique.test',
    source: 'uniq-03',
    severity: 'CLOSE',
    payload: {
      msg: 'unique condition 3',
      EVT_Severity: 'CLOSED',
      EVT_Device: 'uniq-03',
      EVT_Summary: 'unique condition 3',
      EVT_Agent: 'anonymous',
      EVT_ClosedBy: 'anonymous',
    },
  };
  const v = toViewEvent(closedOld);
  assert.equal(v.eventKey, 'unique.test', 'falls back to the record field');
  assert.equal(v.device, 'uniq-03', 'the other enriched fields are unaffected');
});

test('the payload copy wins over the record field when both exist', () => {
  // The payload is what the producer sent; `type` is the record's derived column. They
  // agree in practice, but the payload must not be overridden by a derived value.
  const v = toViewEvent({
    type: 'from-record', payload: { EVT_EventKey: 'from-payload', msg: 'm' },
  });
  assert.equal(v.eventKey, 'from-payload');
});

test('Open alerts has no Key column, and every table stays column/cell aligned', () => {
  // The Key column was removed from Open alerts: it is an opaque 32-hex hash of the
  // condition, not a value an operator scans down a column, and it was the widest cell
  // in the pane. Everything that needs it (close, ack, journal, the inspector) already
  // holds it on the row.
  //
  // The real risk in a change like this is a half-edit: dropping the header label but
  // leaving the <td>, which shifts every cell one column left under the wrong heading.
  // So this pins BOTH lists against the cells their row component renders.
  const colList = (name) => {
    const m = appSrc.match(new RegExp(`const ${name} = \\[([^\\]]+)\\]`));
    assert.ok(m, `${name} should still be defined`);
    return m[1].split(',').map((s) => s.trim().replace(/^'|'$/g, '')).filter(Boolean);
  };

  const alertCols = colList('ALERT_COLS');
  assert.ok(!alertCols.includes('Key'), 'Key must be gone from Open alerts');
  assert.deepEqual(alertCols, ['Severity', 'First occurrence', 'Last occurrence', 'Count', 'Summary', 'Ack']);

  const alertRow = appSrc.slice(appSrc.indexOf('function AlertRow'), appSrc.indexOf('function EventRow'));
  // The mapped cells are counted as one logical cell, not by counting `<td`. A cell
  // whose column is clamped (Details, URL) is written as a ternary with a `<td>` in
  // each branch, so a raw `<td` count reports two cells for one column. Strip the
  // map block, count the fixed cells, then assert the map itself renders one cell.
  const mapStart = alertRow.indexOf('{cols.map(');
  assert.ok(mapStart > -1, 'the alert row renders the configured columns');
  const mapEnd = alertRow.indexOf('))}', mapStart);
  assert.ok(mapEnd > mapStart, 'the cols.map block is closed');
  const mappedBlock = alertRow.slice(mapStart, mapEnd);
  const fixedCellCount = (alertRow.slice(0, mapStart) + alertRow.slice(mapEnd))
    .match(/<td[\s>]/g)?.length ?? 0;
  assert.equal(fixedCellCount, alertCols.length + 1,
    'one <td> per fixed header label, plus the trailing spacer');
  // Regardless of clamping branches, every iteration emits exactly one cell.
  const branches = (mappedBlock.match(/<td[\s>]/g) ?? []).length;
  assert.ok(branches === 1 || branches === 2,
    `the mapped cell must render one <td> per row, found ${branches} in source`);
  if (branches === 2) {
    assert.match(mappedBlock, /\?\s*<td[\s\S]*?:\s*<td/,
      'a two-branch cell must be a ternary, so only one branch renders');
  }
  assert.ok(!/alert\.key/.test(alertRow), 'the alert row must not render alert.key any more');

  // The other two tables keep their Key-free lists and their own widths.
  assert.deepEqual(colList('EVENT_COLS'), ['Severity', 'State', 'First occurrence', 'Last occurrence', 'Summary']);
  assert.deepEqual(colList('ALL_EVENT_COLS'), ['Severity', 'State', 'First occurrence', 'Last occurrence', 'Count', 'Summary']);
});

test('every column list has a width for each column', () => {
  // The widths are positional: a shorter list than the columns silently leaves the
  // trailing columns at the minimum, which is how a "removed" column leaves a gap.
  const widths = (name) => {
    const m = appSrc.match(new RegExp(`const ${name} = \\[([^\\]]+)\\]`));
    return m[1].split(',').map((s) => s.trim()).filter(Boolean);
  };
  const cols = (name) => {
    const m = appSrc.match(new RegExp(`const ${name} = \\[([^\\]]+)\\]`));
    return m[1].split(',').map((s) => s.trim()).filter(Boolean);
  };
  assert.equal(widths('ALERT_DEFAULT_W').length, cols('ALERT_COLS').length);
  assert.equal(widths('EVENT_DEFAULT_W').length, cols('EVENT_COLS').length);
  assert.equal(widths('ALL_EVENT_DEFAULT_W').length, cols('ALL_EVENT_COLS').length);
});

// ------------------------------------------------ inspector: id vs key
// The gateway sets `id` and `key` to the SAME bare record key (one record per
// condition has a single address), so showing both invites the reader to work out
// which is the identity — while the field they probably want, `lastId` (the stream
// entry id) or `eventId` (the producer id), is further down and genuinely different.
test('the inspector drops id when it duplicates key', () => {
  const entries = recordEntries({
    id: 'a'.repeat(32), key: 'a'.repeat(32),
    source: 'core-sw-07', lastId: '1795722434893-0', eventId: 'evt-1',
  });
  const names = entries.map(([k]) => k);
  assert.ok(!names.includes('id'), 'the duplicate id is not rendered');
  assert.ok(names.includes('key'), 'key is still the identity shown');
  // The genuinely distinct ids survive.
  assert.equal(entries.find(([k]) => k === 'lastId')[1], '1795722434893-0');
  assert.equal(entries.find(([k]) => k === 'eventId')[1], 'evt-1');
});

test('the inspector keeps id when it is not a duplicate of key', () => {
  // A record without a `key` still has to show its id, or it loses its only
  // identifier. This is also what keeps the drop rule from being a blanket removal.
  const entries = recordEntries({ id: 'some-id', source: 'x' });
  assert.equal(entries.find(([k]) => k === 'id')?.[1], 'some-id');

  // Different values: both are shown, because then they really are two facts.
  const both = recordEntries({ id: 'one', key: 'two' });
  assert.deepEqual(both.map(([k]) => k), ['id', 'key']);
});

test('dropping id leaves the rest of the inspector untouched', () => {
  const record = {
    id: 'k'.repeat(32), key: 'k'.repeat(32), source: 'dev',
    payload: { msg: 'hello', EVT_Agent: 'curl' },
    count: 3, alertState: 'open',
  };
  const before = recordEntries({ ...record, id: 'different' });
  const after = recordEntries(record);
  assert.equal(after.length, before.length - 1, 'exactly one row fewer');
  // Every other row is byte-identical, in the same order.
  assert.deepEqual(after, before.filter(([k]) => k !== 'id'));
});

// ------------------------------------------------- inspector: time formatting
test('alertClosedAt is formatted like ackedAt, not as a raw epoch', () => {
  // A row carries record fields under two vocabularies: the raw hash names (`closedAt`,
  // `ackedAt`) and the view names the gateway derives from them (`alertClosedAt`,
  // `alertAckedAt`, via `_row()` in services/ws-gateway/src/valkey.js). Only the view
  // names reach the inspector, and `isTimeField` knew the raw ones.
  //
  // The visible result was two timestamps on one screen in two formats:
  //   ackedAt        2026-11-26 20:47:14  (1795722434752)
  //   alertClosedAt  1795722434752
  const at = 1795722434752;
  const entries = recordEntries({ key: 'k', ackedAt: at, alertClosedAt: at }, { formatTimes: true });
  const value = (n) => entries.find(([k]) => k === n)?.[1];
  const human = formatClock(at);

  assert.equal(value('alertClosedAt'), `${human}  (${at})`, 'clock plus the raw value');
  assert.equal(value('ackedAt'), `${human}  (${at})`, 'the two must agree');
  assert.match(value('alertClosedAt'), /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}  \(\d+\)$/);
});

test('only the alert-prefixed TIME fields are reformatted', () => {
  // The prefix must not turn every `alert*` field into a timestamp: `alertState` and
  // `alertClosedBy` carry a state string and a stream entry id, and reformatting either
  // would corrupt it.
  assert.equal(isTimeField('alertClosedAt'), true);
  assert.equal(isTimeField('alertAckedAt'), true);
  assert.equal(isTimeField('alertState'), false);
  assert.equal(isTimeField('alertClosedBy'), false);
  // The unprefixed names and the separator variants keep working.
  assert.equal(isTimeField('closedAt'), true);
  assert.equal(isTimeField('acked_at'), true);
  assert.equal(isTimeField('brokerTs'), true);
  assert.equal(isTimeField('lastId'), false);
  assert.equal(isTimeField('key'), false);
});

test('a closed record renders its closedAt humanely while keeping the raw epoch', () => {
  // What the operator sees on a closed alert's Information panel.
  const at = 1795722434752;
  const entries = recordEntries({
    key: 'c'.repeat(32), source: 'uniq-03', type: 'unique.test', summary: 's',
    severity: 'CLOSE', displaySeverity: 'CLOSED',
    lastId: '1795722434893-0', count: 1,
    alertState: 'closed', alertClosedAt: at, alertClosedBy: '1795722434752-0',
  });
  const value = (n) => entries.find(([k]) => k === n)?.[1];
  assert.match(value('alertClosedAt'), /\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}  \(1795722434752\)/);
  assert.equal(value('alertClosedBy'), '1795722434752-0', 'an id is left raw');
  assert.equal(value('alertState'), 'closed', 'a state string is left raw');
});

test('selecting a tab returns to the board from a configuration page', () => {
  // The tab strip lives in the AppBar, so it is visible on the configuration pages too.
  // Clicking "All events" there selected the tab and left the configuration page on
  // screen — the strip and the content disagreed and the click looked broken.
  //
  // The fix is in `setTab`: it clears the area. Asserted on source because app.jsx has
  // no unit harness.
  const setTabBody = appSrc.slice(
    appSrc.indexOf('const setTab = useCallback((id) => {'),
    appSrc.indexOf('const onTabClick = useCallback'),
  );
  assert.match(setTabBody, /setTabState\(id\)/);
  assert.match(setTabBody, /setArea\('board'\)/, 'selecting a tab must show the board');
});

test('area is declared before the tab handlers that use it', () => {
  // A `const` referenced by a callback defined above it is a temporal-dead-zone error
  // at CALL time — the click throws rather than the definition failing, which is a
  // confusing way to find out.
  const areaAt = appSrc.indexOf('const [area, setArea] = useState');
  const setTabAt = appSrc.indexOf('const setTab = useCallback((id) => {');
  assert.ok(areaAt > 0 && setTabAt > 0);
  assert.ok(areaAt < setTabAt, 'area must be declared first');
  // And it is declared exactly once.
  assert.equal((appSrc.match(/const \[area, setArea\] = useState/g) ?? []).length, 1);
});

test('a click on the ALREADY-SELECTED tab also leaves the configuration page', () => {
  // MUI calls `onChange` only when `!selected`, so clearing the area in `setTab` alone
  // left one path broken: with All events already selected (the tab is persisted), a
  // click on it while a config page was open did nothing. Measured on the cluster —
  // heading stayed "Data to columns".
  //
  // `onTabClick` fires on EVERY click, so the area reset has to be there as well.
  const clickBody = appSrc.slice(
    appSrc.indexOf('const onTabClick = useCallback((id) => {'),
    appSrc.indexOf('const historyReqRef'),
  );
  assert.match(clickBody, /setArea\('board'\)/, 'a re-click must also show the board');
  assert.match(clickBody, /setTabNonce/, 'and still re-read the query-backed tab');
});

test('Open alerts renders the configured columns, not just the fixed ones', () => {
  // Ticking a key under Data to columns changed nothing on Open alerts: that table
  // rendered ALERT_COLS and nothing else, so `eventColumns` only reached the two event
  // tables. Reported as "EventKey is not shown as a column in Open Alerts even though
  // it is selected under Data to columns".
  const alertsTable = appSrc.slice(
    appSrc.indexOf("name=\"Open alerts\""),
    appSrc.indexOf("{tab === 'all' ?"),
  );
  assert.match(alertsTable, /eventColumns\.map\(\(f, i\) => \(/,
    'the alert header must render the configured columns');
  assert.match(alertsTable, /\{f\.label\}/, 'and label them');
  // The col must carry a WIDTH. A bare `<col>` gets none under
  // `table-layout: fixed`, so the column rendered 0px wide — the checkbox in
  // "Choose columns" did add a column, invisible, and the report was "I can not
  // see Identifier". Width and header are asserted together for that reason.
  assert.match(alertsTable, /<col key=\{f\.key\} style=\{\{ width: `\$\{alertEnrichedWidthOf\(i\)\}px` \}\} \/>/,
    'and a WIDTHED col for each, so the column is visible and aligned');
  assert.match(alertsTable, /cols=\{eventColumns\}/, 'the row must be told which columns to render');

  // The values come off `alert.event`, because the rollup only carries
  // severity/first/last/count. Falling back to the alert itself covers a row whose
  // event has not arrived yet.
  const alertRow = appSrc.slice(appSrc.indexOf('function AlertRow'), appSrc.indexOf('function EventRow'));
  assert.match(alertRow, /const source = alert\.event \?\? alert;/);
  assert.match(alertRow, /\{source\[f\.key\] \|\| '—'\}/);
});

// ------------------------------------------------- optional enriched columns
test('Identifier, Details and URL are real view fields, not phantom columns', () => {
  // The column picker offers all ten keys, but `configuredColumns` walks
  // ENRICHED_FIELDS — and these three had no entry. Ticking Identifier therefore
  // added a header and no cell, which is what "I can not see Identifier" was.
  const v = toViewEvent({
    key: 'k', source: 'uniq-03', type: 'unique.test', summary: 'cond 3',
    payload: {
      msg: 'cond 3',
      // The ingress maps EVT_Details -> payload.msgc, so this is the real shape.
      msgc: 'the long body',
      EVT_Device: 'uniq-03', EVT_Agent: 'seed', EVT_AgentOwner: 'lab',
      EVT_EventKey: 'unique.test', EVT_Environment: 'production',
      EVT_Identifier: 'uniq-id-3', EVT_URL: 'https://example.invalid/3',
    },
  });
  assert.equal(v.identifier, 'uniq-id-3');
  assert.equal(v.url, 'https://example.invalid/3');
  assert.equal(v.details, 'the long body', 'the decoded long body');
  assert.equal(v.details, v.msgCompleteString, 'one decode path, two names');
});

test('every offered column can actually render', () => {
  // The guard against this class of bug: the picker lists COLUMN_DEFAULTS and the
  // table renders configuredColumns. If a key is in the first and not the second, its
  // checkbox is a lie.
  const renderable = new Set(configuredColumns({}, []).map((c) => c.key));
  const wire = new Set(Object.values(ENRICHED_WIRE_KEY));
  for (const c of COLUMN_DEFAULTS) {
    if (c.locked) continue;                     // Severity/Summary are drawn by the table
    assert.ok(wire.has(c.key), `${c.key} is offered by the picker but has no view field`);
  }
  // And every renderable one is offered, so nothing can be rendered that cannot be hidden.
  for (const k of wire) {
    assert.ok(COLUMN_KEYS.includes(k), `${k} renders but is not offered`);
  }
  assert.equal(renderable.size, COLUMN_DEFAULTS.length - 2);
});

test('a compressed Details field renders as text, never [object Object]', () => {
  // EVT_Details arrives as `{__gz: base64}` when it is long. Reading payload.msgc a
  // second time here would defeat the guard that the summary path already applies.
  const v = toViewEvent({
    key: 'k',
    payload: { msg: 'x', msgc: { __gz: 'H4sIAAAAAAAAA' }, EVT_Details: 'ignored' },
  });
  assert.equal(v.details, '', 'an undecoded compressed field yields text, not an object');
  assert.doesNotMatch(v.details, /object/i);
});

test('EventRow renders exactly one cell per configured column, clamped or not', () => {
  // Same half-edit risk as the alert row, on the two event tables. They are not
  // pinned by ALERT_COLS, so the cell count is derived from the row source: the
  // fixed cells before the map must match EVENT_COLS, and the map must emit one
  // cell per iteration whichever branch a clamped column takes.
  const start = appSrc.indexOf('function EventRow');
  assert.ok(start > -1, 'EventRow still exists');
  const end = appSrc.indexOf('\nfunction ', start + 10);
  const row = appSrc.slice(start, end > -1 ? end : undefined);

  const mapStart = row.indexOf('{cols.map(');
  assert.ok(mapStart > -1, 'EventRow renders the configured columns');
  const mapped = row.slice(mapStart, row.indexOf('))}', mapStart));

  const fixed = (row.slice(0, mapStart).match(/<td[\s>]/g) ?? []).length;
  // Severity, First occurrence, Last occurrence, Summary, then either State+Count
  // (all events) or State (open) — resolved at runtime by `evt.state` presence, so
  // at most 6 fixed cells. Exactly one of the two lists must match.
  assert.ok(fixed === 5 || fixed === 6,
    `EventRow fixed cells should be 5 or 6, found ${fixed}`);

  const branches = (mapped.match(/<td[\s>]/g) ?? []).length;
  assert.ok(branches === 1 || branches === 2,
    `the mapped cell must render one <td> per row, found ${branches} in source`);
  if (branches === 2) {
    assert.match(mapped, /\?\s*<td[\s\S]*?:\s*<td/,
      'a two-branch cell must be a ternary, so only one branch renders');
    assert.match(mapped, /isClampedColumn\(/, 'the second branch is the clamp');
  }
  assert.equal((row.match(/<td \/>/g) ?? []).length, 1, 'exactly one spacer cell');
});

test('no rendered column is left without a width', () => {
  // The bug this pins: `eventColumns` emitted a bare `<col />`, which in a
  // `table-layout: fixed` table is allotted ZERO width once the fixed columns
  // already exceed the pane. The column existed, the checkbox worked, and nothing
  // was visible. Every <col> in the file must therefore carry a width, and the
  // spacer — which is *supposed* to be widthless, so it absorbs the leftover — is
  // the one exception.
  const bare = [...appSrc.matchAll(/<col\b[^>]*\/>/g)].map((m) => m[0]);
  assert.ok(bare.length >= 4, `expected several <col> elements, found ${bare.length}`);
  for (const col of bare) {
    const isSpacer = col === '<col />';
    const hasWidth = /style=\{\{\s*width:/.test(col);
    assert.ok(hasWidth || isSpacer,
      `this column would render 0px wide: ${col.trim()}`);
  }
});

test('the enriched width hooks are declared after the column list they read', () => {
  // Shipped broken once: the width hooks were placed above `eventColumns`, so the
  // first render died with "Cannot access 'Gt' before initialization" — a bundled
  // TDZ error, invisible to every test here because none of them evaluate the
  // component. Order is the invariant, so order is what gets asserted.
  const colListAt = appSrc.indexOf('const eventColumns = useMemo(');
  const namesAt = appSrc.indexOf('const enrichedColNames = useMemo(');
  assert.ok(colListAt > -1 && namesAt > -1, 'both declarations exist');
  assert.ok(namesAt > colListAt,
    'enrichedColNames must be declared after eventColumns');

  for (const table of ['alerts', 'events', 'all']) {
    const hookAt = appSrc.indexOf(`useColumnWidths('${table}-enriched'`);
    assert.ok(hookAt > namesAt,
      `the ${table} enriched width hook must come after enrichedColNames`);
  }
});


// ------------------------------------------------------- severity colours
test('severity colour defaults cover every internal severity', () => {
  const d = defaultSeverityColors();
  assert.deepEqual(SEVERITY_COLOR_KEYS, SEVERITY_COLOR_DEFAULTS.map((c) => c.key));
  for (const c of SEVERITY_COLOR_DEFAULTS) assert.match(d[c.key].color, /^#[0-9a-f]{6}$/);
});

test('cleanHexColor normalises and rejects invalid values', () => {
  assert.equal(cleanHexColor('#ABC'), '#aabbcc');
  assert.equal(cleanHexColor(' #DC2626 '), '#dc2626');
  assert.equal(cleanHexColor('not-a-colour'), '');
});

test('mergeSeverityColors overrides valid keys and ignores the rest', () => {
  const m = mergeSeverityColors({ CRITICAL: { color: '#00FF00' }, NOPE: { color: '#000' } });
  assert.equal(m.CRITICAL.color, '#00ff00');
  assert.equal(m.NOPE, undefined);
  assert.equal(m.WARNING.color, defaultSeverityColors().WARNING.color);
});

test('contrastText picks a readable foreground', () => {
  assert.equal(contrastText('#ffffff'), '#1a1a1a');
  assert.equal(contrastText('#000000'), '#ffffff');
  assert.equal(contrastText('#dc2626'), '#ffffff');
});

test('blendHex mixes toward the base', () => {
  assert.equal(blendHex('#ff0000', '#ffffff', 0), '#ffffff');
  assert.equal(blendHex('#ff0000', '#ffffff', 1), '#ff0000');
  assert.equal(blendHex('#000000', '#ffffff', 0.5), '#808080');
});

test('report helpers format durations and shares safely', () => {
  assert.equal(formatDuration(45 * 1000), '45s');
  assert.equal(formatDuration(90 * 1000), '1m');
  assert.equal(formatDuration(2 * 3600 * 1000), '2h 0m');
  assert.equal(formatDuration(2 * 24 * 3600 * 1000), '2d 0h');
  assert.equal(formatDuration(-1), '');
  assert.equal(sharePercent(1, 4), 25);
  assert.equal(sharePercent(2, 0), 0);
});

test('date-time pickers use MUI X instead of native datetime-local inputs', () => {
  assert.match(appSrc, /import \{ LocalizationProvider \} from '@mui\/x-date-pickers\/LocalizationProvider'/);
  assert.match(appSrc, /import \{ AdapterDayjs \} from '@mui\/x-date-pickers\/AdapterDayjs'/);
  assert.match(appSrc, /import \{ DateTimePicker \} from '@mui\/x-date-pickers\/DateTimePicker'/);
  assert.match(appSrc, /<LocalizationProvider dateAdapter=\{AdapterDayjs\}>/);
  assert.match(appSrc, /<DateTimePicker[\s\S]{0,300}label="From"/);
  assert.match(appSrc, /<DateTimePicker[\s\S]{0,300}label="To"/);
  assert.doesNotMatch(appSrc, /type="datetime-local"/);
});

test('Reporting renders the ingress volume chart from report volume buckets', () => {
  assert.match(appSrc, /function IngressVolumeChart/);
  assert.match(appSrc, /Ingress volume over time/);
  assert.match(appSrc, /<IngressVolumeChart volume=\{report\.volume\} bucketMs=\{report\.volumeBucketMs\} sinceMs=\{sinceMs\} untilMs=\{untilMs\} \/>/);
  assert.match(appSrc, /report\.volume/);
});

test('Reporting places the Window selector above the date-time pickers', () => {
  const panel = appSrc.slice(appSrc.indexOf('function ReportingPanel'), appSrc.indexOf('function pickColors'));
  const windowAt = panel.indexOf('report-range-label');
  const pickerAt = panel.indexOf('<DateTimePicker');
  assert.ok(windowAt > -1 && pickerAt > -1, 'both controls exist');
  assert.ok(windowAt < pickerAt, 'Window must appear above the custom date-time pickers');
  assert.match(panel, /slotProps=\{\{ textField: \{ size: 'small'/);
  assert.match(panel, /slotProps: \{ htmlInput: \{ 'aria-label': 'Report from date and time' \} \}/);
});
test('Reporting is a nav submenu with Report and Live events backed by the report op', () => {
  assert.match(appSrc, /\['reporting', 'Report', AssessmentIcon\]/);
  assert.match(appSrc, /\['reporting-live', 'Live events', DynamicFeedIcon\]/);
  assert.match(appSrc, /function ReportingPanel/);
  assert.match(appSrc, /ws\.send\(JSON\.stringify\(frame\)\);/, 'report query is sent on the frame');
  assert.match(appSrc, /op: 'report'/);
  assert.match(appSrc, /\{area === 'reporting' \?/);
  assert.match(appSrc, /\{area === 'reporting-live' \?/);
  assert.match(appSrc, /onQueryPatch=\{setReportQuery\}/);
});

test('Live events is a Reporting page, not a Console tab', () => {
  const tabs = appSrc.slice(appSrc.indexOf('const TABS = ['), appSrc.indexOf('];', appSrc.indexOf('const TABS = [')));
  assert.doesNotMatch(tabs, /Live events/);
  assert.match(tabs, /Open alerts/);
  assert.match(appSrc, /\{area === 'reporting-live' \?/);
  assert.match(appSrc, /id="reporting-live-panel"/);
});

test('the browser tab title is Fire Watch without a hyphen', () => {
  const buildSrc = readFileSync(new URL('../build.js', import.meta.url), 'utf8');
  assert.match(buildSrc, /<title>Fire Watch<\/title>/);
  assert.doesNotMatch(buildSrc, /<title>Fire-Watch<\/title>/);
});

test('the flame mark is also the favicon', () => {
  const buildSrc = readFileSync(new URL('../build.js', import.meta.url), 'utf8');
  assert.match(buildSrc, /<link rel="icon" type="image\/svg\+xml" href="\/favicon\.svg" \/>/);
  assert.match(buildSrc, /await writeFile\('dist\/favicon\.svg', favicon\)/);
  assert.match(buildSrc, /const favicon = `<svg xmlns="http:\/\/www\.w3\.org\/2000\/svg" viewBox="0 0 24 24">/);
  assert.match(buildSrc, /linearGradient id="fwFlameGrad"/);
});

test('Event Storm keeps blinking while any breach exists, not only for 10 minutes', () => {
  assert.match(appSrc, /const stormActive = \(stormCount \?\? storm\.events\.length\) > 0;/);
  assert.doesNotMatch(appSrc, /stormClock - stormLatest/);
});

test('the header shows the flame mark next to Fire Watch', () => {
  assert.match(appSrc, /function FireWatchLogo\(\)/);
  assert.match(appSrc, /<FireWatchLogo \/>/);
  assert.match(appSrc, /<Typography variant="h1">Fire Watch<\/Typography>/);
  assert.doesNotMatch(appSrc, /<Typography variant="h1"[^>]*>Fire-Watch<\/Typography>/);
});

test('History window offers last 6 hours and last 7 days', () => {
  assert.match(appSrc, /\{ id: '6h', label: 'last 6 hours' \}/);
  assert.match(appSrc, /\{ id: '7d', label: 'last 7 days' \}/);
});

test('severityPaletteVars emits only changed severities', () => {
  assert.deepEqual(severityPaletteVars(defaultSeverityColors(), false), {});
  const v = severityPaletteVars({ CRITICAL: { color: '#00ff00' } }, false);
  assert.equal(v['--sev-critical-bg'], '#00ff00');
  assert.equal(v['--sev-critical-fg'], '#1a1a1a');
  assert.ok(v['--row-critical']);
  assert.equal(v['--bar-critical'], '#00ff00');
  assert.equal(v['--sev-warning-bg'], undefined, 'unchanged severities stay on the CSS default');
});


// ------------------------------------------------- Event Storm tab wiring
test('the Event Storm tab is a query-backed tab with its own badge', () => {
  assert.match(appSrc, /\{ id: 'storm', label: 'Event Storm' \}/);
  assert.match(appSrc, /if \(frame\.op === 'stormEvents'\)/);
  assert.match(appSrc, /loadStormEvents\(\)/);
  assert.match(appSrc, /storm: stormCount === null \? storm\.events\.length : stormCount/);
  assert.match(appSrc, /if \(frame\.op === 'stormSummary'\)/);
  assert.match(appSrc, /const STORM_COLS = \['Device', 'Event key', 'Summary', 'Configured', 'Peak', 'Shed', 'Last breach', 'Action'\]/);
});

test('Event Storm summary updates the open tab list, not only its badge', () => {
  assert.match(appSrc, /if \(frame\.op === 'stormSummary'\)[\s\S]*?if \(Array\.isArray\(frame\.events\)\)[\s\S]*?events: frame\.events/);
});

test('Event Storm configuration is a shared configuration page', () => {
  assert.match(appSrc, /\['storm-config', 'Event Storm', ReportProblemIcon\]/);
  assert.match(appSrc, /function StormConfigPanel/);
  assert.match(appSrc, /ws\.send\(JSON\.stringify\(\{ op: 'stormConfig' \}\)\)/);
  assert.match(appSrc, /op: 'setStormConfig'/);
  assert.match(appSrc, /\{area === 'storm-config' \?/);
});

test('History severity filter is sent server-side and page size supports the full window', () => {
  assert.match(appSrc, /const HISTORY_PAGE_SIZES = \[50, 100, 200, 500, 1000\]/);
  assert.match(appSrc, /severity: historySeverity \|\| undefined/);
  assert.match(appSrc, /history\.[0-9a-zA-Z]+ \? .*\|\$\{history\.limit\}\|\$\{historySeverity\}\|\$\{tabNonce\}/);
  assert.match(appSrc, /if \(severity\) frame\.severity = severity;/);
  assert.match(appSrc, /filterEvents\(history\.events, historyFilter, ''\)/);
});
