/**
 * Dev harness: serves the built frontend and a mock WebSocket that emits a
 * realistic event stream. Used only to take screenshots — not shipped.
 *
 *   node devserver.js
 *   open http://127.0.0.1:5599
 */
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';
import { gzipSync } from 'node:zlib';
// The record key is a hash of device + summary, and it is computed by the same
// module the worker uses. Re-deriving it here would let the harness drift from the
// real key, which would make every local test of the join pass while the deployed
// one failed.
import { bareKeyFor } from '../worker/src/keygen.js';

const PORT = Number(process.env.PORT || 5599);
// Module-relative, NOT cwd-relative: the terminal may run this from anywhere.
const DIST = fileURLToPath(new URL('./dist/', import.meta.url));

const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
};

const server = http.createServer(async (req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/config.json') {
    res.writeHead(200, { 'content-type': MIME['.json'], 'cache-control': 'no-store' });
    res.end(JSON.stringify({ wsUrl: `ws://127.0.0.1:${PORT}/ws`, backfillDefaultMinutes: 15, resolveWsHostFromPage: false }));
    return;
  }
  if (url === '/healthz') { res.writeHead(200).end('ok\n'); return; }
  let file = path.join(DIST, url === '/' ? 'index.html' : url);
  if (!existsSync(file)) file = path.join(DIST, 'index.html');
  try {
    const body = await readFile(file);
    res.writeHead(200, {
      'content-type': MIME[path.extname(file)] || 'application/octet-stream',
      'cache-control': 'no-store',
    });
    res.end(body);
  } catch {
    res.writeHead(404).end();
  }
});

const wss = new WebSocketServer({ server, path: '/ws' });

// ---------------------------------------------------------------- fake stream
const now = Date.now();
const SOURCES = ['edge-gw-01', 'edge-gw-02', 'core-sw-07', 'sensor-rack-a'];
const TYPES = ['link.down', 'power.fault', 'telemetry.temperature', 'disk.smart'];

// The upstream payload fields a real producer sends; the mock must populate them
// or the enriched columns would be empty in every screenshot.
const ENRICH = [
  {
    EVT_Agent: 'Prometheus', EVT_AgentOwner: 'AM-000042', EVT_Device: 'core-sw-07',
    EVT_EventKey: 'net.link.down', EVT_Environment: 'production',
    EVT_Identifier: 'sw07/gi0/12', EVT_URL: 'https://grafana.invalid/d/net/gi0-12',
    EVT_Details: 'uplink carrier lost after 3 retries; last flush 12s ago',
  },
  {
    EVT_Agent: 'Zabbix', EVT_AgentOwner: 'AM-000117', EVT_Device: 'db-node-03',
    EVT_EventKey: 'hw.psu.voltage', EVT_Environment: 'production',
    EVT_Identifier: 'db03/psu-b', EVT_URL: 'https://zabbix.invalid/triggers/8814',
    EVT_Details: 'PSU-B rail sagged to 11.4V under load; redundancy is now lost',
  },
  {
    EVT_Agent: 'SNMP', EVT_AgentOwner: 'AM-000208', EVT_Device: 'sensor-rack-a',
    EVT_EventKey: 'env.temperature', EVT_Environment: 'stage',
    EVT_Identifier: 'rack-a/inlet-2', EVT_URL: 'https://grafana.invalid/d/rack-a',
    EVT_Details: 'inlet temperature 41C, above the 38C staging threshold',
  },
  {
    EVT_Agent: 'SMARTd', EVT_AgentOwner: 'AM-000315', EVT_Device: 'edge-gw-02',
    EVT_EventKey: 'disk.predictive', EVT_Environment: 'development',
    EVT_Identifier: 'gw02/disk0', EVT_URL: 'https://wiki.invalid/runbooks/smart',
    EVT_Details: 'reallocated sector count climbed from 8 to 31 in 24h',
  },
];

function mkEvent(i, overrides = {}) {
  const first = now - (40 - i) * 45_000;
  // The INTERNAL severity, as the ingress emits it after mapping the producer's
  // value down onto five levels. The producer's own severity rides along in
  // `payload.EVT_Severity`, exactly as the real ingress preserves it — without
  // this the mock showed `CLOSE`, a value no producer ever sends, because the
  // badge falls back to the internal name when the original is absent.
  const derived = ['CRITICAL', 'WARNING', 'FATAL', 'HARMLESS', 'CLOSE'][i % 5];
  // The severity the event ACTUALLY carries. An override wins, so the producer
  // value below must be derived from THIS, not from the index.
  //
  // Deriving it from the index meant an overridden event kept the producer
  // severity belonging to a completely different row: the live stream sends
  // `severity: 'CRITICAL'` with `payload.EVT_Severity: 'MINOR'`, so the badge said
  // MINOR while the row was CRITICAL. The severity FILTER then looked broken —
  // selecting CRITICAL matched rows badged MINOR — when the filter was correct and
  // the fixture was lying. A harness that contradicts itself hides the bug it is
  // meant to exercise.
  const internal = overrides.severity ?? derived;
  const producerSeverity = {
    CRITICAL: 'MAJOR',
    MAJOR: 'CRITICAL',
    WARNING: 'MINOR',
    MINOR: 'WARNING',
    FATAL: 'CRITICAL',
    HARMLESS: 'INFORMATION',
    INFORMATION: 'HARMLESS',
    CLOSE: 'CLEAR',
    CLEAR: 'CLOSE',
  }[internal] ?? internal;
  const source = SOURCES[i % SOURCES.length];
  const summary = [
    'uplink flapping on port Gi0/24',
    'PSU 2 input voltage out of range',
    'inlet temperature 41.2C above threshold',
    'SMART predictive failure on /dev/sda',
    'link restored after 3 retries',
    'operator acknowledged and closed',
  ][i % 6];
  return {
    id: `evt-${i}`,
    // The record key the real worker publishes. Computed with the real keygen
    // module so the harness cannot drift from the deployed key: the frontend joins
    // the live tail and the board on this value, so a mock that invented its own
    // would pass locally and break in production.
    key: bareKeyFor({ source, payload: { msg: overrides.payload?.msg ?? summary } }),
    source,
    type: TYPES[i % TYPES.length],
    severity: internal,
    ts: new Date(first).toISOString(),
    brokerTs: first,
    payload: {
      EVT_Severity: producerSeverity,
      msg: overrides.payload?.msg ?? summary,
      FirstOccurrence: new Date(first).toISOString(),
      LastOccurrence: new Date(first + 30_000).toISOString(),
      // No `Count`. The real ingress never emits one, and the mock fabricating
      // 1-5 made a dead field look meaningful — the harness has to show the same
      // shape production does or it hides exactly this kind of problem.
      ...ENRICH[i % ENRICH.length],
      ...(i % 3 === 0
        ? {
            msgc: {
              __gz: gzipSync(
                Buffer.from(
                  `--- device report ---\ndevice: ${SOURCES[i % SOURCES.length]}\ntimestamp: ${new Date(now).toISOString()}\n\n` +
                  `interface Gi0/24\n  state        : flapping\n  flaps (1h)   : 14\n  last change  : 2s ago\n  ` +
                  `speed        : 1000baseT\n  duplex       : full\n  errors in    : 0\n  errors out   : 0\n\n` +
                  `neighbour\n  remote       : core-sw-07 / Gi1/0/12\n  cdp holdtime : 120\n\n` +
                  `recommendation: check SFP and patch cable; if flaps persist, replace the optics.\n`,
                  'utf8',
                ),
              ).toString('base64'),
            },
          }
        : {}),
    },
    ...overrides,
  };
}

// Ack state, shared across sockets the way the real gateway shares it through
// event:{key} in Valkey.
const acks = new Map();

// One shared timer so every socket sees the same simulated database flip, rather
// than one timer per connection.
let devserverDbTimer = null;

/**
 * What the mock currently considers "open".
 *
 * Tracked state rather than a hard-coded list, because a resync must be
 * idempotent with respect to the live demo stream: if it answered with a fixed
 * set it would resurrect rows the stream had just retired, and the local
 * behaviour would disagree with the real gateway (which derives the set from
 * `idx:event:open`). That makes the harness useless for the exact bug this
 * feature exists to fix.
 */
const openAlerts = new Map();

/** Apply a fold-like outcome to the mock's open set. */
function foldMock(evt, applied) {
  const key = evt?.key;
  if (!key) return;
  if (applied === 3) { openAlerts.delete(key); return; }
  if (applied === 1 || applied === 2) {
    const prev = openAlerts.get(key);
    const now = evt.brokerTs ?? Date.now();
    openAlerts.set(key, {
      key,
      severity: evt.severity,
      firstSeen: prev ? prev.firstSeen : now,
      lastSeen: now,
      count: prev ? prev.count + 1 : 1,
    });
  }
}

function mockOpenAlerts() {
  return [...openAlerts.values()];
}

/**
 * Retired alerts, kept for the State chip in Live events / All events.
 *
 * A row's `alertState` is a property of the RECORD it belongs to, so the mock has
 * to remember what retired even though no tab lists closures any more. Populated
 * from the same fold path that feeds the open set, so a retirement moves a key
 * rather than duplicating it — the invariant the real fold maintains by writing
 * both indexes in one script.
 */
const closedMock = new Map();

/**
 * The global column configuration, as the harness stores it.
 *
 * EMPTY by default, which is the interesting case: the client must render the
 * built-in column names when nothing has been saved, so an empty store is a valid
 * answer rather than a missing one.
 */
const columnConfig = {};

/**
 * The live ingest contract, for the harness.
 *
 * `schema: null` + `source: 'file'` is what the real gateway answers when nothing is
 * stored: the ingress is running the document in its image and the client renders its
 * own copy. Starting here means the harness exercises the "untouched install" path,
 * which is the one a fresh deploy takes.
 *
 * `let` because `setIngestSchema` replaces it wholesale — the hash is a snapshot, not
 * a merge.
 */
let ingestContract = { op: 'ingestSchema', schema: null, identifierKeys: [], source: 'file' };

/**
 * Every event the mock has produced, keyed by id.
 *
 * The real worker writes each accepted event to a global timeline; the mock keeps
 * this Map so `op: allEvents` can answer a time-windowed query without inventing
 * rows. Populated from the same emit path as the live stream, so the two agree.
 */
const mockEventLog = new Map();

/** Record an event for the All Events tab. Bounded like the real index. */
function logMockEvent(evt) {
  if (!evt?.id) return;
  mockEventLog.set(evt.id, evt);
  if (mockEventLog.size > 5000) {
    // Drop the oldest by brokerTs; the real index prunes by age instead.
    const oldest = [...mockEventLog.entries()]
      .sort((a, b) => (a[1].brokerTs ?? 0) - (b[1].brokerTs ?? 0))
      .slice(0, 500);
    for (const [id] of oldest) mockEventLog.delete(id);
  }
}

// Seed the log at load, NOT inside the subscribe handler.
//
// The real gateway answers `op: allEvents` from Valkey, where the records exist
// whether or not anyone is connected. Seeding on subscribe made the mock answer an
// early query with ZERO rows and then populate a second later — which is exactly
// how a client that asks too early looks correct in the harness and empty in
// production. The harness has to have the same property as the thing it stands in
// for, or it hides the bug it exists to reveal.
for (let i = 0; i < 14; i += 1) logMockEvent(mkEvent(i));

// Seeded at load, not on subscribe, so the State chip has closed rows to report
// from the first frame.
{
  const seeds = [
    { key: 'db-node-03:hw.psu.voltage', severity: 'CLOSE', at: 6 * 3600e3,
      src: 'db-node-03', type: 'hw.psu.voltage', agent: 'Zabbix', count: 3 },
    { key: 'core-sw-07:net.link.down', severity: 'HARMLESS', at: 26 * 3600e3,
      src: 'core-sw-07', type: 'net.link.down', agent: 'Prometheus', count: 11 },
    { key: 'edge-gw-02:disk.predictive', severity: 'CLOSE', at: 3 * 86400e3,
      src: 'edge-gw-02', type: 'disk.predictive', agent: 'SMARTd', count: 1 },
    { key: 'sensor-rack-a:env.temperature', severity: 'CLOSE', at: 5 * 86400e3,
      src: 'sensor-rack-a', type: 'env.temperature', agent: 'SNMP', count: 6 },
  ];
  for (const seed of seeds) {
    const closedAt = Date.now() - seed.at;
    closedMock.set(seed.key, {
      key: seed.key,
      severity: seed.severity,
      firstSeen: closedAt - 900e3,
      lastSeen: closedAt - 60e3,
      count: seed.count,
      closedAt,
      closedBy: 'seed-' + seed.key,
      state: 'closed',
      event: {
        id: 'seed-' + seed.key, source: seed.src, type: seed.type,
        severity: seed.severity, brokerTs: closedAt,
        payload: {
          EVT_Severity: seed.severity === 'CLOSE' ? 'CLEAR' : 'INFORMATION',
          msg: seed.type + ' cleared on ' + seed.src,
          EVT_Device: seed.src, EVT_EventKey: seed.type, EVT_Agent: seed.agent,
          EVT_AgentOwner: 'AM-000100', EVT_Environment: 'production',
          EVT_Identifier: seed.src + '/' + seed.type,
          EVT_Details: seed.type + ' cleared on ' + seed.src,
        },
      },
    });
  }
}

function retireMock(evt, applied) {
  if (applied !== 3 || !evt?.key) return;
  const key = evt.key;
  const open = openAlerts.get(key);
  const closedAt = evt.brokerTs ?? Date.now();
  if (!closedMock.has(key)) {
    closedMock.set(key, {
      key,
      severity: evt.severity,
      firstSeen: open?.firstSeen ?? closedAt,
      lastSeen: open?.lastSeen ?? closedAt,
      count: open?.count ?? 1,
      closedAt,
      closedBy: evt.id ?? null,
      state: 'closed',
      event: { ...evt, payload: evt.payload },
    });
  }
  openAlerts.delete(key);
}

// Journal store: alert key -> [{id,by,at,text}], newest last (the real gateway
// stores oldest-first in a Redis list and reverses on read). Seeded so the panel
// has something to show before anyone types anything, and so the "no notes yet"
// state is reachable by clearing them.
const journalMock = new Map();
journalMock.set('core-sw-07:link.down', [
  { id: 'seed-j1', by: 'alice', at: Date.now() - 12 * 60e3,
    text: 'Swapped the SFP on Gi0/24. Flaps stopped for 4 minutes, watching.' },
  { id: 'seed-j2', by: 'bob', at: Date.now() - 5 * 60e3,
    text: 'Uplink counters clean since the swap.\nLeaving the ticket open until the 1h window closes.' },
]);

wss.on('connection', async (ws) => {
  ws.on('message', async (raw) => {
    let frameIn;
    try {
      frameIn = JSON.parse(raw.toString());
    } catch { return; }

    // ---- op: alerts — bulk ack-state read, mirroring handleAlertQuery.
    if (frameIn.op === 'alerts') {
      const alertsOut = [];
      for (const key of frameIn.keys || []) {
        const ack = acks.get(key);
        alertsOut.push(ack ? { key, ack } : null);
      }
      ws.send(JSON.stringify({ op: 'alerts', alerts: alertsOut.filter(Boolean) }));
      return;
    }

    // ---- op: ack — first one wins, mirroring the Lua in ackAlert().
    if (frameIn.op === 'ack') {
      const key = frameIn.key;
      if (typeof key !== 'string' || key === '') {
        ws.send(JSON.stringify({ op: 'error', code: 'bad_key', message: 'key required' }));
        return;
      }
      const existing = acks.get(key);
      if (existing) {
        ws.send(JSON.stringify({ op: 'alert', key, ack: existing }));
        return;
      }
      const ack = { by: frameIn.by || 'anonymous', at: Date.now() };
      acks.set(key, ack);
      // Broadcast to every socket, like fw:ch:alerts in the real gateway.
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) {
          client.send(JSON.stringify({ op: 'alert', key, ack }));
        }
      }
      return;
    }

    // ---- op: resync — re-send the authoritative open set, mirroring
    // handleResync in the gateway. The real one reads idx:event:open; this
    // mock has no alert store, so it reports whatever the demo believes is open.
    // The point of supporting it at all is that the client must not sit waiting
    // for a reply that never comes when developing locally.
    if (frameIn.op === 'resync') {
      ws.send(JSON.stringify({ op: 'snapshot', alerts: mockOpenAlerts() }));
      return;
    }

    // ---- op: journal — append one note, mirroring handleJournalAppend.
    if (frameIn.op === 'journal') {
      const key = frameIn.key;
      const text = typeof frameIn.text === 'string' ? frameIn.text.trim() : '';
      if (typeof key !== 'string' || !key.includes(':')) {
        ws.send(JSON.stringify({ op: 'error', code: 'bad_key', message: 'key must be a 32-hex record key' }));
        return;
      }
      if (text === '') {
        ws.send(JSON.stringify({ op: 'error', code: 'empty_note', message: 'a journal entry cannot be empty' }));
        return;
      }
      const entry = {
        id: `j-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`,
        by: typeof frameIn.by === 'string' && frameIn.by.trim() ? frameIn.by.trim() : 'anonymous',
        at: Date.now(),
        text: text.slice(0, 1024),
      };
      const list = journalMock.get(key) || [];
      list.push(entry);
      // Same cap as the real gateway.
      journalMock.set(key, list.slice(-200));
      // Echo to the writer, then broadcast; the mock has no echo guard because it
      // does not need one — the client de-duplicates by entry id.
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) {
          client.send(JSON.stringify({ op: 'journal', key, entry }));
        }
      }
      return;
    }

    // ---- op: journals — bulk read, newest first, like readJournals.
    if (frameIn.op === 'journals') {
      const keys = Array.isArray(frameIn.keys) ? frameIn.keys : [];
      const limit = Math.min(frameIn.limit || 50, 200);
      const journals = keys
        .filter((k) => typeof k === 'string' && k.includes(':'))
        .slice(0, 200)
        .map((key) => {
          const all = journalMock.get(key) || [];
          const newestFirst = [...all].reverse();
          return { key, entries: newestFirst.slice(0, limit), truncated: all.length > limit };
        });
      ws.send(JSON.stringify({ op: 'journals', journals }));
      return;
    }

    // ---- op: close — retire one alert, mirroring handleClose in the gateway.
    //
    // The mock did not answer this op at all, so right-click → Close did NOTHING
    // locally: the frame went out and no reply came back. That looks exactly like a
    // broken frontend, and it is the third time an unhandled op has hidden a working
    // feature (delete and journal were the others). Every op the UI sends needs an
    // answer here.
    if (frameIn.op === 'close') {
      const key = frameIn.key;
      if (typeof key !== 'string' || !key.includes(':')) {
        ws.send(JSON.stringify({ op: 'error', code: 'bad_key', message: 'key must be a 32-hex record key' }));
        return;
      }
      const open = openAlerts.get(key);
      if (!open) {
        // Already retired — the real gateway answers `closeFrame` anyway (a close is
        // idempotent), and says `already` only when it has an ack to report.
        ws.send(JSON.stringify({ op: 'alert', key, applied: 3, closedBy: frameIn.by || 'operator' }));
        return;
      }
      // Build a CLEAR record so the row's State chip reads `closed`, exactly like
      // retireMock does for a CLOSE event from a producer.
      const now = Date.now();
      const [source, ...rest] = key.split(':');
      const type = rest.join(':');
      const evt = mkEvent(0, {
        id: `operator-clear-${key.replace(/[^a-z0-9]+/gi, '_')}-${now}`,
        source,
        type,
        severity: 'CLOSE',
        brokerTs: now,
        payload: {
          EVT_Severity: 'CLEAR',
          msg: `${type} cleared on ${source} by ${frameIn.by || 'operator'}`,
          EVT_Device: source,
          EVT_EventKey: type,
          EVT_Agent: 'operator',
          EVT_AgentOwner: 'AM-000000',
        },
      });
      retireMock(evt, 3);
      logMockEvent(evt);
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) {
          client.send(JSON.stringify({ op: 'event', event: evt, applied: 3 }));
          client.send(JSON.stringify({ op: 'alert', key, applied: 3, closedBy: frameIn.by || 'operator' }));
        }
      }
      return;
    }

    // ---- op: delete — remove one event record, mirroring handleDelete in the
    // gateway. The mock used to ignore this op entirely, so right-click → Delete
    // did NOTHING locally: the frame went out and no reply came back, which looks
    // exactly like a frontend bug. The harness has to answer the ops the UI sends,
    // or it turns every one of them into a false report.
    if (frameIn.op === 'delete') {
      const id = frameIn.id;
      if (typeof id !== 'string' || id === '') {
        ws.send(JSON.stringify({ op: 'error', code: 'bad_id', message: 'id required' }));
        return;
      }
      if (!mockEventLog.has(id)) {
        ws.send(JSON.stringify({ op: 'error', code: 'no_such_event',
          message: 'that event no longer exists' }));
        return;
      }
      mockEventLog.delete(id);
      // The alert aggregate keeps its count (the fold owns it) but loses the
      // reference to the dead record, same as the real gateway's clients.
      for (const [key, row] of openAlerts) {
        if (row.event?.id === id) openAlerts.set(key, { ...row, event: undefined });
      }
      for (const [key, row] of closedMock) {
        if (row.event?.id === id) closedMock.set(key, { ...row, event: undefined });
      }
      // Broadcast, like fw:ch:alerts: a delete on one connection must clear the row
      // on every other.
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) {
          client.send(JSON.stringify({ op: 'deleted', id }));
        }
      }
      return;
    }

    // ---- op: closed — the recently retired alerts, mirroring handleClosedQuery.
    // Built from the mock's own retired set so the tab shows something coherent
    // with the rest of the demo, rather than a hard-coded fixture that contradicts
    // the live stream.
    // ---- op: allEvents — every stored event in a window, mirroring
    // handleAllEventsQuery. Built from the mock's own event log so the tab agrees
    // with the live stream rather than showing a fixture that contradicts it.
    if (frameIn.op === 'allEvents') {
      const RANGE_MS = { '1h': 3600e3, '6h': 6 * 3600e3, '24h': 24 * 3600e3,
                         '7d': 7 * 86400e3 };
      const range = RANGE_MS[frameIn.range] ? frameIn.range : '24h';
      const now = Date.now();
      const since = now - RANGE_MS[range];
      const limit = Math.min(frameIn.limit || 1000, 1000);
      // ONE MEMBER PER CONDITION, like the real `idx:event:all`.
      //
      // This op used to answer from `mockEventLog`, which is keyed by event ID and so
      // holds one row per ARRIVAL. The real gateway reads `idx:event:all`, whose
      // members are record keys — the worker ZADDs the same condition again rather
      // than adding a second member. The mock therefore disagreed with production in
      // the most misleading possible way: here every arrival grew the list and the
      // badge, so a frozen All events badge could never be reproduced locally, while
      // against the real gateway the badge legitimately stands still when the stream
      // is repeating conditions.
      //
      // Measured on the cluster to settle which was right: 3 repeats of one condition
      // + 1 new one -> `idx:event:all` = 2, `idx:history` = +4. Per-condition.
      //
      // `idx:history` is what enumerates deliveries, and `op: history` already mirrors
      // it from `mockEventLog`.
      const byCondition = new Map();
      for (const e of mockEventLog.values()) {
        if (!e?.key) continue;
        const prev = byCondition.get(e.key);
        // Newest arrival wins, exactly as the fold leaves one hash holding lastSeen.
        if (!prev || (e.brokerTs ?? 0) >= (prev.brokerTs ?? 0)) byCondition.set(e.key, e);
      }
      const rows = [...byCondition.values()]
        .filter((e) => (e.brokerTs ?? 0) > since)
        .sort((a, b) => (b.brokerTs ?? 0) - (a.brokerTs ?? 0));
      const page = rows.slice(0, limit);
      // Join the alert state the way the real gateway does: the EVENT has no state,
      // the RECORD does. A key in openAlerts is open; one in
      // closedMock is closed; neither means unknown.
      const withState = page.map((e) => {
        const key = e.key;
        const isOpen = openAlerts.has(key);
        const closed = closedMock.get(key);
        const row = isOpen ? openAlerts.get(key) : closed;
        return {
          ...e,
          alertState: isOpen ? 'open' : (closed ? 'closed' : null),
          alertClosedAt: isOpen ? null : (closed?.closedAt ?? null),
          // The ALERT's rollup, not a per-event number.
          alertCount: row?.count ?? null,
        };
      });
      ws.send(JSON.stringify({
        op: 'allEvents',
        events: withState,
        // The WINDOW total, not the page size — the client's badge reads this.
        total: rows.length,
        range,
        truncated: page.length === limit,
        sinceMs: since,
        untilMs: now,
      }));
      return;
    }

    // ---- op: history — the per-DELIVERY audit trail, mirroring handleHistoryQuery.
    //
    // Built from the mock's own log so it agrees with the live stream. Each stored
    // event is ONE delivery here, exactly as the real worker writes one `hist:`
    // hash per message BEFORE the fold runs.
    if (frameIn.op === 'history') {
      const RANGE_MS = { '15m': 900e3, '1h': 3600e3, '6h': 6 * 3600e3,
                         '24h': 24 * 3600e3, '3d': 3 * 86400e3 };
      const range = RANGE_MS[frameIn.range] ? frameIn.range : '24h';
      const now = Date.now();
      const since = now - RANGE_MS[range];
      // Mirror the gateway's clamp: `limit` is a PAGE size, and `total` still
      // reports the whole window so the client can say "showing 50 of 812".
      const limit = Math.max(1, Math.min(Number(frameIn.limit) || 50, 1000));
      const all = [...mockEventLog.values()]
        .filter((e) => (e.brokerTs ?? 0) > since)
        .sort((a, b) => (b.brokerTs ?? 0) - (a.brokerTs ?? 0));
      const rows = (frameIn.key ? all.filter((e) => e.key === frameIn.key) : all)
        .slice(0, limit)
        .map((e, i) => ({
          // One row per DELIVERY. The mock's log is keyed by message id, so two
          // entries with the same id would be a redelivery in the real system; the
          // suffix keeps them distinct here, exactly as a UUID does for the worker.
          deliveryId: `${e.id}-${i}`,
          id: e.id,
          arrivalId: `${e.id}-${i}`,
          key: e.key,
          source: e.source,
          type: e.type,
          severity: e.severity,
          displaySeverity: e.displaySeverity ?? e.severity,
          summary: e.payload?.msg ?? '',
          payload: e.payload ?? {},
          brokerTs: e.brokerTs,
          ts: e.ts ?? null,
          // No `applied`: the real trail is written BEFORE the fold, so no verdict
          // exists at that point. Inventing one here would make the harness show a
          // column production cannot fill.
        }));
      ws.send(JSON.stringify({
        op: 'history',
        events: rows,
        total: frameIn.key ? rows.length : all.length,
        range,
        key: frameIn.key ?? null,
        truncated: rows.length >= limit,
        sinceMs: since,
        untilMs: now,
      }));
      return;
    }

    // ---- op: report — aggregate over the mock history log for the same range.
    if (frameIn.op === 'report') {
      const RANGE_MS = { '15m': 900e3, '1h': 3600e3, '6h': 6 * 3600e3,
                         '24h': 24 * 3600e3, '7d': 7 * 86400e3,
                         '30d': 30 * 86400e3, '365d': 365 * 86400e3 };
      const custom = Number.isFinite(frameIn.sinceMs) && Number.isFinite(frameIn.untilMs);
      const range = custom ? 'custom' : (RANGE_MS[frameIn.range] ? frameIn.range : '24h');
      const now = Date.now();
      const since = custom ? Math.max(0, frameIn.sinceMs) : now - RANGE_MS[range];
      const until = custom ? Math.min(now, frameIn.untilMs) : now;
      const inWindow = [...mockEventLog.values()].filter((e) => {
        const ts = e.brokerTs ?? 0;
        return ts >= since && ts <= until;
      });
      const group = (fn) => {
        const m = new Map();
        for (const e of inWindow) {
          const k = fn(e);
          if (k == null) continue;
          m.set(k, (m.get(k) ?? 0) + 1);
        }
        return [...m.entries()].sort((a, b) => b[1] - a[1]);
      };
      const sev = group((e) => `${e.severity}|${e.displaySeverity ?? e.severity}`);
      const conds = new Map();
      for (const e of inWindow) {
        const cur = conds.get(e.key) || {
          key: e.key, source: e.source, type: e.type,
          summary: e.payload?.msg ?? '', count: 0, firstTs: Infinity, lastTs: -Infinity,
        };
        cur.count += 1;
        if ((e.brokerTs ?? 0) < cur.firstTs) cur.firstTs = e.brokerTs;
        if ((e.brokerTs ?? 0) > cur.lastTs) cur.lastTs = e.brokerTs;
        conds.set(e.key, cur);
      }
      const top = [...conds.values()].sort((a, b) => b.count - a.count).slice(0, 50);
      ws.send(JSON.stringify({
        op: 'report',
        report: {
          total: inWindow.length,
          conditions: conds.size,
          devices: new Set(inWindow.map((e) => e.source)).size,
          eventKeys: new Set(inWindow.map((e) => e.type)).size,
          firstTs: inWindow.length ? Math.min(...inWindow.map((e) => e.brokerTs ?? 0)) : null,
          lastTs: inWindow.length ? Math.max(...inWindow.map((e) => e.brokerTs ?? 0)) : null,
          bySeverity: sev.map(([k, count]) => {
            const [severity, displaySeverity] = k.split('|');
            return { severity, displaySeverity, count };
          }),
          byDevice: group((e) => String(e.source ?? '')).slice(0, 20)
            .map(([source, count]) => ({ source, count })),
          byEventKey: group((e) => String(e.type ?? '')).slice(0, 20)
            .map(([type, count]) => ({ type, count })),
          topConditions: top,
        },
        range,
        customRange: custom,
        sinceMs: since,
        untilMs: until,
      }));
      return;
    }

    // ---- op: columns / setColumns — the global data-to-columns configuration.
    //
    // Held in a module-level map so a change survives a reconnect in the harness,
    // exactly as the real one survives in Valkey. Seeded EMPTY on purpose: an empty
    // store is "all defaults", which is the state a fresh install is in, and it is
    // the case the merge logic exists for.
    if (frameIn.op === 'columns') {
      ws.send(JSON.stringify({ op: 'columns', columns: columnConfig }));
      return;
    }
    if (frameIn.op === 'setColumns') {
      // Mirror the gateway: merge over what is stored, then ECHO the merged map —
      // the client re-renders from the reply, not from what it sent.
      Object.assign(columnConfig, frameIn.columns || {});
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) {
          client.send(JSON.stringify({ op: 'columns', columns: columnConfig }));
        }
      }
      return;
    }

    // ---- op: ingestSchema / setIngestSchema — the live ingest contract.
    //
    // Stored in a module-level variable so a change survives a reconnect, exactly
    // as the real one survives in Valkey. Starts EMPTY, which is `source: 'file'`:
    // the ingress is running the document shipped in its image and the client
    // renders its own copy. That is the state a fresh install is in.
    if (frameIn.op === 'ingestSchema') {
      ws.send(JSON.stringify(ingestContract));
      return;
    }
    if (frameIn.op === 'setIngestSchema') {
      // Mirror the gateway: validate nothing here (the harness is not the
      // authority), store what arrived, echo it back as the stored document, and
      // fan it out to every other client.
      ingestContract = {
        op: 'ingestSchema',
        schema: frameIn.schema ?? null,
        identifierKeys: Array.isArray(frameIn.identifierKeys) ? frameIn.identifierKeys : [],
        source: 'valkey',
      };
      for (const client of wss.clients) {
        if (client.readyState === client.OPEN) client.send(JSON.stringify(ingestContract));
      }
      return;
    }

    if (frameIn.op !== 'subscribe') return;

    // Backfill: honour the client's `since`, like the real gateway now does.
    //
    // The gateway used to skip backfill entirely when a subscription had no source
    // filter, which is the default — so Live events was empty on every refresh and
    // the only rows were whatever arrived after connecting. It now reads the global
    // index, so the mock must do the same or it hides the difference.
    const sinceMs = frameIn.since ? Date.parse(frameIn.since) : Date.now() - 15 * 60e3;
    const history = [...mockEventLog.values()]
      .filter((e) => (e.brokerTs ?? 0) >= (Number.isFinite(sinceMs) ? sinceMs : 0))
      .sort((a, b) => (a.brokerTs ?? 0) - (b.brokerTs ?? 0));
    for (const evt of history) {
      ws.send(JSON.stringify({ op: 'event', event: { ...evt }, applied: null }));
      await new Promise((r) => setTimeout(r, 15));
    }
    ws.send(JSON.stringify({ op: 'hello', server: 'ws-gateway-demo', backfill: history.length, truncated: false,
      // The real gateway reports Valkey health here and on every transition.
      // Sending it keeps the two-chip header exercisable in the harness.
      db: { up: true, checkedAt: Date.now() } }));

    // Exercise the `db` frame: flip the simulated database down for a moment, then
    // back. Without this the down state and the red link are unreachable locally,
    // which is how a broken failure path ships.
    if (!devserverDbTimer) {
      devserverDbTimer = setInterval(() => {
        for (const client of wss.clients) {
          if (client.readyState !== client.OPEN) continue;
          client.send(JSON.stringify({ op: 'db', up: false, checkedAt: Date.now() }));
          setTimeout(() => {
            if (client.readyState === client.OPEN) {
              client.send(JSON.stringify({ op: 'db', up: true, checkedAt: Date.now() }));
            }
          }, 4000);
        }
      }, 25000);
    }

    // Open alerts, so the top table is populated. Each alert is sent once per
    // occurrence because the UI derives the count from the applied:1 frames.
    // Only non-retirement severities can be open (CLOSE/HARMLESS are folds to
    // applied:3), so the mock must not emit applied:1 for those.
    const alerts = [
      { id: 'a1', source: 'core-sw-07', type: 'link.down', severity: 'FATAL', count: 4 },
      { id: 'a2', source: 'edge-gw-01', type: 'power.fault', severity: 'CRITICAL', count: 12 },
      { id: 'a3', source: 'sensor-rack-a', type: 'telemetry.temperature', severity: 'WARNING', count: 37 },
      { id: 'a4', source: 'edge-gw-02', type: 'power.fault', severity: 'CRITICAL', count: 6 },
    ];
    for (const a of alerts) {
      for (let k = 0; k < a.count; k += 1) {
        const evt = mkEvent(0, { id: `${a.id}-${k}`, source: a.source, type: a.type, severity: a.severity });
        foldMock(evt, 1);
        logMockEvent(evt);
        ws.send(JSON.stringify({ op: 'event', event: evt, applied: 1 }));
      }
      await new Promise((r) => setTimeout(r, 20));
    }

    // A redelivery, to show the dedup path: the same event id twice. The real
    // fold drops the second one (returns 0) because the (timestamp, id)
    // watermark already saw it, so it must not change Count or Last occurrence.
    {
      const dup = mkEvent(0, { id: 'a1-0', source: 'core-sw-07', type: 'link.down', severity: 'FATAL' });
      ws.send(JSON.stringify({ op: 'event', event: { ...dup, brokerTs: Date.now() }, applied: 0 }));
    }
    await new Promise((r) => setTimeout(r, 20));

    // Live tail. Semantics mirror the real fold: applied:1 opens/increments an
    // alert, applied:2 coalesces into an existing one, applied:3 retires it.
    // Retirement severities (CLOSE, HARMLESS) only ever produce applied:3.
    let n = 100;
    let open = true; // toggles a demo key so a close is visible mid-stream
    // Rotate through the SAME source/type pairs the seeded alerts use.
    //
    // The tail used to emit a single hard-coded `edge-gw-02:link.flap`, which no
    // alert was ever opened for. With the State column that meant every live row
    // read `unknown` while the board was clearly firing — the harness contradicting
    // itself, which hides the thing the column exists to show.
    const LIVE_PAIRS = [
      { source: 'core-sw-07', type: 'link.down' },
      { source: 'edge-gw-01', type: 'power.fault' },
      { source: 'sensor-rack-a', type: 'telemetry.temperature' },
      { source: 'edge-gw-02', type: 'power.fault' },
    ];
    const tick = setInterval(() => {
      if (ws.readyState !== ws.OPEN) { clearInterval(tick); return; }
      const phase = n % 6;
      let severity = 'WARNING';
      let applied = 1;
      const pair = LIVE_PAIRS[n % LIVE_PAIRS.length];
      const source = pair.source;
      const type = pair.type;

      // Every other tick escalates the severity so a live CRITICAL is visible,
      // and one tick per cycle is a dropped duplicate (applied 0) — exactly what
      // the real fold returns for a redelivered event id, and proof that a
      // duplicate does not touch Count or Last occurrence.
      if (phase === 2) { severity = 'CRITICAL'; }
      if (phase === 5) { applied = 0; }
      if (phase === 4) { applied = open ? 3 : 1; severity = open ? 'CLOSE' : 'CRITICAL'; open = !open; }

      const evt = mkEvent(n, {
        id: `live-${n}`,
        source,
        type,
        severity,
        brokerTs: Date.now(),
        ts: new Date().toISOString(),
        // A NEW CONDITION every tick, which is what the real stream does.
        //
        // `mkEvent` derives both `key` (sha256 of device+summary) and the summary
        // from the bare index `i`, so the rotating `source` alone only ever reached
        // 12 distinct keys — 4 sources x 6 summaries, both cycling on the same
        // period. The record key is the CONDITION, and a `Map` keyed by id kept every
        // arrival, so All events looked like it was growing forever while the badge
        // (correctly, in production terms) would not move: every arrival was a REPEAT
        // of one of 12 conditions. That made the harness unable to show the one thing
        // it is for — a frozen All events badge.
        //
        // Offsetting the summary by `n` gives each tick its own condition, so the
        // badge, the table and the live tail all move together as they do against the
        // real gateway (verified: 3 repeats -> total 1, 1 new condition -> total 2).
        payload: { msg: `live condition #${n}` },
      });
      foldMock(evt, applied);
      retireMock(evt, applied);
      logMockEvent(evt);
      ws.send(JSON.stringify({ op: 'event', event: evt, applied }));
      n += 1;
    }, 1800);
    ws.on('close', () => clearInterval(tick));
  });
});

server.listen(PORT, '127.0.0.1', () => {
  console.log(`dev server on http://127.0.0.1:${PORT}`);
});
