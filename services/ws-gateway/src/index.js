/**
 * ws-gateway — stateless WebSocket fan-out.
 *
 * Every pod subscribes to Dragonfly pub/sub and fans out to its own sockets. No
 * pod needs to know about any other pod, so a Route can round-robin and an HPA
 * can add pods freely (docs/websocket-server.md §2).
 *
 * Deliberate non-features:
 *   - no writes to Dragonfly (no method for it in dragonfly.js)
 *   - no decompression (the browser does it; doing it here would cost CPU per
 *     message per pod for no benefit — payload-and-compression.md §5.1)
 *   - no alert computation (that lives in the worker's fold)
 */
import http from 'node:http';
import { WebSocketServer } from 'ws';
import { loadConfig } from './config.js';
import { createLogger } from './log.js';
import { ValkeyReader } from './valkey.js';
import { HistoryDb } from './historyDb.js';
import { ConfigDb } from './configDb.js';
import {
  matchesSubscription,
  matchesAlertSubscription,
  validateSubscribe,
  RecentIds,
  backfillPlan,
  eventFrame,
  alertFrame,
  shouldFanOut,
  foldDbProbe,
} from './subscription.js';
import {
  validateAck,
  validateAlertQuery,
  validateClose,
  validateDelete,
  validateClosedQuery,
  validateAllEventsQuery,
  operatorCloseEvent,
  operatorDeleteRow,
  validateHistoryQuery,
  normaliseAck,
  ackFrame,
  closeFrame,
  deletedFrame,
} from './ack.js';
import { validateReportQuery, reportFrame, selectVolumeBucketMs } from './report.js';
import {
  validateJournalAppend,
  validateJournalQuery,
  journalEntryFrame,
  journalListFrame,
  journalConfigFrame,
  validateSetJournalConfig,
  DEFAULT_JOURNAL_MAX_ENTRIES,
} from './journal.js';
import {
  COLUMN_DEFAULTS,
  mergeColumns,
  validateSetColumns,
  columnsFrame,
} from './columns.js';
import {
  mergeSeverityColors,
  validateSetSeverityColors,
  severityColorsFrame,
} from './severityColors.js';
import {
  eventTtlFrame,
  validateSetEventTtl,
} from './eventTtl.js';
import {
  historyRetentionFrame,
  validateSetHistoryRetention,
  historyMaxBytesFrame,
  validateSetHistoryMaxBytes,
} from './historyRetention.js';
import {
  STORM_DEFAULTS,
  validateStormDismiss,
  stormDismissedFrame,
  validateSetStormConfig,
  stormConfigFrame,
} from './storm.js';
import {
  validateSetIngestSchema,
  ingestSchemaFrame,
  CORE_KEYS,
} from './ingestSchema.js';

const cfg = loadConfig();
const log = createLogger(cfg.logLevel);

// Shared retention settings, refreshed from PostgreSQL configuration.retention.
// The alert hash and the event record are the same key, so the alert/ack TTL is
// the event TTL; journal notes follow the same window so they cannot outlive the
// incident they annotate.
const retention = {
  alertTtlMs: 604800 * 1000,
  journalTtlMs: 604800 * 1000,
  journalMaxEntries: DEFAULT_JOURNAL_MAX_ENTRIES,
};

/**
 * This pod's identity, used to recognise our own pub/sub broadcasts.
 *
 * A fan-out published on `fw:ch:alerts` comes back to the pod that published it,
 * because pub/sub has no sender filtering. Any handler that ALSO replies to the
 * caller directly will therefore deliver twice unless it can tell its own echo
 * apart — which is exactly the bug that made one operator close count as two.
 */
const POD_NAME = process.env.POD_NAME || 'local';

const reader = new ValkeyReader(cfg, log);
const historyDb = new HistoryDb(cfg, log);
const configDb = new ConfigDb(cfg, log, historyDb.pool);
const recent = new RecentIds(cfg.dedupeLru);

let ready = false;
let connCount = 0;
let msgsOut = 0;

/**
 * Dragonfly health, as last probed.
 *
 * `dbUp` is what clients render. `dbFails` counts CONSECUTIVE failures: a single
 * failed PING is not proof of an outage (a demoted master, a Sentinel re-resolve and
 * a brief network blip are indistinguishable), and a chip that flickers red on noise
 * trains an operator to ignore it.
 *
 * Starts optimistically `true`: the gateway refuses to become ready until it has
 * subscribed, so a client cannot connect before the first successful read.
 */
let dbUp = true;
let dbFails = 0;
let dbCheckedAt = null;

// ------------------------------------------------------------------ HTTP health
const httpServer = http.createServer((req, res) => {
  if (req.url === '/livez') {
    res.writeHead(200, { 'content-type': 'text/plain' }).end('ok\n');
    return;
  }
  if (req.url === '/healthz') {
    // False while the Dragonfly subscriber is down: a pod that cannot subscribe
    // should not receive new sockets (websocket-server.md §7).
    const ok = ready;
    res.writeHead(ok ? 200 : 503, { 'content-type': 'text/plain' })
       .end(`${ok ? 'ready' : 'not ready'} conns=${connCount}\n`);
    return;
  }
  if (req.url === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain' }).end(
      `# TYPE fw_ws_connections gauge\nfw_ws_connections ${connCount}\n` +
      `# TYPE fw_ws_msgs_out_total counter\nfw_ws_msgs_out_total ${msgsOut}\n` +
      `# TYPE fw_ws_ready gauge\nfw_ws_ready ${ready ? 1 : 0}\n` +
      // Exported separately from fw_ws_ready on purpose: they answer different
      // questions. `ready` is "can this pod serve sockets"; `db_up` is "can it
      // read". A pod that is ready while its reads fail serves a stale board, and
      // that used to be invisible to monitoring.
      `# TYPE fw_db_up gauge\nfw_db_up ${dbUp ? 1 : 0}\n` +
      `# TYPE fw_db_consecutive_failures gauge\nfw_db_consecutive_failures ${dbFails}\n`,
    );
    return;
  }
  res.writeHead(404).end();
});

// -------------------------------------------------------------- WebSocket server
const wss = new WebSocketServer({ server: httpServer, maxPayload: 64 * 1024 });

wss.on('connection', (ws, req) => {
  if (connCount >= cfg.maxConns) {
    log.warn('rejecting connection: at max', { max: cfg.maxConns });
    ws.close(1013, 'at capacity');
    return;
  }
  connCount += 1;

  const conn = {
    subscriptions: [],
    framesThisSecond: 0,
    frameWindow: Date.now(),
    outbound: 0,
  };

  // Expose the two things the fan-out loop needs directly on the socket, so it
  // does not need a second per-connection registry to stay in sync.
  ws.__subscriptions = conn.subscriptions;
  ws.__send = (payload) => send(payload);

  /**
   * Liveness. ONE flag, on the socket, cleared by the pong and set by the loop.
   *
   * This used to be two half-finished implementations: the pong handler set
   * `conn.alive`, which nothing ever read, while the heartbeat loop tested and
   * set `ws.__awaitingPong`, which nothing ever cleared. The result was that every
   * socket was terminated one `pongTimeoutMs` after its first heartbeat — measured
   * at 14.97 s, close code 1006 — so each client reconnected forever in a
   * 15-second cycle and the status chip flickered `open → reconnecting → open`.
   *
   * The flag lives on the socket, not on `conn`, because the heartbeat loop only
   * has access to `wss.clients`.
   */
  ws.__awaitingPong = false;
  ws.on('pong', () => { ws.__awaitingPong = false; });

  // Outbound backpressure: a slow consumer is disconnected, never buffered.
  // Buffering turns one slow browser into a memory incident for every client on
  // the pod (websocket-server.md §4).
  const send = (payload) => {
    if (ws.readyState !== ws.OPEN) return;
    if (conn.outbound >= cfg.maxOutboundQueue) {
      log.warn('disconnecting slow consumer', { outbound: conn.outbound });
      ws.close(1011, 'slow_consumer');
      return;
    }
    conn.outbound += 1;
    ws.send(payload, () => { conn.outbound -= 1; });
    msgsOut += 1;
  };

  ws.on('message', async (data) => {
    // Rate limit inbound frames so one chatty client cannot dominate the pod.
    const now = Date.now();
    if (now - conn.frameWindow > 1000) {
      conn.frameWindow = now;
      conn.framesThisSecond = 0;
    }
    conn.framesThisSecond += 1;
    if (conn.framesThisSecond > cfg.maxFramesPerSec) {
      send(JSON.stringify({ op: 'error', code: 'rate_limited', message: 'too many frames' }));
      return;
    }

    let frame;
    try {
      frame = JSON.parse(data.toString('utf8'));
    } catch {
      send(JSON.stringify({ op: 'error', code: 'bad_json', message: 'frame must be JSON' }));
      return;
    }

    if (frame.op === 'pong') {
      // The application-level pong, for a client that answers heartbeats as JSON
      // rather than with a protocol-level frame. Both must clear the same flag or
      // the connection is killed one heartbeat later.
      ws.__awaitingPong = false;
      return;
    }

    if (frame.op === 'ack') {
      await handleAck(conn, frame, send);
      return;
    }

    if (frame.op === 'close') {
      await handleClose(conn, frame, send);
      return;
    }

    if (frame.op === 'delete') {
      await handleDelete(conn, frame, send);
      return;
    }

    if (frame.op === 'alerts') {
      await handleAlertQuery(conn, frame, send);
      return;
    }

    if (frame.op === 'resync') {
      await handleResync(conn, frame, send);
      return;
    }

    if (frame.op === 'closed') {
      await handleClosedQuery(conn, frame, send);
      return;
    }

    if (frame.op === 'allEvents') {
      await handleAllEventsQuery(conn, frame, send);
      return;
    }

    if (frame.op === 'history') {
      await handleHistoryQuery(conn, frame, send);
      return;
    }

    if (frame.op === 'report') {
      await handleReportQuery(conn, frame, send);
      return;
    }

    if (frame.op === 'columns') {
      await handleColumnsRead(send);
      return;
    }

    if (frame.op === 'setColumns') {
      await handleSetColumns(frame, send);
      return;
    }

    if (frame.op === 'ingestSchema') {
      await handleIngestSchemaRead(send);
      return;
    }

    if (frame.op === 'setIngestSchema') {
      await handleSetIngestSchema(frame, send);
      return;
    }

    if (frame.op === 'stormEvents') {
      await handleStormEventsQuery(send);
      return;
    }

    if (frame.op === 'stormConfig') {
      await handleStormConfigRead(send);
      return;
    }

    if (frame.op === 'setStormConfig') {
      await handleSetStormConfig(frame, send);
      return;
    }

    if (frame.op === 'dismissStorm') {
      await handleDismissStorm(frame, send);
      return;
    }

    if (frame.op === 'severityColors') {
      await handleSeverityColorsRead(send);
      return;
    }

    if (frame.op === 'setSeverityColors') {
      await handleSetSeverityColors(frame, send);
      return;
    }

    if (frame.op === 'eventTtl') {
      await handleEventTtlRead(send);
      return;
    }

    if (frame.op === 'setEventTtl') {
      await handleSetEventTtl(frame, send);
      return;
    }

    if (frame.op === 'historyRetention') {
      await handleHistoryRetentionRead(send);
      return;
    }

    if (frame.op === 'setHistoryRetention') {
      await handleSetHistoryRetention(frame, send);
      return;
    }

    if (frame.op === 'historyMaxBytes') {
      await handleHistoryMaxBytesRead(send);
      return;
    }

    if (frame.op === 'setHistoryMaxBytes') {
      await handleSetHistoryMaxBytes(frame, send);
      return;
    }

    if (frame.op === 'journalConfig') {
      await handleJournalConfigRead(send);
      return;
    }

    if (frame.op === 'setJournalConfig') {
      await handleSetJournalConfig(frame, send);
      return;
    }

    if (frame.op === 'journal') {
      await handleJournalAppend(conn, frame, send);
      return;
    }

    if (frame.op === 'journals') {
      await handleJournalQuery(conn, frame, send);
      return;
    }

    if (frame.op !== 'subscribe') {
      send(JSON.stringify({ op: 'error', code: 'bad_op', message: `unknown op ${frame.op}` }));
      return;
    }

    const verdict = validateSubscribe(frame, {
      maxSubscriptions: cfg.maxSubscriptions,
      existing: conn.subscriptions.length,
    });
    if (!verdict.ok) {
      send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
      return;
    }

    conn.subscriptions.push(verdict.sub);
    log.debug('subscription added', { subs: conn.subscriptions.length });

    // ---- snapshot of open alerts
    // Sent BEFORE the backfill so the board has its rows immediately, and sent
    // for every subscribe regardless of `since` or `sources`: "what is firing
    // right now" is not a time-windowed question. A client that connects to a
    // quiet cluster would otherwise show an empty board forever, because the
    // event replay only produces rows as new events arrive.
    const snapshot = await sendSnapshot(verdict.sub, send);

    // ---- backfill, bounded
    const plan = backfillPlan(verdict.sub, Date.now(), cfg.backfillMax);
    let backfilled = 0;
    let truncated = false;
    if (plan) {
      try {
        const sources = verdict.sub.sources.length > 0 ? verdict.sub.sources : [];
        if (sources.length === 0) {
          // No source filter — the common case.
          //
          // This used to be live-only, on the grounds that without a source there
          // was no bounded index to read and scanning every source is the unbounded
          // scan the design forbids. That reasoning predates `idx:event:all`: the worker
          // now writes every record to ONE global timeline, so a windowed read
          // over it is a single bounded ZREVRANGEBYSCORE — exactly what `op:
          // allEvents` already does.
          //
          // Skipping it meant Live events was empty on every refresh, because the
          // only rows were whatever arrived after connecting. The client already asks
          // for a `since` (15 minutes by default), so honour it.
          const ids = await reader.readIndexRange({
            sinceMs: plan.min,
            untilMs: plan.max,
            limit: plan.limit,
          });
          if (ids.length >= plan.limit) truncated = true;
          // `readIndexRange` is ZRANGEBYSCORE, so the ids already arrive OLDEST
          // first — the order the tail renders. No re-sort: reversing here would
          // put the newest at the top of a feed that appends.
          const events = await reader.readEvents(ids);
          for (const evt of events) {
            if (!matchesSubscription(verdict.sub, evt)) continue;
            if (!recent.add(evt.id)) continue;
            send(eventFrame(evt, null));
            backfilled += 1;
          }
        } else {
          for (const source of sources) {
            const ids = await reader.readIndex(source, plan.min, plan.max, plan.limit);
            if (ids.length >= plan.limit) truncated = true;
            const events = await reader.readEvents(ids);
            for (const evt of events) {
              if (!matchesSubscription(verdict.sub, evt)) continue;
              if (!recent.add(evt.id)) continue;
              send(eventFrame(evt, null));
              backfilled += 1;
            }
          }
        }
      } catch (err) {
        log.warn('backfill failed', { err: String(err) });
        send(JSON.stringify({ op: 'error', code: 'backfill_failed', message: 'could not read history' }));
      }
    }

    send(JSON.stringify({
      op: 'hello',
      server: `ws-gateway-${POD_NAME}`,
      backfill: backfilled,
      truncated,
      // The database state as of this connect, so a client that joins while
      // Dragonfly is down does not have to wait for the next probe to find out.
      db: { up: dbUp, checkedAt: dbCheckedAt },
      stormCount: stormSummary.count,
      stormLatest: stormSummary.latest,
    }));
  });

  ws.on('close', () => {
    connCount -= 1;
    log.debug('connection closed', { remaining: connCount });
  });
  ws.on('error', (err) => log.debug('socket error', { err: String(err) }));
});

// ------------------------------------------------------------------- pub/sub wiring
/**
 * Acknowledge an alert on behalf of an operator.
 *
 * Two pods can receive two clicks on the same alert; the Lua in `ackAlert`
 * makes the first one win and the second a no-op, so the attribution cannot be
 * overwritten by a later click.
 *
 * The broadcast is a single `fw:ch:alerts` frame. Every gateway pod receives it
 * through its existing subscriber and fans it out to its own sockets, so the
 * click reaches browsers connected to *other* pods without any pod-to-pod
 * coordination (docs/acknowledge.md §5).
 */
async function handleAck(conn, frame, send) {
  const verdict = validateAck(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  // Bare key, no prefix: valkey.js adds `event:` exactly once.
  const bareKey = verdict.key;
  let result;
  try {
    result = await reader.ackAlert(bareKey, verdict.by, Date.now(), retention.alertTtlMs);
  } catch (err) {
    log.error('ack write failed', { key: verdict.key, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'ack_failed',
      message: 'could not persist the acknowledgement, retry',
    }));
    return;
  }

  if (result.status === 'missing') {
    // The alert hash has expired, or never existed. Do not create one: an
    // ack-only hash would render as a phantom row with no severity and no count.
    send(JSON.stringify({
      op: 'error',
      code: 'no_such_alert',
      message: 'that alert no longer exists',
    }));
    return;
  }

  // Confirm to the originator so its UI settles even if the pub/sub frame is
  // delayed or lost (a reconnect re-reads the state anyway).
  send(ackFrame(verdict.key, result.ack));

  if (result.status === 'acked') {
    try {
      await reader.publish(cfg.channelAlerts, JSON.stringify({
        kind: 'ack',
        key: verdict.key,
        ack: result.ack,
        // Same reason as the close broadcast: the originator was already sent
        // `ackFrame` directly, and this pod's own echo would deliver it twice.
        origin: POD_NAME,
      }));
    } catch (err) {
      // The write is durable already. Other pods will not see this frame, so
      // their clients keep showing the alert as un-acked until they re-read
      // state on reconnect. Loud, because it is a real divergence.
      log.error('ack broadcast failed after a durable write', {
        key: verdict.key, err: String(err),
      });
    }
  }
}

/**
 * Bulk ack-state read for the alerts a client is currently showing.
 *
 * Client-supplied keys, never a server-side scan: `SCAN event:*` on every
 * connect is exactly the unbounded read the design forbids
 * (websocket-server.md §3).
 */
/**
 * Close an alert on behalf of an operator.
 *
 * Same shape as handleAck: validate, one narrow Lua write, confirm to the
 * originator, broadcast so other pods' clients see it immediately.
 *
 * The broadcast frame is `op: alert` with `applied: 3` — the same frame a
 * source-sent CLOSE produces — so clients need no new code path to retire a row.
 */
async function handleClose(conn, frame, send) {
  const verdict = validateClose(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  const bareKey = verdict.key;

  // ---- 1. Read the condition this operator is closing.
  //
  // Needed BEFORE any write, because the event we inject has to carry the
  // condition's own device and summary: the record key is
  // `sha256(device + 0x1f + summary)[0:32]`, so echoing those two fields is what
  // makes the closure land on the SAME key instead of creating a second condition
  // (docs/event-lifecycle.md §11). The key itself is an opaque hash — the values
  // are not recoverable from it.
  let record;
  try {
    record = await reader.readEvent(bareKey);
  } catch (err) {
    log.error('close read failed', { key: bareKey, err: String(err) });
    send(JSON.stringify({
      op: 'error', code: 'close_failed', message: 'could not close the alert, retry',
    }));
    return;
  }
  if (!record || record.unparseable) {
    // Same rule as ack: never create a hash just to close it, or a phantom row
    // with no severity and no count appears on every board.
    send(JSON.stringify({
      op: 'error', code: 'no_such_alert', message: 'that alert no longer exists',
    }));
    return;
  }

  const nowMs = Date.now();

  // ---- 2. Inject it as a REAL EVENT.
  //
  // The closure travels the ordinary pipeline — validated, compressed, folded,
  // forked into the audit trail — rather than being a special-cased state flip.
  // That is the whole request: an operator close must be indistinguishable
  // downstream from a source-sent retirement.
  //
  // `severity: 'CLOSE'` is the INTERNAL retirement value, which the worker accepts
  // on the envelope (`SEVERITIES` in services/worker/src/event.js). `CLEAR` is the
  // producer-side spelling that the ingress maps onto it; we bypass the ingress, so
  // we send the internal value directly.
  //
  // `EVT_Severity: 'CLOSED'` is only the DISPLAY label: it is what the badge
  // renders, and it is deliberately distinct from a source `CLEAR` so an operator
  // can see at a glance that a human ended this one rather than the monitoring.
  const closeEvent = operatorCloseEvent(record, verdict.by, nowMs,
    `operator-close-${bareKey}-${nowMs}`);
  let injected = false;
  try {
    await reader.enqueueEvent(closeEvent, { waitReplicas: cfg.waitReplicas });
    injected = true;
  } catch (err) {
    log.warn('stream append failed — closing by direct write instead', {
      id: closeEvent.id, err: String(err),
    });
  }

  if (!injected) {
    // ---- 2b. Fallback: retire the record directly.
    //
    // Only reached when the stream append failed. The UI still has to be able to
    // close an alert while Valkey refuses stream writes — the alternative is an
    // operator unable to end an incident — so the direct write stays. It is the
    // OLD path, kept narrow on purpose, and it is logged so a close that produced
    // no event is never silent.
    log.warn('closing by direct write: no event could be injected', {
      key: bareKey, by: verdict.by,
    });
    let result;
    try {
      result = await reader.closeAlert(bareKey, verdict.by, nowMs, retention.alertTtlMs);
    } catch (err) {
      log.error('close write failed', { key: bareKey, err: String(err) });
      send(JSON.stringify({
        op: 'error', code: 'close_failed', message: 'could not close the alert, retry',
      }));
      return;
    }
    if (result.status === 'missing') {
      send(JSON.stringify({
        op: 'error', code: 'no_such_alert', message: 'that alert no longer exists',
      }));
      return;
    }
    send(closeFrame(bareKey));
    await broadcastClose(bareKey);
    return;
  }

  // ---- 3. Confirm immediately, then fan out.
  //
  // The event is durable in the stream at this point but the worker has not folded
  // it yet, so the row would linger for a round trip. The local frame settles the
  // originator now; the worker's own `applied: 3` fan-out arrives moments later and
  // is idempotent (applyAlert deletes a row it already removed).
  send(closeFrame(bareKey));
  await broadcastClose(bareKey);

  log.info('operator close injected as an event', {
    key: bareKey, by: verdict.by, id: closeEvent.id,
  });
}

/**
 * Tell every pod that a condition was closed.
 *
 * Tagged with THIS pod so the subscriber skips the originator, which was already
 * sent a `closeFrame` above — without the tag the originator got the frame twice,
 * which once made a closure badge count one closure twice.
 *
 * A failure is logged, not fatal: the write is durable, so the worst case is that
 * another pod's clients keep the row until they reload.
 */
async function broadcastClose(bareKey) {
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'close',
      origin: POD_NAME,
      key: bareKey,
    }));
  } catch (err) {
    log.error('close broadcast failed after a durable close', { key: bareKey, err: String(err) });
  }
}

/**
 * Permanently delete one or more event records.
 *
 * The only DESTRUCTIVE client operation in this service, and the only one that is
 * not recoverable from anything: the AOF replays the DEL, and nothing else keeps a copy.
 * docs/acknowledge.md §8.2 explains why it exists despite the project's "no data
 * loss" rule, and why it is the one place that rule is knowingly bent.
 *
 * Accepts both the single form `{op:'delete', id}` and the batched form
 * `{op:'delete', ids:[...]}`. A multi-row selection sends ONE frame; the records are
 * read, audited and deleted in batches so N selected rows cost a few round trips
 * instead of 4N.
 */
async function handleDelete(conn, frame, send) {
  const verdict = validateDelete(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  const { ids, by } = verdict;

  let records;
  try {
    records = await reader.readRecords(ids);
  } catch (err) {
    log.error('delete: read failed', { ids: ids.length, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'delete_failed',
      message: 'could not read the events, retry',
    }));
    return;
  }

  if (records.length === 0) {
    // Same behaviour as a single delete of something already gone.
    send(JSON.stringify({
      op: 'error',
      code: 'no_such_event',
      message: 'that event no longer exists',
    }));
    return;
  }

  // ---- audit the deletion FIRST.
  //
  // Before the records are destroyed, because afterwards there is nothing left to
  // describe: the summary, the device and the severity all live only in the hashes
  // about to be removed. Written before the delete so a crash in between leaves a
  // row for an event that still exists (wrong, but harmless and visible) rather than
  // a deletion nobody can prove happened.
  //
  // A failure here ABORTS the delete. Losing the audit trail for an irreversible
  // action is worse than the operator retrying, and the row is the only record that
  // the event ever existed.
  const nowMs = Date.now();
  const auditEntries = records.map((rec) => {
    const id = rec.key;
    const deliveryId = `delete-${id}-${nowMs}`;
    const row = operatorDeleteRow({ ...rec, key: id }, by, nowMs, deliveryId);
    return { deliveryId, row };
  });
  try {
    await historyDb.insertRows(auditEntries.map(({ deliveryId, row }) => ({ ...row, deliveryId })));
  } catch (err) {
    log.error('delete: could not write the history rows, aborting', {
      ids: records.length, err: String(err),
    });
    send(JSON.stringify({
      op: 'error',
      code: 'delete_failed',
      message: 'could not record the delete, retry',
    }));
    return;
  }

  let res;
  try {
    res = await reader.deleteEvents(
      records.map((rec) => ({ key: rec.key, source: rec.source || '' })),
    );
  } catch (err) {
    log.error('delete write failed', { ids: records.length, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'delete_failed',
      message: 'could not delete the event, retry',
    }));
    return;
  }

  const deletedIds = res.deleted;
  if (deletedIds.length === 0) {
    send(JSON.stringify({
      op: 'error',
      code: 'no_such_event',
      message: 'that event no longer exists',
    }));
    return;
  }

  // Loud on purpose: this is the one irreversible action in the system, so it
  // leaves a trace in the gateway log naming who did it and what was destroyed.
  const deletedSet = new Set(deletedIds);
  for (const rec of records) {
    if (!deletedSet.has(rec.key)) continue;
    log.warn('event deleted', {
      id: rec.key, source: rec.source, by, wasSeverity: rec.displaySeverity || rec.severity,
    });
  }

  if (ids.length === 1) {
    send(deletedFrame(deletedIds[0]));
  } else {
    send(deletedFrame(deletedIds));
  }

  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'deleted',
      origin: POD_NAME,
      ...(ids.length === 1 ? { id: deletedIds[0] } : { ids: deletedIds }),
    }));
  } catch (err) {
    log.error('delete broadcast failed after a durable delete', { ids: deletedIds.length, err: String(err) });
  }
}

/**
 * Send the current open-alert set as a `snapshot` frame.
 *
 * Shared by `subscribe` and `resync` so there is exactly one definition of "what
 * the board should contain". Two copies would drift, and the drift would show up
 * as a resync that quietly disagrees with a fresh reload — the hardest kind of
 * bug to notice, because both paths look correct in isolation.
 *
 * An EMPTY result is always sent, not suppressed. The client treats a snapshot as
 * authoritative and replaces its alert map with it, so "nothing is firing" is a
 * meaningful answer that must reach the client; omitting it would leave stale
 * rows that only a browser refresh clears.
 *
 * Returns the number of rows sent.
 */
async function sendSnapshot(sub, send) {
  try {
    // readOpenAlerts already batches its reads: it returns every alert with its
    // event attached, in two round trips. Do NOT loop over the rows calling
    // reader.readEvent() here — that is O(alerts) round trips on every connect
    // and measured ~1.1s for 199 alerts (see the cost note on readOpenAlerts).
    const open = await reader.readOpenAlerts(cfg.alertSnapshotMax);
    const alerts = [];
    for (const a of open) {
      // Only the alerts the client asked about. An unfiltered subscribe means
      // "everything", which is the common case.
      if (matchesAlertSubscription(sub, a)) alerts.push(a);
    }
    send(JSON.stringify({ op: 'snapshot', alerts }));
    return alerts.length;
  } catch (err) {
    // A snapshot failure must not break the live stream: the client still gets
    // live frames, it simply opens with an empty board.
    log.warn('alert snapshot failed', { err: String(err) });
    return -1;
  }
}

/**
 * Re-send the snapshot on the client's existing subscription.
 *
 * Why this exists as its own op rather than "just send subscribe again": every
 * subscribe appends to `conn.subscriptions`, and the gateway caps those
 * (`FW_MAX_SUBSCRIPTIONS`, default 20). A client that resynced periodically
 * would exhaust that budget and then be unable to subscribe at all — and it
 * would also re-run the bounded backfill on every resync, re-sending events the
 * client already has.
 *
 * The client-side race that makes this necessary:
 *
 *   T0  client renders row X              (X is open)
 *   T1  worker retires X, publishes the fan-out frame
 *   T2  the frame is lost — a missed
 *       client->server pong, a dropped
 *       pub/sub message on a reconnect,
 *       a laptop sleep, a tab throttled
 *   T3  client still shows X forever
 *
 * Rebuilding the board from the source of truth is the only fix that does not
 * depend on having received every frame. A browser refresh already does exactly
 * that; a resync makes the refresh unnecessary.
 *
 * No subscription required: a client that has not subscribed has nothing to
 * resync, and `sub` would be undefined. Tolerating it (rather than erroring)
 * keeps the op safe to fire blindly from a timer.
 */
async function handleResync(conn, frame, send) {
  const sub = conn.subscriptions[0] || { sources: [], types: [], since: null };
  const rows = await sendSnapshot(sub, send);
  // Echo the count back so the client can log/settle on the result. `-1` means
  // the read failed and the snapshot the client already has is still its best
  // information — deliberately not an error frame, because the board is intact.
  if (rows >= 0 && frame.ack === true) {
    send(JSON.stringify({ op: 'resynced', alerts: rows }));
  }
}

/**
 * `{"op":"closed"}` — the recently retired alerts, newest closure first.
 *
 * Exists as an `op` rather than a snapshot field because:
 * the window is a query, not part of "what is firing now", and a client that
 * never opens that tab should not pay for it.
 *
 * Read-only and bounded server-side. The response is one `op: closed` frame with
 * the rows; `truncated` tells the client the limit was hit, so the UI can say so
 * instead of silently presenting a partial window as complete.
 *
 * No UI consumes this since the Closed tab was removed. It is kept as the
 * supported read for the retired set — `scripts/verify-close.sh` and any
 * operator tooling can ask what is closed without a SCAN — but nothing on the
 * board depends on it.
 */
async function handleClosedQuery(conn, frame, send) {
  const verdict = validateClosedQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let rows;
  try {
    rows = await reader.readClosedAlerts({ sinceMs: verdict.sinceMs, limit: verdict.limit });
  } catch (err) {
    log.warn('closed alert read failed', { err: String(err) });
    send(JSON.stringify({ op: 'error', code: 'closed_failed', message: 'could not read closed alerts' }));
    return;
  }

  send(JSON.stringify({
    op: 'closed',
    alerts: rows,
    // A full page means "there may be more", which is the honest signal. The
    // alternative — silently returning the newest N — would make a busy week look
    // smaller than it is.
    truncated: rows.length >= verdict.limit,
    sinceMs: verdict.sinceMs,
  }));
}

/**
 * `{"op":"history","range":"24h"}` — every ARRIVAL in a time window.
 *
 * Distinct from `allEvents` in one way that matters: that op reads one member per
 * CONDITION, because a record is updated in place. This reads one member per
 * DELIVERY, which is the only way to answer "how many times did this actually
 * fire", "did we receive it twice", or "what did the source send at 02:14" after
 * the record has been overwritten.
 *
 * Read-only, bounded server-side, and capped at the audit retention — offering a
 * window longer than the TTL would promise rows that cannot exist.
 */
/**
 * `{"op":"columns"}` — the global data-to-columns configuration.
 *
 * Answers with the DEFAULTS MERGED over whatever is stored, so a client never has
 * to know what a default is. An empty hash is a valid answer meaning "all defaults",
 * which is what makes this safe to deploy onto a running system.
 */
async function handleColumnsRead(send) {
  let stored;
  try {
    stored = await configDb.readColumns();
  } catch (err) {
    log.warn('columns read failed', { err: String(err) });
    // The defaults are a complete, correct answer — a board rendered with the
    // built-in column names is the pre-feature behaviour, not a broken one. So this
    // degrades instead of erroring: an operator during an outage needs the table,
    // not a configuration panel.
    send(columnsFrame(mergeColumns({})));
    return;
  }
  send(columnsFrame(mergeColumns(stored)));
}

/**
 * `{"op":"setColumns","columns":{"EVT_Agent":{"label":"Tool","asColumn":true}, …}}`
 * — replace the global configuration.
 *
 * GLOBAL on purpose: a per-user override would let two operators look at the same
 * incident and see different columns, with no way to tell whose view was intended.
 *
 * Broadcasts to everyone after a successful write, so a change is visible on every
 * open board without a reload — the same reason close and ack fan out.
 */
async function handleSetColumns(frame, send) {
  const verdict = validateSetColumns(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  // Merged BEFORE the write, so an entry for a key this frame did not mention keeps
  // its stored value rather than being reset. The picker sends every row it shows,
  // but a hand-written frame (or an older client) must not wipe the rest.
  let next;
  try {
    const stored = await configDb.readColumns();
    next = mergeColumns({ ...stored, ...verdict.columns });
    await configDb.writeColumns(next);
  } catch (err) {
    log.error('columns write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'columns_failed',
      message: 'could not save the configuration, retry',
    }));
    return;
  }

  log.info('column configuration updated', {
    by: verdict.by, keys: Object.keys(verdict.columns),
  });

  // The originator gets the authoritative merged result (so its form re-renders from
  // what was actually stored, not from what it sent), and every other client gets it
  // by broadcast.
  send(columnsFrame(next));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'columns',
      origin: POD_NAME,
      columns: next,
    }));
  } catch (err) {
    // The write is durable; other pods simply keep their old copy until they reload.
    log.error('columns broadcast failed after a durable write', { err: String(err) });
  }
}

/**
 * `{"op":"stormEvents"}` — Event Storm breach records for the board tab.
 *
 * Bounded by the number of recent breaching (device, event key) pairs; only those
 * pairs have a `storm:rec:*` record. The configured limit/window are carried on
 * each row as recorded at breach time, so the tab shows what the ingress actually
 * enforced.
 */
async function handleStormEventsQuery(send) {
  let events;
  try {
    events = await reader.readStormEvents();
  } catch (err) {
    log.warn('storm events read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error', code: 'storm_events_failed', message: 'could not read storm events',
    }));
    return;
  }
  let config = STORM_DEFAULTS;
  try {
    config = await configDb.readStormConfig();
  } catch (err) {
    log.warn('storm config read failed; using defaults', { err: String(err) });
  }
  send(JSON.stringify({
    op: 'stormEvents',
    events,
    defaults: config,
  }));
}

async function handleStormConfigRead(send) {
  try {
    send(stormConfigFrame(await configDb.readStormConfig()));
  } catch (err) {
    log.warn('storm config read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'storm_config_read_failed',
      message: 'could not read the Event Storm configuration',
    }));
  }
}

async function handleSetStormConfig(frame, send) {
  const verdict = validateSetStormConfig(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  try {
    await configDb.writeStormConfig(verdict.config);
  } catch (err) {
    log.error('storm config write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'storm_config_failed',
      message: 'could not save the Event Storm configuration, retry',
    }));
    return;
  }
  log.info('storm configuration updated', { by: verdict.by, config: verdict.config });
  send(stormConfigFrame(verdict.config));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'stormConfig',
      origin: POD_NAME,
      config: verdict.config,
    }));
  } catch (err) {
    log.error('storm config broadcast failed after a durable write', { err: String(err) });
  }
}

/**
 * `{"op":"dismissStorm","hash"|"hashes":[…]}` — remove Event Storm breach
 * record(s) from the board (and clear their active window counter).
 */
async function handleDismissStorm(frame, send) {
  const verdict = validateStormDismiss(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  let deleted;
  try {
    deleted = await reader.dismissStormEvents(verdict.hashes);
  } catch (err) {
    log.error('storm dismiss failed', { hashes: verdict.hashes.length, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'storm_dismiss_failed',
      message: 'could not dismiss the breach, retry',
    }));
    return;
  }
  if (deleted.length === 0) {
    send(JSON.stringify({
      op: 'error',
      code: 'no_such_breach',
      message: 'that breach record no longer exists',
    }));
    return;
  }
  log.info('storm breach dismissed', { hashes: deleted });
  send(stormDismissedFrame(deleted));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'stormDismissed',
      origin: POD_NAME,
      hashes: deleted,
    }));
  } catch (err) {
    log.error('storm dismiss broadcast failed after a durable delete', { err: String(err) });
  }
}

/**
 * `{"op":"severityColors"}` — the global severity palette.
 *
 * Answers with the DEFAULTS MERGED over whatever is stored, so a client never has
 * to know what a default is. An empty hash is a valid answer meaning "all defaults".
 */
async function handleSeverityColorsRead(send) {
  let stored;
  try {
    stored = await configDb.readSeverityColors();
  } catch (err) {
    log.warn('severity-colors read failed', { err: String(err) });
    send(severityColorsFrame(mergeSeverityColors({})));
    return;
  }
  send(severityColorsFrame(mergeSeverityColors(stored)));
}

/**
 * `{"op":"setSeverityColors","colors":{"CRITICAL":{"color":"#ff0000"}, …}}`
 * — replace the global severity palette. Broadcast like the other configuration.
 */
async function handleSetSeverityColors(frame, send) {
  const verdict = validateSetSeverityColors(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let next;
  try {
    const stored = await configDb.readSeverityColors();
    next = mergeSeverityColors({ ...stored, ...verdict.colors });
    await configDb.writeSeverityColors(next);
  } catch (err) {
    log.error('severity-colors write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'severity_colors_failed',
      message: 'could not save the severity colours, retry',
    }));
    return;
  }

  log.info('severity colours updated', {
    by: verdict.by, keys: Object.keys(verdict.colors),
  });

  send(severityColorsFrame(next));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'severityColors',
      origin: POD_NAME,
      colors: next,
    }));
  } catch (err) {
    log.error('severity-colors broadcast failed after a durable write', { err: String(err) });
  }
}

async function handleEventTtlRead(send) {
  try {
    send(eventTtlFrame(await configDb.readEventTtlDays()));
  } catch (err) {
    log.warn('event TTL read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'event_ttl_read_failed',
      message: 'could not read the event retention setting',
    }));
  }
}

async function handleSetEventTtl(frame, send) {
  const verdict = validateSetEventTtl(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  try {
    await configDb.writeEventTtlDays(verdict.days);
  } catch (err) {
    log.error('event TTL write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'event_ttl_failed',
      message: 'could not save the event retention setting, retry',
    }));
    return;
  }

  retention.alertTtlMs = verdict.days * 86400 * 1000;
  retention.journalTtlMs = retention.alertTtlMs;
  log.info('event TTL updated', { by: verdict.by, days: verdict.days });
  send(eventTtlFrame(verdict.days));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'eventTtl',
      origin: POD_NAME,
      days: verdict.days,
    }));
  } catch (err) {
    log.error('event TTL broadcast failed after a durable write', { err: String(err) });
  }
}

async function handleHistoryRetentionRead(send) {
  try {
    send(historyRetentionFrame(await configDb.readHistoryRetentionDays()));
  } catch (err) {
    log.warn('history retention read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'history_retention_read_failed',
      message: 'could not read the history retention setting',
    }));
  }
}

async function handleHistoryMaxBytesRead(send) {
  try {
    send(historyMaxBytesFrame(await configDb.readHistoryMaxBytes()));
  } catch (err) {
    log.warn('history max bytes read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'history_max_bytes_read_failed',
      message: 'could not read the history capacity setting',
    }));
  }
}

async function handleSetHistoryMaxBytes(frame, send) {
  const verdict = validateSetHistoryMaxBytes(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  try {
    await configDb.writeHistoryMaxBytes(verdict.bytes);
  } catch (err) {
    log.error('history max bytes write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'history_max_bytes_failed',
      message: 'could not save the history capacity setting, retry',
    }));
    return;
  }
  log.info('history max bytes updated', { by: verdict.by, bytes: verdict.bytes });
  send(historyMaxBytesFrame(verdict.bytes));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'historyMaxBytes',
      origin: POD_NAME,
      bytes: verdict.bytes,
    }));
  } catch (err) {
    log.error('history max bytes broadcast failed after a durable write', { err: String(err) });
  }
}

async function handleJournalConfigRead(send) {
  try {
    send(journalConfigFrame(await configDb.readJournalMaxEntries()));
  } catch (err) {
    log.warn('journal config read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'journal_config_read_failed',
      message: 'could not read the journal configuration',
    }));
  }
}

async function handleSetJournalConfig(frame, send) {
  const verdict = validateSetJournalConfig(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  try {
    await configDb.writeJournalMaxEntries(verdict.maxEntries);
  } catch (err) {
    log.error('journal config write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'journal_config_failed',
      message: 'could not save the journal configuration, retry',
    }));
    return;
  }
  retention.journalMaxEntries = verdict.maxEntries;
  log.info('journal configuration updated', { by: verdict.by, maxEntries: verdict.maxEntries });
  send(journalConfigFrame(verdict.maxEntries));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'journalConfig',
      origin: POD_NAME,
      maxEntries: verdict.maxEntries,
    }));
  } catch (err) {
    log.error('journal config broadcast failed after a durable write', { err: String(err) });
  }
}

async function refreshRetention() {
  try {
    const [days, journalMaxEntries] = await Promise.all([
      configDb.readEventTtlDays(),
      configDb.readJournalMaxEntries(),
    ]);
    const ttlMs = days * 86400 * 1000;
    if (retention.alertTtlMs !== ttlMs || retention.journalTtlMs !== ttlMs) {
      retention.alertTtlMs = ttlMs;
      retention.journalTtlMs = ttlMs;
      log.info('event retention applied to gateway', { days });
    }
    if (retention.journalMaxEntries !== journalMaxEntries) {
      retention.journalMaxEntries = journalMaxEntries;
      log.info('journal max entries applied', { maxEntries: journalMaxEntries });
    }
  } catch (err) {
    log.warn('retention setting read failed; keeping current values', { err: String(err) });
  }
}

async function handleSetHistoryRetention(frame, send) {
  const verdict = validateSetHistoryRetention(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  try {
    await configDb.writeHistoryRetentionDays(verdict.days);
  } catch (err) {
    log.error('history retention write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'history_retention_failed',
      message: 'could not save the history retention setting, retry',
    }));
    return;
  }
  log.info('history retention updated', { by: verdict.by, days: verdict.days });
  send(historyRetentionFrame(verdict.days));
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'historyRetention',
      origin: POD_NAME,
      days: verdict.days,
    }));
  } catch (err) {
    log.error('history retention broadcast failed after a durable write', { err: String(err) });
  }
}

/**
 * `{"op":"ingestSchema"}` — the live ingest contract and the identifier selection.
 *
 * Answers `source: 'file'` with `schema: null` when nothing is stored. That is a
 * complete answer, not a failure: the client carries its own copy of
 * `schemas/event-ingest.schema.json` (it needs it to render the form before the
 * first reply anyway) and the ingress is running that same document. The gateway
 * does not ship `schemas/`, so it cannot invent the default here.
 */
async function handleIngestSchemaRead(send) {
  let stored;
  try {
    stored = await configDb.readIngestSchema();
  } catch (err) {
    log.warn('ingest-schema read failed', { err: String(err) });
    send(ingestSchemaFrame({ schema: null, identifierKeys: [], source: 'file', version: 'file' }));
    return;
  }
  if (!stored || !stored.schema) {
    send(ingestSchemaFrame({ schema: null, identifierKeys: [], source: 'file', version: 'file' }));
    return;
  }
  send(ingestSchemaFrame({
    schema: stored.schema,
    identifierKeys: stored.identifierKeys,
    source: 'postgres',
    version: 'stored',
  }));
}

/**
 * `{"op":"setIngestSchema","schema":{…},"identifierKeys":["EVT_Device", …]}` —
 * replace the live contract.
 *
 * Both halves are validated together and rejected together. A schema saved without
 * its selection, or a selection naming a key the new schema dropped, would leave the
 * ingress hashing fields that no longer exist — the same hash for every event, which
 * collapses the whole fleet onto one record. That is the failure this validation
 * exists to make impossible, so a partial save is refused rather than merged.
 */
async function handleSetIngestSchema(frame, send) {
  const verdict = validateSetIngestSchema(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  try {
    await configDb.writeIngestSchema({
      schema: verdict.schema,
      identifierKeys: verdict.identifierKeys,
    });
  } catch (err) {
    log.error('ingest-schema write failed', { by: verdict.by, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'ingest_schema_failed',
      message: 'could not save the ingest schema, retry',
    }));
    return;
  }

  log.info('ingest contract updated', {
    by: verdict.by,
    fields: Object.keys(verdict.schema.properties).length,
    extra: Object.keys(verdict.schema.properties).filter((k) => !CORE_KEYS.includes(k)).join(',') || '-',
    identifierKeys: verdict.identifierKeys.join(',') || '-',
  });

  // The originator gets the authoritative stored document, so its form re-renders
  // from what was saved rather than from what it sent — the same rule as setColumns.
  send(ingestSchemaFrame({
    schema: verdict.schema,
    identifierKeys: verdict.identifierKeys,
    source: 'postgres',
    version: 'stored',
  }));

  // Everybody else gets it too: two operators editing the same contract must not
  // end up looking at different documents.
  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'ingestSchema',
      origin: POD_NAME,
      schema: verdict.schema,
      identifierKeys: verdict.identifierKeys,
    }));
  } catch (err) {
    // The write is durable; the ingress picks it up on its next poll either way.
    // Other PODS' clients keep their old copy until they reload.
    log.error('ingest-schema broadcast failed after a durable write', { err: String(err) });
  }
}

async function handleHistoryQuery(conn, frame, send) {  const verdict = validateHistoryQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let rows;
  let total;
  try {
    const res = await historyDb.readHistory({
      sinceMs: verdict.sinceMs,
      untilMs: verdict.untilMs,
      limit: verdict.limit,
      key: verdict.key,
      severity: verdict.severity,
    });
    rows = res.rows;
    total = res.total;
  } catch (err) {
    log.warn('history read failed', { err: String(err) });
    send(JSON.stringify({ op: 'error', code: 'history_failed', message: 'could not read history' }));
    return;
  }

  send(JSON.stringify({
    op: 'history',
    events: rows,
    range: verdict.range,
    customRange: verdict.customRange,
    // How many arrivals the WINDOW holds, which is not how many this reply
    // carries. The badge needs the former, or it reports "rows I happened to
    // fetch" — 0 before the tab is opened.
    total,
    key: verdict.key,
    truncated: rows.length >= verdict.limit,
    sinceMs: verdict.sinceMs,
    untilMs: verdict.untilMs,
  }));
}

/**
 * `{"op":"report","range":"24h"}` — aggregated report from the history database.
 *
 * Same date-range contract as `op: history`: presets plus explicit
 * `sinceMs`/`untilMs` from the picker. The aggregate is computed in PostgreSQL
 * from `history_events`, so the report describes every delivery in the window
 * rather than only a fetched page of History rows.
 */
async function handleReportQuery(conn, frame, send) {
  const verdict = validateReportQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let report;
  try {
    report = await historyDb.readReport({
      sinceMs: verdict.sinceMs,
      untilMs: verdict.untilMs,
      bucketMs: selectVolumeBucketMs(verdict.sinceMs, verdict.untilMs),
    });
  } catch (err) {
    log.warn('report read failed', { err: String(err) });
    send(JSON.stringify({ op: 'error', code: 'report_failed', message: 'could not build the report' }));
    return;
  }

  send(reportFrame(report, verdict));
}

/**
 * `{"op":"allEvents","range":"24h"}` — every event in a time window, newest
 * first, regardless of correlation.
 *
 * Distinct from `resync`/`subscribe`: those are about open alerts, this is the raw
 * event log. Distinct from the live tail, which is a bounded in-memory buffer that
 * dies on reload — this reads the worker's global timeline, so it survives a
 * refresh and reaches the full 7-day retention.
 *
 * The window is applied SERVER-side, so a 1-hour request is cheaper than a 7-day
 * one rather than the server building everything and the client filtering it.
 */
async function handleAllEventsQuery(conn, frame, send) {
  const verdict = validateAllEventsQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let events;
  let total;
  try {
    const res = await reader.readAllEvents({
      sinceMs: verdict.sinceMs,
      untilMs: verdict.untilMs,
      limit: verdict.limit,
    });
    events = res.events;
    total = res.total;
  } catch (err) {
    log.warn('all-events read failed', { err: String(err) });
    send(JSON.stringify({ op: 'error', code: 'all_events_failed', message: 'could not read events' }));
    return;
  }

  send(JSON.stringify({
    op: 'allEvents',
    events,
    range: verdict.range,
    // How many events the WINDOW holds, which is not the same as how many this
    // reply carries. The client's badge needs the former: otherwise it reports just
    // what it has happened to fetch, which is 0 before the tab is ever opened and
    // stays at the page size once it is.
    total,
    // A full page means "there may be older events inside this same window". The
    // client shows that as a notice rather than implying the range is empty.
    truncated: events.length >= verdict.limit,
    sinceMs: verdict.sinceMs,
    untilMs: verdict.untilMs,
  }));
}

/**
 * `{"op":"journal","key":"<32-hex>","text":"…"}` — append one operator note.
 *
 * The only append in the system. Everything else the gateway writes (ack, close)
 * is a single-field overwrite of state that has exactly one correct value; a journal
 * is a LOG, where the earlier entries are the value. So this uses RPUSH and never a
 * SET, and two operators annotating the same incident both keep their text.
 *
 * The note is stored in Valkey, which is AOF-persisted on every pod and
 * replicated; there is no second copy.
 */
async function handleJournalAppend(conn, frame, send) {
  const verdict = validateJournalAppend(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  const entry = {
    id: verdict.id,
    by: verdict.by,
    at: Date.now(),
    text: verdict.text,
  };

  let result;
  try {
    result = await reader.appendJournal(
      verdict.key,
      entry,
      retention.journalTtlMs,
      retention.journalMaxEntries,
    );
  } catch (err) {
    log.warn('journal append failed', { key: verdict.key, err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'journal_failed',
      message: 'could not save the note, retry',
    }));
    return;
  }

  // Echo to the writer, then fan out to everyone else. The echo carries the entry
  // (with the server-assigned id and timestamp) so this client can render it
  // immediately; `shouldFanOut` is what stops the round trip from delivering it a
  // second time.
  send(journalEntryFrame(verdict.key, entry));

  if (result.truncated) {
    send(JSON.stringify({
      op: 'error',
      code: 'journal_truncated',
      message: `this incident keeps the newest ${retention.journalMaxEntries} notes; older ones were dropped`,
    }));
  }

  try {
    await reader.publish(cfg.channelAlerts, JSON.stringify({
      kind: 'journal',
      key: verdict.key,
      entry,
      origin: POD_NAME,
    }));
  } catch (err) {
    // The note is stored. Another pod's clients will pick it up on their next read,
    // so this is a delay rather than a loss.
    log.warn('journal broadcast failed after a successful write', {
      key: verdict.key, id: entry.id, err: String(err),
    });
  }
}

/**
 * `{"op":"journals","keys":["<32-hex>",…]}` — bulk read of recent notes.
 *
 * Bulk rather than one-key-per-frame for the same reason `op: alerts` is bulk: an
 * operator opening the journal on a table of alerts should not cause one round trip
 * per row. Bounded by `MAX_JOURNAL_QUERY_KEYS`, so one frame cannot ask a pod to do
 * unbounded work (websocket-server.md §4).
 *
 * Every requested key comes back with an entry, even when empty, so a client can
 * distinguish "read it, there is nothing" from "no answer".
 */
async function handleJournalQuery(conn, frame, send) {
  const verdict = validateJournalQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }
  if (verdict.keys.length === 0) {
    send(journalListFrame([]));
    return;
  }

  let journals;
  try {
    journals = await reader.readJournals(verdict.keys, verdict.limit);
  } catch (err) {
    log.warn('journal read failed', { err: String(err) });
    send(JSON.stringify({
      op: 'error',
      code: 'journal_read_failed',
      message: 'could not read the journal',
    }));
    return;
  }

  send(journalListFrame(journals));
}

async function handleAlertQuery(conn, frame, send) {
  const verdict = validateAlertQuery(frame);
  if (!verdict.ok) {
    send(JSON.stringify({ op: 'error', code: verdict.code, message: verdict.message }));
    return;
  }

  let hashes;
  try {
    hashes = await reader.readAcks(verdict.keys);
  } catch (err) {
    log.warn('ack state read failed', { err: String(err) });
    send(JSON.stringify({ op: 'error', code: 'alerts_failed', message: 'could not read ack state' }));
    return;
  }

  const out = [];
  verdict.keys.forEach((key, i) => {
    const ack = normaliseAck(hashes[i]);
    if (ack) out.push({ key, ack });
  });
  send(JSON.stringify({ op: 'alerts', alerts: out }));
}

function handleEventMessage(raw) {
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    log.warn('unparseable pub/sub frame', { err: String(err) });
    return;
  }

  const { event, applied } = parsed;
  if (!event || !event.id) return;

  // De-dup on id, but ONLY for identical frames.
  //
  // Two different situations both carry the same event id and they must not be
  // conflated:
  //
  //   1. A redelivery — the stream redelivered the same entry, so the worker
  //      published the same frame twice. Re-sending it would double-render.
  //   2. A REPEAT — the same event content sent again later. The worker absorbed
  //      it (no new record) and republished it with a FRESH `brokerTs` so the
  //      live tail shows the arrival. Suppressing that by id hid every repeat
  //      after the first, which is why a tail of `send-same-event.mjs` runs
  //      showed one row.
  //
  // The key includes brokerTs and `applied`, so a redelivery (identical frame) is
  // still dropped while a distinct arrival is shown. The client de-duplicates on
  // id alone for the ROW list, so the row list is unaffected either way.
  //
  // `deliveryId` is preferred over `brokerTs` when both frames carry it: it is the
  // stream entry id, which is unique per delivery, while a millisecond timestamp
  // cannot separate two arrivals inside one millisecond.
  const delivery = event.deliveryId ?? event.brokerTs ?? '';
  const frameKey = `${event.id}|${delivery}|${applied ?? ''}`;
  if (!recent.add(frameKey)) return;

  const frame = eventFrame(event, applied);
  for (const ws of wss.clients) {
    if (ws.readyState !== ws.OPEN) continue;
    // Each socket has its own subscriptions; we cannot reach `conn` from here,
    // so subscriptions are stored on the ws object instead.
    const subs = ws.__subscriptions;
    if (!subs || subs.length === 0) continue;
    if (!subs.some((s) => matchesSubscription(s, event))) continue;
    if (ws.__send) ws.__send(frame);
  }
}

/**
 * Handle a fan-out message on the alerts channel.
 *
 * Async because an `occurrence` needs one Redis read to attach the alert's
 * current row: the worker discarded the duplicate's copy, so the frame has no
 * event and a client that never saw the original has nothing to render.
 *
 * Every rejection is caught by the caller, so a slow or failing read can never
 * break the subscriber loop for every other client on the pod.
 */
async function handleAlertMessage(raw) {
  let parsed;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return;
  }
  if (!parsed) return;

  // A deleted event fans out by id(s), so every client can drop the same record
  // regardless of which pod handled the delete. It carries no `key`, so it must be
  // handled before the `key` guard below.
  if (parsed.kind === 'deleted') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = deletedFrame(parsed.ids ?? parsed.id);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // A dismissed storm breach carries no `key`, so it is handled before the key guard.
  if (parsed.kind === 'stormDismissed') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = stormDismissedFrame(parsed.hashes || []);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (!parsed.key
    && !['columns', 'severityColors', 'eventTtl', 'historyRetention', 'historyMaxBytes',
         'journalConfig', 'ingestSchema', 'stormConfig'].includes(parsed.kind)) return;

  // An ack change is broadcast as its own frame, so every pod's clients see the
  // new state without a re-read (docs/acknowledge.md §5).
  if (parsed.kind === 'ack') {
    // Skip our own broadcast: this pod already sent `ackFrame` to the client that
    // made the request, so re-delivering it here would double-send.
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = ackFrame(parsed.key, parsed.ack);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // A column-configuration change. Broadcast-only: the writing pod already answered
  // the originating client with the merged result, so it skips its own echo for the
  // same reason ack and close do.
  if (parsed.kind === 'columns') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = columnsFrame(parsed.columns || {});
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // A severity-colour change. Broadcast-only, like columns: the writing pod
  // already answered the originating client with the merged palette.
  if (parsed.kind === 'severityColors') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = severityColorsFrame(parsed.colors || {});
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (parsed.kind === 'stormConfig') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = stormConfigFrame(parsed.config || {});
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (parsed.kind === 'eventTtl') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    if (Number.isSafeInteger(parsed.days) && parsed.days > 0) {
      retention.alertTtlMs = parsed.days * 86400 * 1000;
      retention.journalTtlMs = retention.alertTtlMs;
    }
    const frame = eventTtlFrame(parsed.days);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (parsed.kind === 'historyRetention') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = historyRetentionFrame(parsed.days);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (parsed.kind === 'historyMaxBytes') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = historyMaxBytesFrame(parsed.bytes);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  if (parsed.kind === 'journalConfig') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = journalConfigFrame(parsed.maxEntries);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // An ingest-contract change. Same echo guard: the writing pod already answered the
  // originating client with the stored document.
  if (parsed.kind === 'ingestSchema') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = ingestSchemaFrame({
      schema: parsed.schema ?? null,
      identifierKeys: parsed.identifierKeys || [],
      source: 'postgres',
      version: 'stored',
    });
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // An operator close travels on the same channel and fans out as applied: 3,
  // so clients retire the row through the path they already have.
  if (parsed.kind === 'close') {
    // The publishing pod has already confirmed this close directly to the client
    // that requested it, so it must not deliver its own broadcast as well — that
    // double delivery is what made one closure read as two. Every OTHER pod still
    // fans it out, which is the point of broadcasting.
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = closeFrame(parsed.key);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // A new journal note. Same echo guard as ack and close: the pod that accepted the
  // append already sent the entry to the client that wrote it, so delivering its own
  // broadcast again would show the note twice. A duplicated note is worse than a
  // duplicated ack — an ack is idempotent state, a note is a row in a log.
  if (parsed.kind === 'journal') {
    if (!shouldFanOut(parsed, POD_NAME)) return;
    const frame = journalEntryFrame(parsed.key, parsed.entry);
    for (const ws of wss.clients) {
      if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
    }
    return;
  }

  // A CONTENT duplicate: the original record absorbed a repeat, so its count and
  // last_seen moved but no new event exists. Fan out the rollup only — there is no
  // event to show in the tail, which is the point (the copy was discarded).
  //
  // The row is attached anyway, read fresh from the alert hash. A client that has
  // never seen this key has no other way to learn it exists: the frame carries no
  // event, so `applyAlert` would have nothing to build a row from. That is exactly
  // the case after a CLEAR followed by a repeat — the alert reopens, the copy is
  // absorbed, and the only notice is this eventless frame, so the row never
  // appeared until the next snapshot (i.e. a browser refresh).
  //
  // Cost is one hash read plus one event read, and only on an absorbed duplicate.
  // If the alert is not open (already retired, or the read failed) the bare frame
  // is still sent: a client that already has the row still moves its count, and a
  // client without it simply stays as it was rather than inventing a row.
  // Every remaining alert message is the plain `{key, applied, brokerTs}` frame
  // the worker publishes for an occurrence or a retirement.
  //
  // There used to be a separate `kind: 'occurrence'` branch above this, from when
  // the worker tagged its duplicate fan-out. Nothing publishes that shape any more,
  // so it was dead code that ALSO read the row a second time. One path now serves
  // every non-typed alert message.
  //
  // `brokerTs` MUST be forwarded. The client pairs this frame with the `op: event`
  // frame for the SAME delivery and folds it once; dropping the timestamp here made
  // that impossible, so one arrival was counted twice and Count ran at double the
  // true number — three arrivals showed six.
  //
  // The row is read fresh so a client that has never seen this key can still render
  // it: the frame carries no event of its own.
  let row = null;
  try {
    row = await reader.readAlert(parsed.key);
  } catch (err) {
    log.warn('alert row read failed; sending bare frame', {
      key: parsed.key, err: String(err),
    });
  }
  const frame = alertFrame(parsed.key, parsed.applied, row, parsed.brokerTs, parsed.deliveryId);
  for (const ws of wss.clients) {
    if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
  }
}

// ------------------------------------------------------------------ db health
//
// Probes Dragonfly and pushes the result to clients when it CHANGES.
//
// Why the gateway probes rather than each client: one PING per pod per interval
// instead of one per browser tab, and it is the only way to show a TRANSITION —
// a client that is merely connected has no idea whether the gateway's reads are
// working.
//
// Why push on change rather than every probe: an unchanged status is not worth a
// frame to every socket every 10 seconds. The initial value arrives in `hello`.
setInterval(async () => {
  const ok = await reader.ping();
  const next = foldDbProbe(
    { up: dbUp, fails: dbFails }, ok, cfg.dbFailThreshold, Date.now(),
  );

  dbFails = next.fails;
  dbCheckedAt = next.checkedAt;

  if (!ok) {
    // Log every failure: a database the gateway cannot reach is never routine.
    // The threshold only decides when to TELL CLIENTS, not when to log.
    log.warn('dragonfly ping failed', {
      consecutive: dbFails, threshold: cfg.dbFailThreshold,
    });
  }

  if (!next.changed) return;

  dbUp = next.up;
  if (dbUp) {
    log.info('dragonfly reachable again');
  } else {
    log.error('dragonfly reported DOWN to clients', { failures: dbFails });
  }
  broadcastDbState();
}, cfg.dbProbeMs).unref();

// ----------------------------------------------------------------- storm summary
//
// Push the Event Storm breach count to every client so the tab's badge updates
// without selecting the tab. A storm is reported by the ingress into Valkey
// (`storm:rec:*`), not through the gateway, so a periodic read is the only way the
// board learns about it. Only sent when the count (or newest breach time) changes.
let stormSummary = { count: 0, latest: 0 };
setInterval(async () => {
  let events;
  try {
    events = await reader.readStormEvents();
  } catch {
    return;
  }
  const latest = events.reduce((m, e) => Math.max(m, e.lastBreachAt || 0), 0);
  if (events.length === stormSummary.count && latest === stormSummary.latest) return;
  stormSummary = { count: events.length, latest };
  // Include the bounded breach snapshot with the summary. The tab already holds
  // the count for its badge, but an operator watching the Event Storm tab needs
  // the rows to appear without clicking Refresh or leaving/re-entering the tab.
  const frame = JSON.stringify({ op: 'stormSummary', count: events.length, latest, events });
  for (const ws of wss.clients) {
    if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
  }
}, cfg.stormProbeMs).unref();

/** Fan out the current database state to every connected client. */
function broadcastDbState() {
  const frame = JSON.stringify({ op: 'db', up: dbUp, checkedAt: dbCheckedAt });
  for (const ws of wss.clients) {
    if (ws.readyState === ws.OPEN && ws.__send) ws.__send(frame);
  }
}

// ---------------------------------------------------------------------- heartbeat
//
// One flag per socket: `ws.__awaitingPong`. Set here, cleared by either pong path
// (protocol-level and the `{"op":"pong"}` JSON frame). A socket that fails to clear
// it within `FW_PONG_TIMEOUT_MS` is terminated.
//
// The log line is `warn`, not `debug`. This condition means a client is about to be
// disconnected, and at `debug` — the default level is `info` — a heartbeat bug that
// killed every connection every 15 seconds produced NO log output at all. An
// operation that drops connections must be visible without raising the log level.
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.readyState !== ws.OPEN) continue;

    if (ws.__awaitingPong) {
      log.warn('closing unresponsive socket', { awaitingFor: cfg.pongTimeoutMs });
      ws.terminate();
      continue;
    }

    ws.__awaitingPong = true;
    ws.ping();
    setTimeout(() => {
      if (ws.readyState === ws.OPEN && ws.__awaitingPong) {
        log.warn('no pong before timeout, terminating', { timeoutMs: cfg.pongTimeoutMs });
        ws.terminate();
      }
    }, cfg.pongTimeoutMs).unref();
  }
}, cfg.heartbeatMs).unref();

// --------------------------------------------------------------------- startup
async function main() {
  log.info('ws-gateway starting', {
    port: cfg.port,
    master: cfg.masterName,
    sentinels: cfg.sentinels.length,
    maxConns: cfg.maxConns,
  });

  try {
    await configDb.ensureSchema();
    await configDb.migrateLegacy(reader);
  } catch (err) {
    log.warn('configuration database unavailable; continuing with defaults', { err: String(err) });
  }

  await refreshRetention();
  setInterval(() => { refreshRetention(); }, 5000).unref();

  httpServer.listen(cfg.port, '0.0.0.0', () => {
    log.info('http+ws listening', { port: cfg.port });
  });

  const connectLoop = async () => {
    while (true) {
      try {
        // Both channels on one pub/sub connection, attached in one call. A
        // second subscribe() after the first would race: if the subscriber died
        // between the two, the alerts listener would be registered on a socket
        // that is already gone and the loop would believe it was subscribed.
        await reader.subscribeChannels({
          [cfg.channelEvents]: handleEventMessage,
          // The alerts handler is async (an occurrence reads the alert's row).
          // The rejection must be handled here: an unhandled rejection inside
          // an event emitter would take the process down and drop every client
          // on this pod.
          [cfg.channelAlerts]: (msg) => {
            handleAlertMessage(msg).catch((err) => {
              log.error('alert message handling failed', { err: String(err) });
            });
          },
        });
        ready = true;
        log.info('subscribed to channels', { events: cfg.channelEvents, alerts: cfg.channelAlerts });
        // Stay here until the subscriber dies.
        await new Promise((resolve) => {
          const check = setInterval(async () => {
            if (!(await reader.isSubscribed())) {
              clearInterval(check);
              resolve();
            }
          }, 2000);
        });
        ready = false;
        log.warn('subscriber lost, reconnecting');
      } catch (err) {
        ready = false;
        log.error('subscribe failed, retrying in 3s', { err: String(err) });
        await new Promise((r) => setTimeout(r, 3000));
      }
    }
  };
  connectLoop();
}

async function shutdown(signal) {
  log.info('shutting down', { signal });
  for (const ws of wss.clients) {
    try {
      ws.send(JSON.stringify({ op: 'shutdown' }));
      ws.close(1001, 'shutting down');
    } catch { /* ignore */ }
  }
  await reader.quit();
  await historyDb.close();
  await configDb.close();
  httpServer.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 8000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (e) => log.error('unhandled rejection', { err: String(e) }));
process.on('uncaughtException', (e) => {
  log.error('uncaught exception', { err: String(e), stack: e?.stack });
  process.exit(1);
});

main().catch((e) => {
  log.error('fatal startup error', { err: String(e), stack: e?.stack });
  process.exit(1);
});
