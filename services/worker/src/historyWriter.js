/**
 * history-writer — drains the Valkey history hand-off stream into PostgreSQL.
 * Runs as a sidecar in the worker pod so ingest workers never wait on PG.
 */
import http from 'node:http';
import { loadConfig } from './config.js';
import { createLogger } from './log.js';
import { ValkeyClient } from './valkey.js';
import { StreamConsumer } from './stream.js';
import { HistoryDb } from './historyDb.js';

const cfg = loadConfig();
const log = createLogger(cfg.logLevel);

const valkey = new ValkeyClient(cfg, log);
const streamConn = new ValkeyClient(cfg, log);
const writerCfg = {
  ...cfg,
  streamKey: cfg.historyStreamKey,
  streamGroup: cfg.historyStreamGroup,
  streamDlqKey: cfg.historyStreamDlqKey,
  consumerName: `history-${cfg.consumerName}`,
  streamBatch: cfg.historyWriterBatch,
  streamBlockMs: cfg.historyWriterBlockMs,
  claimIdleMs: cfg.historyWriterClaimIdleMs,
  claimIntervalMs: cfg.historyWriterClaimIntervalMs,
};
const consumer = new StreamConsumer(writerCfg, streamConn, valkey, log);
const db = new HistoryDb(cfg, log);

let draining = false;
let ready = false;
let lastWriteOk = false;
let inflight = 0;
let lastCapacityCheck = 0;

const server = http.createServer((req, res) => {
  if (req.url === '/livez') {
    res.writeHead(200, { 'content-type': 'text/plain' }).end('ok\n');
    return;
  }
  if (req.url === '/healthz') {
    const ok = ready && lastWriteOk && !draining;
    res.writeHead(ok ? 200 : 503, { 'content-type': 'text/plain' })
      .end(`${ok ? 'ready' : 'not ready'} inflight=${inflight}\n`);
    return;
  }
  if (req.url === '/metrics') {
    res.writeHead(200, { 'content-type': 'text/plain' }).end(
      `# TYPE fw_history_writer_inflight gauge\nfw_history_writer_inflight ${inflight}\n`
      + `# TYPE fw_history_writer_write_ok gauge\nfw_history_writer_write_ok ${lastWriteOk ? 1 : 0}\n`,
    );
    return;
  }
  res.writeHead(404).end();
});

function parseEntry(entry) {
  const deliveryId = entry.fields.deliveryId;
  if (typeof deliveryId !== 'string' || deliveryId === '') throw new Error('missing deliveryId');
  let row;
  try {
    row = JSON.parse(entry.fields.row);
  } catch {
    throw new Error('row is not valid JSON');
  }
  if (!row || typeof row !== 'object' || Array.isArray(row)) throw new Error('row is not an object');
  return { ...row, deliveryId };
}

async function processBatch(entries) {
  inflight += 1;
  try {
    const good = [];
    const goodIds = [];
    for (const entry of entries) {
      try {
        good.push(parseEntry(entry));
        goodIds.push(entry.id);
      } catch (err) {
        try {
          await consumer.deadLetter(entry, err.message);
        } catch (dlqErr) {
          log.error('history dead-letter failed, will retry', { entry: entry.id, err: String(dlqErr) });
          return { retry: true };
        }
      }
    }
    if (good.length > 0) {
      try {
        await db.insertRows(good);
        lastWriteOk = true;
      } catch (err) {
        lastWriteOk = false;
        log.error('history batch insert failed, will retry', { count: good.length, err: String(err) });
        return { retry: true };
      }
      const now = Date.now();
      if (now - lastCapacityCheck >= cfg.historyCapacityCheckMs) {
        lastCapacityCheck = now;
        try {
          const maxBytes = await db.readHistoryMaxBytes();
          await db.enforceCapacity(maxBytes);
        } catch (err) {
          log.warn('history capacity check failed', { err: String(err) });
        }
      }
      try {
        await consumer.ackDelete(goodIds);
      } catch (err) {
        log.warn('history XACK/XDEL failed, entries will be redelivered', {
          count: goodIds.length, err: String(err),
        });
        return { retry: true };
      }
    }
    return { retry: false };
  } finally {
    inflight -= 1;
  }
}

async function consumeLoop() {
  let pendingDueAt = 0;
  let claimDueAt = 0;
  while (!draining) {
    try {
      if (!consumer.isReady()) await consumer.ensureGroup();
      await db.ensureSchema();
      ready = true;
      // Readiness is also the health of the PostgreSQL connection. A writer
      // that has never seen a row must still report ready once the schema is
      // reachable, otherwise an idle history stream leaves the pod NotReady
      // forever (and blocks every worker rollout that carries this sidecar).
      lastWriteOk = true;
      const now = Date.now();
      let entries;
      let fromPending = false;
      if (pendingDueAt !== null && now >= pendingDueAt) {
        pendingDueAt = null;
        fromPending = true;
        entries = await consumer.read('0');
      } else if (now >= claimDueAt) {
        claimDueAt = now + cfg.historyWriterClaimIntervalMs;
        entries = await consumer.claim();
        if (entries.length > 0) log.warn('claimed history entries from an idle writer', { count: entries.length });
        consumer.gcConsumers().catch((err) => log.debug('history consumer gc failed', { err: String(err) }));
      } else {
        entries = await consumer.read('>');
      }
      if (entries.length === 0) continue;
      const result = await processBatch(entries);
      if (result.retry && pendingDueAt === null) pendingDueAt = Date.now() + cfg.historyWriterRetryMs;
      else if (fromPending && entries.length >= cfg.historyWriterBatch && pendingDueAt === null) pendingDueAt = 0;
    } catch (err) {
      ready = false;
      lastWriteOk = false;
      log.error('history consumer failed, retrying in 2s', { err: String(err) });
      await streamConn.reset();
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

async function shutdown(signal) {
  log.info('history writer shutting down', { signal });
  draining = true;
  setTimeout(() => process.exit(0), 15000).unref();
  await streamConn.quit();
  await valkey.quit();
  await db.close();
  server.close(() => process.exit(0));
}

async function main() {
  log.info('history writer starting', {
    stream: cfg.historyStreamKey,
    group: cfg.historyStreamGroup,
    pgHost: cfg.pgHost,
    pgDatabase: cfg.pgDatabase,
  });
  server.listen(cfg.historyHealthPort, '0.0.0.0', () => {
    log.info('history writer health server listening', { port: cfg.historyHealthPort });
  });
  for (let i = 0; i < 30; i += 1) {
    if (await valkey.ping()) break;
    log.warn('valkey not reachable yet, retrying', { attempt: i + 1 });
    await new Promise((r) => setTimeout(r, 2000));
  }
  consumeLoop().catch((err) => {
    log.error('history consumer loop stopped', { err: String(err), stack: err?.stack });
    process.exit(1);
  });
}

process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
process.on('unhandledRejection', (err) => log.error('unhandled rejection', { err: String(err) }));
process.on('uncaughtException', (err) => {
  log.error('uncaught exception', { err: String(err), stack: err?.stack });
  process.exit(1);
});

main().catch((err) => {
  log.error('fatal history writer error', { err: String(err), stack: err?.stack });
  process.exit(1);
});
