import { hostname } from 'node:os';

function required(name) {
  const v = process.env[name];
  if (!v || v.trim() === '') throw new Error(`missing required environment variable ${name}`);
  return v;
}
function optional(name, fallback) {
  const v = process.env[name];
  return v && v.trim() !== '' ? v : fallback;
}
function int(name, fallback) {
  const raw = optional(name, String(fallback));
  const n = Number(raw);
  if (!Number.isInteger(n) || n < 0) throw new Error(`invalid integer for ${name}: ${raw}`);
  return n;
}

export function loadConfig() {
  return {
    // ---- the ingest stream (written by http-ingress and the gateway's operator close)
    streamKey: optional('FW_STREAM_KEY', 'fw:stream:ingest'),
    streamGroup: optional('FW_STREAM_GROUP', 'workers'),
    // Entries that can never succeed (not JSON, invalid envelope). Never trimmed.
    streamDlqKey: optional('FW_STREAM_DLQ_KEY', 'fw:stream:dlq'),
    // Unique per pod. The pod name (hostname in k8s) is stable for the pod's life,
    // which is what XREADGROUP needs to find its own pending entries again.
    consumerName: optional('POD_NAME', hostname()),
    // Entries per XREADGROUP; they are processed concurrently.
    streamBatch: int('FW_STREAM_BATCH', 32),
    streamBlockMs: int('FW_STREAM_BLOCK_MS', 5000),
    // Replicas that must acknowledge the history hand-off XADD. 0 in a
    // single-pod test cluster; 1 in production.
    waitReplicas: int('FW_WAIT_REPLICAS', 1),
    // Durable hand-off for history rows. The worker XADDs every delivery here
    // (cheap, replicated Valkey) before the fold; a sidecar drains it into PG.
    historyStreamKey: optional('FW_HISTORY_STREAM_KEY', 'fw:stream:history'),
    historyStreamGroup: optional('FW_HISTORY_STREAM_GROUP', 'history-writers'),
    historyStreamDlqKey: optional('FW_HISTORY_STREAM_DLQ_KEY', 'fw:stream:history:dlq'),
    historyWriterBatch: int('FW_HISTORY_WRITER_BATCH', 200),
    historyWriterBlockMs: int('FW_HISTORY_WRITER_BLOCK_MS', 5000),
    historyWriterRetryMs: int('FW_HISTORY_WRITER_RETRY_MS', 5000),
    historyWriterClaimIdleMs: int('FW_HISTORY_WRITER_CLAIM_IDLE_MS', 60000),
    historyWriterClaimIntervalMs: int('FW_HISTORY_WRITER_CLAIM_INTERVAL_MS', 30000),
    historyCapacityCheckMs: int('FW_HISTORY_CAPACITY_CHECK_MS', 60000),
    historyMaxBytes: int('FW_HISTORY_MAX_BYTES', 80 * 1024 * 1024),
    historyHealthPort: int('FW_HISTORY_HEALTH_PORT', 8081),
    pgHost: optional('PGHOST', 'history-db'),
    pgPort: int('PGPORT', 5432),
    pgDatabase: optional('PGDATABASE', 'firewatch_history'),
    pgUser: optional('PGUSER', 'firewatch'),
    pgPassword: optional('PGPASSWORD', optional('VALKEY_PASSWORD', '')),
    pgPoolMax: int('PG_POOL_MAX', 2),
    // How soon a failed entry is retried from this consumer's pending list.
    retryMs: int('FW_RETRY_MS', 5000),
    // An entry pending this long belongs to a dead (or wedged) consumer and is
    // claimed. Must be far above the time one entry takes to process.
    claimIdleMs: int('FW_CLAIM_IDLE_MS', 60000),
    claimIntervalMs: int('FW_CLAIM_INTERVAL_MS', 30000),
    // Consumers with nothing pending and idle this long are removed from the group.
    consumerGcIdleMs: int('FW_CONSUMER_GC_IDLE_MS', 3600000),

    // ---- Valkey, discovered through Sentinel. Never a pod IP.
    sentinels: required('SENTINELS')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean)
      .map((s) => {
        const [host, port] = s.split(':');
        if (!host || !port) throw new Error(`malformed SENTINELS entry: ${s}`);
        return { host, port: Number(port) };
      }),
    // The Sentinel monitor name (k8s/base/30-sentinel-config.yaml), not a hostname.
    masterName: required('VALKEY_MASTER_NAME'),
    valkeyPassword: required('VALKEY_PASSWORD'),

    // ---- behaviour
    eventTtl: int('FW_EVENT_TTL', 604800),
    indexPruneEvery: int('FW_INDEX_PRUNE_EVERY', 1000),
    // Reconcile idx:event:all against the per-source indexes at startup.
    //
    // Exists because events written before the global index existed were stored but
    // never indexed, so the All events tab could not list them — measured on the test cluster
    // as 3 index members for 7 stored records. Nothing in the read path can detect
    // that: it is missing data, not a bad query.
    //
    // On by default, bounded by indexReconcileMax, and it costs only a set
    // comparison when the gap is already zero (the normal case after the first run).
    // Set FW_INDEX_RECONCILE=0 on a very large history where the boot read is not
    // worth it.
    indexReconcile: optional('FW_INDEX_RECONCILE', '1') !== '0',
    indexReconcileMax: int('FW_INDEX_RECONCILE_MAX', 50000),
    compressMin: int('FW_COMPRESS_MIN', 1024),
    compressLevel: int('FW_COMPRESS_LEVEL', 6),
    foldScriptPath: optional('FW_FOLD_SCRIPT', '/opt/fold/event-fold.lua'),

    // ---- server
    healthPort: int('FW_HEALTH_PORT', 8080),
    logLevel: optional('FW_LOG_LEVEL', 'info'),

    // How long to wait before re-reading the fold script. The ConfigMap can be
    // updated without restarting the pod, so the worker re-checks periodically.
    foldReloadMs: int('FW_FOLD_RELOAD_MS', 60000),
  };
}


export function loadPgConfig() {
  const env = process.env;
  const optional = (name, fallback) => (env[name] && env[name].trim() !== '' ? env[name] : fallback);
  return {
    pgHost: optional('PGHOST', 'history-db'),
    pgPort: Number(optional('PGPORT', '5432')),
    pgDatabase: optional('PGDATABASE', 'firewatch_history'),
    pgUser: optional('PGUSER', 'firewatch'),
    pgPassword: optional('PGPASSWORD', optional('VALKEY_PASSWORD', '')),
    pgPoolMax: Number(optional('PG_POOL_MAX', '2')),
  };
}

export const EVENT_TTL_CONFIG_KEY = 'config:event-ttl';

export function eventTtlSecondsFromDays(rawDays) {
  const days = Number(rawDays);
  const seconds = days * 86400;
  if (!Number.isSafeInteger(days) || days <= 0
    || !Number.isSafeInteger(seconds * 1000)) {
    throw new Error(`invalid stored event TTL days: ${rawDays}`);
  }
  return seconds;
}

/**
 * Valkey key names. One place, so a typo cannot silently split the keyspace.
 *
 * SHAPE. There is ONE record per CONDITION, not per delivery:
 *
 *   event:<32 hex>        hash  the record (payload fields, count, state, acks)
 *   idx:event:all         zset  everything, scored by last broker ts
 *   idx:event:open        zset  open conditions, scored by last activity
 *   idx:event:closed      zset  retired conditions, scored by closedAt
 *   idx:source:<device>   zset  per-device timeline
 *
 * The record used to be two keys (`fw:evt:<id>` for a delivery and `fw:alert:<key>`
 * for its rollup). They were merged because with a content-derived key a repeat has
 * nowhere to go that is not the same key — so one hash holds the record, the
 * rollup, the state and the acks (docs/valkey.md §2).
 */
export const keys = {
  /** The record. `key` is the BARE key (no prefix). */
  event: (key) => `event:${key}`,

  /** Global timeline: bare key -> last broker timestamp. Backs All events. */
  eventAllIndex: 'idx:event:all',

  /**
   * Index of OPEN conditions, scored by last activity.
   *
   * Without it the only way to enumerate open rows is `SCAN event:*`, an unbounded
   * scan over the hot keyspace, which the design refuses (docs/websocket-server.md
   * §3). Maintained inside the fold so it can never disagree with the records.
   */
  eventOpenIndex: 'idx:event:open',

  /**
   * Index of RETIRED conditions, scored by `closedAt`.
   *
   * Needed because retiring removes a key from the open index, so without this
   * there is no way to list what closed — `op: closed` would have to SCAN.
   * Maintained by the fold and not by a second write, so a key is in at most one of
   * the two: a crash between the two would otherwise list a row as both open and
   * closed.
   */
  eventClosedIndex: 'idx:event:closed',

  /** Per-device timeline: bare key -> last broker timestamp. */
  sourceIndex: (source) => `idx:source:${source}`,

  channelEvents: 'fw:ch:events',
  channelAlerts: 'fw:ch:alerts',
};
