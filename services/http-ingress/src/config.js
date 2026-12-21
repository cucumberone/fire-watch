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
function bool(name, fallback) {
  const raw = optional(name, fallback ? 'true' : 'false').toLowerCase();
  if (raw === 'true' || raw === '1') return true;
  if (raw === 'false' || raw === '0') return false;
  throw new Error(`invalid boolean for ${name}: ${raw}`);
}

export function loadConfig() {
  return {
    // ---- upstream of us: an external nginx speaking plain HTTP
    port: int('FW_PORT', 8080),
    // Path the external nginx posts events to. Anything else is 404.
    eventPath: optional('FW_EVENT_PATH', '/events'),
    // Shared secret the external nginx must send. Empty disables the check —
    // must never be left disabled in production.
    ingestToken: optional('FW_INGEST_TOKEN', ''),
    // Refuse bodies larger than this. Must be >= the largest valid event.
    maxBodyBytes: int('FW_MAX_BODY_BYTES', 2 * 1024 * 1024),
    // How long a request may wait for the replicas to acknowledge (WAIT) before
    // we 503. The caller (nginx) must then treat it as retryable.
    confirmTimeoutMs: int('FW_CONFIRM_TIMEOUT_MS', 10000),

    // ---- downstream: the Valkey ingest stream, master found through Sentinel
    sentinels: required('SENTINELS')
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean)
      .map((s) => {
        const [host, port] = s.split(':');
        if (!host || !port) throw new Error(`malformed SENTINELS entry: ${s}`);
        return { host, port: Number(port) };
      }),
    masterName: required('VALKEY_MASTER_NAME'),
    valkeyPassword: required('VALKEY_PASSWORD'),

    // PostgreSQL configuration database (live ingest contract).
    pgHost: optional('PGHOST', 'history-db'),
    pgPort: int('PGPORT', 5432),
    pgDatabase: optional('PGDATABASE', 'firewatch_history'),
    pgUser: optional('PGUSER', 'firewatch'),
    pgPassword: optional('PGPASSWORD', optional('VALKEY_PASSWORD', '')),
    pgPoolMax: int('PG_POOL_MAX', 2),
    schemaPollMs: int('FW_SCHEMA_POLL_MS', 5000),
    streamKey: optional('FW_STREAM_KEY', 'fw:stream:ingest'),
    // Replicas that must acknowledge the XADD before we answer 202. Matches
    // min-replicas-to-write.
    waitReplicas: int('FW_WAIT_REPLICAS', 1),
    // Bounded so one request cannot flood the stream.
    maxBatch: int('FW_MAX_BATCH', 500),

    // ---- per-event-key storm protection (services/http-ingress/src/storm.js).
    // One event key may fire at most this many events per window across all
    // ingress replicas. Exceeding it answers 429 with Retry-After; the window is
    // a fixed window in Valkey so the replicas share one budget.
    stormEnabled: bool('FW_STORM_ENABLED', true),
    stormMaxPerWindow: int('FW_STORM_MAX_PER_WINDOW', 100),
    stormWindowMs: int('FW_STORM_WINDOW_MS', 1000),
    stormRecordTtlMs: int('FW_STORM_RECORD_TTL_MS', 3600000),

    logLevel: optional('FW_LOG_LEVEL', 'info'),
  };
}
