
/**
 * PostgreSQL reader/writer for the History tab.
 * The worker owns history writes through the history sidecar; the gateway reads
 * history and appends operator delete rows.
 */
import pg from 'pg';

const { Pool } = pg;

export const HISTORY_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS history_events (
  delivery_id text PRIMARY KEY,
  id text NOT NULL,
  key text NOT NULL,
  source text NOT NULL,
  type text NOT NULL,
  severity text NOT NULL,
  display_severity text NOT NULL,
  summary text NOT NULL,
  payload jsonb NOT NULL DEFAULT '{}'::jsonb,
  broker_ts bigint NOT NULL,
  ts text,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS history_events_broker_ts_idx
  ON history_events (broker_ts DESC, delivery_id DESC);
CREATE INDEX IF NOT EXISTS history_events_key_idx
  ON history_events (key, broker_ts DESC);
`;

function mapRow(row) {
  return {
    deliveryId: row.delivery_id,
    id: row.id,
    arrivalId: row.delivery_id,
    key: row.key,
    source: row.source,
    type: row.type,
    severity: row.severity,
    displaySeverity: row.display_severity || row.severity,
    summary: row.summary,
    payload: row.payload || {},
    brokerTs: row.broker_ts == null ? null : Number(row.broker_ts),
    ts: row.ts || null,
  };
}

export class HistoryDb {
  constructor(cfg, log) {
    this.log = log;
    this.pool = new Pool({
      host: cfg.pgHost,
      port: cfg.pgPort,
      database: cfg.pgDatabase,
      user: cfg.pgUser,
      password: cfg.pgPassword,
      max: cfg.pgPoolMax,
      idleTimeoutMillis: 30000,
      connectionTimeoutMillis: 3000,
    });
    this.schemaReady = false;
  }

  async ensureSchema() {
    if (this.schemaReady) return;
    await this.pool.query(HISTORY_SCHEMA_SQL);
    this.schemaReady = true;
  }

  async readHistory({ sinceMs = 0, untilMs = Date.now(), limit = 500, key = null, severity = null } = {}) {
    await this.ensureSchema();
    const where = ['broker_ts >= $1', 'broker_ts <= $2'];
    const params = [Math.max(0, sinceMs), untilMs];
    if (key) {
      params.push(key);
      where.push(`key = $${params.length}`);
    }
    if (severity) {
      params.push(severity);
      where.push(`COALESCE(NULLIF(display_severity, ''), severity) = $${params.length}`);
    }
    const whereSql = where.join(' AND ');
    const countRes = await this.pool.query(
      `SELECT count(*)::int AS total FROM history_events WHERE ${whereSql}`,
      params,
    );
    const total = Number(countRes.rows[0]?.total || 0);
    const pageParams = [...params, Math.max(1, limit)];
    const res = await this.pool.query(
      `SELECT delivery_id, id, key, source, type, severity, display_severity,
              summary, payload, broker_ts, ts
         FROM history_events
        WHERE ${whereSql}
        ORDER BY broker_ts DESC, delivery_id DESC
        LIMIT $${pageParams.length}`,
      pageParams,
    );
    return { rows: res.rows.map(mapRow), total };
  }

  /**
   * Aggregated report over the same deliveries `readHistory` returns.
   *
   * One query per aggregate rather than one large grouped result, because the
   * report has different top-N bounds for devices, event keys and conditions.
   */
  async readReport({ sinceMs = 0, untilMs = Date.now(), limit = 50, bucketMs = null } = {}) {
    await this.ensureSchema();
    const where = 'broker_ts >= $1 AND broker_ts <= $2';
    const params = [Math.max(0, sinceMs), untilMs];
    const bucket = Number.isFinite(bucketMs) && bucketMs > 0 ? Math.floor(bucketMs) : null;

    const [totalsRes, severityRes, deviceRes, eventKeyRes, conditionRes, volumeRes] = await Promise.all([
      this.pool.query(
        `SELECT count(*)::int AS total,
                count(DISTINCT key)::int AS conditions,
                count(DISTINCT source)::int AS devices,
                count(DISTINCT type)::int AS event_keys,
                min(broker_ts)::bigint AS first_ts,
                max(broker_ts)::bigint AS last_ts
           FROM history_events WHERE ${where}`,
        params,
      ),
      this.pool.query(
        `SELECT severity, display_severity, count(*)::int AS count
           FROM history_events WHERE ${where}
          GROUP BY severity, display_severity
          ORDER BY count DESC, severity ASC`,
        params,
      ),
      this.pool.query(
        `SELECT source, count(*)::int AS count
           FROM history_events WHERE ${where}
          GROUP BY source
          ORDER BY count DESC, source ASC
          LIMIT $3`,
        [...params, Math.max(1, limit)],
      ),
      this.pool.query(
        `SELECT type, count(*)::int AS count
           FROM history_events WHERE ${where}
          GROUP BY type
          ORDER BY count DESC, type ASC
          LIMIT $3`,
        [...params, Math.max(1, limit)],
      ),
      this.pool.query(
        `SELECT key, min(source) AS source, min(type) AS type, min(summary) AS summary,
                count(*)::int AS count,
                min(broker_ts)::bigint AS first_ts,
                max(broker_ts)::bigint AS last_ts
           FROM history_events WHERE ${where}
          GROUP BY key
          ORDER BY count DESC, max(broker_ts) DESC
          LIMIT $3`,
        [...params, Math.max(1, limit)],
      ),
      bucket
        ? this.pool.query(
          `SELECT (($1::bigint / $3::bigint) * $3::bigint)::bigint AS bucket_ts,
                  count(*)::int AS count
             FROM history_events
            WHERE broker_ts >= $1::bigint AND broker_ts <= $2::bigint
            GROUP BY 1
            ORDER BY 1 ASC`,
          [Math.max(0, sinceMs), untilMs, bucket],
        )
        : Promise.resolve({ rows: [] }),
    ]);

    const totals = totalsRes.rows[0] || {};
    const num = (v) => (v == null ? null : Number(v));
    return {
      total: Number(totals.total || 0),
      conditions: Number(totals.conditions || 0),
      devices: Number(totals.devices || 0),
      eventKeys: Number(totals.event_keys || 0),
      firstTs: num(totals.first_ts),
      lastTs: num(totals.last_ts),
      bySeverity: severityRes.rows.map((r) => ({
        severity: r.severity,
        displaySeverity: r.display_severity || r.severity,
        count: Number(r.count || 0),
      })),
      byDevice: deviceRes.rows.map((r) => ({
        source: r.source || '',
        count: Number(r.count || 0),
      })),
      byEventKey: eventKeyRes.rows.map((r) => ({
        type: r.type || '',
        count: Number(r.count || 0),
      })),
      topConditions: conditionRes.rows.map((r) => ({
        key: r.key,
        source: r.source || '',
        type: r.type || '',
        summary: r.summary || '',
        count: Number(r.count || 0),
        firstTs: num(r.first_ts),
        lastTs: num(r.last_ts),
      })),
      volumeBucketMs: bucket,
      volume: volumeRes.rows.map((r) => ({
        ts: Number(r.bucket_ts || 0),
        count: Number(r.count || 0),
      })),
    };
  }

  async insertRows(rows) {
    if (!rows || rows.length === 0) return 0;
    await this.ensureSchema();
    const values = [];
    const tuples = [];
    for (const row of rows) {
      const base = values.length;
      tuples.push(`($${base + 1}, $${base + 2}, $${base + 3}, $${base + 4}, $${base + 5}, `
        + `$${base + 6}, $${base + 7}, $${base + 8}, $${base + 9}::jsonb, $${base + 10}, $${base + 11})`);
      values.push(
        String(row.deliveryId),
        String(row.id ?? ''),
        String(row.key ?? ''),
        String(row.source ?? ''),
        String(row.type ?? ''),
        String(row.severity ?? ''),
        String(row.displaySeverity ?? row.severity ?? ''),
        String(row.msg ?? row.summary ?? ''),
        JSON.stringify(row.payload ?? {}),
        Number(row.brokerTs) || 0,
        row.ts == null ? null : String(row.ts),
      );
    }
    const res = await this.pool.query(
      `INSERT INTO history_events
         (delivery_id, id, key, source, type, severity, display_severity, summary, payload, broker_ts, ts)
       VALUES ${tuples.join(', ')}
       ON CONFLICT (delivery_id) DO NOTHING`,
      values,
    );
    return res.rowCount ?? rows.length;
  }

  async close() {
    await this.pool.end();
  }
}
