
/**
 * PostgreSQL reader/writer for the History tab.
 * The worker owns writes through the history sidecar; the gateway reads and
 * updates the one-row retention setting and appends operator delete rows.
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
CREATE TABLE IF NOT EXISTS history_settings (
  id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  retention_days integer NOT NULL DEFAULT 365 CHECK (retention_days > 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO history_settings (id, retention_days)
VALUES (1, 365) ON CONFLICT (id) DO NOTHING;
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

  async readHistory({ sinceMs = 0, untilMs = Date.now(), limit = 500, key = null } = {}) {
    await this.ensureSchema();
    const where = ['broker_ts >= $1', 'broker_ts <= $2'];
    const params = [Math.max(0, sinceMs), untilMs];
    if (key) {
      params.push(key);
      where.push(`key = $${params.length}`);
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

  async readRetentionDays() {
    await this.ensureSchema();
    const res = await this.pool.query(`SELECT retention_days FROM history_settings WHERE id = 1`);
    return Number(res.rows[0]?.retention_days || 365);
  }

  async writeRetentionDays(days) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE history_settings SET retention_days = $1, updated_at = now() WHERE id = 1`,
      [days],
    );
    return days;
  }

  async close() {
    await this.pool.end();
  }
}
