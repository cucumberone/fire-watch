/**
 * PostgreSQL history database. Deliberately tiny: one table, two indexes.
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
CREATE SCHEMA IF NOT EXISTS configuration;
CREATE TABLE IF NOT EXISTS configuration.retention (
  id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  event_ttl_days integer NOT NULL DEFAULT 7 CHECK (event_ttl_days > 0),
  history_ttl_days integer NOT NULL DEFAULT 365 CHECK (history_ttl_days > 0),
  history_max_bytes bigint NOT NULL DEFAULT 83886080 CHECK (history_max_bytes > 0),
  journal_max_entries integer NOT NULL DEFAULT 200 CHECK (journal_max_entries > 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO configuration.retention (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
ALTER TABLE configuration.retention ADD COLUMN IF NOT EXISTS history_max_bytes bigint NOT NULL DEFAULT 83886080;
ALTER TABLE configuration.retention ADD COLUMN IF NOT EXISTS journal_max_entries integer NOT NULL DEFAULT 200;
`;

export class HistoryDb {
  constructor(cfg, log) {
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
    this.log = log;
    this.schemaReady = false;
  }

  async ensureSchema() {
    if (this.schemaReady) return;
    await this.pool.query(HISTORY_SCHEMA_SQL);
    this.schemaReady = true;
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

  async enforceCapacity(maxBytes) {
    if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) return 0;
    await this.ensureSchema();
    let deleted = 0;
    for (let attempt = 0; attempt < 20; attempt += 1) {
      const size = await this.pool.query(
        `SELECT pg_database_size(current_database())::bigint AS bytes`,
      );
      if (Number(size.rows[0]?.bytes || 0) <= maxBytes) break;
      const res = await this.pool.query(
        `DELETE FROM history_events
          WHERE delivery_id IN (
            SELECT delivery_id FROM history_events
            ORDER BY broker_ts ASC, delivery_id ASC
            LIMIT 2000
          )`,
      );
      deleted += res.rowCount ?? 0;
      if ((res.rowCount ?? 0) === 0) break;
    }
    if (deleted > 0) this.log?.warn('history capacity evicted oldest rows', { deleted });
    return deleted;
  }

  /**
   * Nightly retention pass. Reads configuration.retention.history_ttl_days and
   * deletes rows whose broker timestamp is older than that many days.
   */
  async runRetention() {
    await this.ensureSchema();
    const setting = await this.pool.query(
      `SELECT history_ttl_days FROM configuration.retention WHERE id = 1`,
    );
    const days = Number(setting.rows[0]?.history_ttl_days ?? 365);
    const cutoff = Date.now() - days * 86400 * 1000;
    let deleted = 0;
    for (;;) {
      const res = await this.pool.query(
        `DELETE FROM history_events
          WHERE delivery_id IN (
            SELECT delivery_id FROM history_events
            WHERE broker_ts < $1
            ORDER BY broker_ts ASC, delivery_id ASC
            LIMIT 5000
          )`,
        [cutoff],
      );
      deleted += res.rowCount ?? 0;
      if ((res.rowCount ?? 0) < 5000) break;
    }
    return { days, cutoff, deleted };
  }

  async readEventTtlDays() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT event_ttl_days FROM configuration.retention WHERE id = 1`,
    );
    return Number(res.rows[0]?.event_ttl_days ?? 7);
  }

  async readHistoryMaxBytes() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT history_max_bytes FROM configuration.retention WHERE id = 1`,
    );
    const bytes = Number(res.rows[0]?.history_max_bytes ?? 80 * 1024 * 1024);
    if (!Number.isSafeInteger(bytes) || bytes <= 0) {
      throw new Error(`invalid stored history max bytes: ${res.rows[0]?.history_max_bytes}`);
    }
    return bytes;
  }

  async close() {
    await this.pool.end();
  }
}
