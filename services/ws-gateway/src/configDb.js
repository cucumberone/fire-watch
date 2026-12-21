/**
 * PostgreSQL storage for the frontend configuration pages.
 *
 * The configuration lives in a dedicated `configuration` schema:
 *
 *   configuration.columns           EVT_* key -> label / asColumn / locked
 *   configuration.severity_colors   severity -> hex colour
 *   configuration.ingest_schema     live ingest contract + identifier keys
 *   configuration.retention         event TTL days, history retention days,
 *                                   history capacity guard, journal notes cap
 *   configuration.storm             Event Storm protection settings
 *
 * The gateway is the only writer; the worker and ingress read the same tables.
 */
import pg from 'pg';

const { Pool } = pg;

export const CONFIG_SCHEMA_SQL = `
CREATE SCHEMA IF NOT EXISTS configuration;
CREATE TABLE IF NOT EXISTS configuration.columns (
  event_key text PRIMARY KEY,
  label text NOT NULL,
  as_column boolean NOT NULL DEFAULT true,
  locked boolean NOT NULL DEFAULT false,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS configuration.severity_colors (
  severity text PRIMARY KEY,
  color text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS configuration.ingest_schema (
  id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  schema jsonb NOT NULL,
  identifier_keys jsonb NOT NULL DEFAULT '[]'::jsonb,
  updated_at timestamptz NOT NULL DEFAULT now()
);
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
CREATE TABLE IF NOT EXISTS configuration.storm (
  id smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
  enabled boolean NOT NULL DEFAULT true,
  max_per_window integer NOT NULL DEFAULT 100 CHECK (max_per_window > 0),
  window_ms integer NOT NULL DEFAULT 1000 CHECK (window_ms > 0),
  record_ttl_ms integer NOT NULL DEFAULT 3600000 CHECK (record_ttl_ms > 0),
  updated_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO configuration.storm (id) VALUES (1) ON CONFLICT (id) DO NOTHING;
CREATE TABLE IF NOT EXISTS configuration.migrations (
  name text PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT now()
);
`;

const DEFAULT_EVENT_TTL_DAYS = 7;
const DEFAULT_HISTORY_TTL_DAYS = 365;
export const DEFAULT_HISTORY_MAX_BYTES = 80 * 1024 * 1024;
export const DEFAULT_JOURNAL_MAX_ENTRIES = 200;
export const DEFAULT_STORM_CONFIG = {
  enabled: true,
  maxPerWindow: 100,
  windowMs: 1000,
  recordTtlMs: 3600000,
};

export class ConfigDb {
  constructor(cfg, log, pool = null) {
    this.log = log;
    this.ownsPool = !pool;
    this.pool = pool || new Pool({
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
    await this.pool.query(CONFIG_SCHEMA_SQL);
    this.schemaReady = true;
  }

  async _transaction(fn) {
    const client = await this.pool.connect();
    try {
      await client.query('BEGIN');
      const result = await fn(client);
      await client.query('COMMIT');
      return result;
    } catch (err) {
      try { await client.query('ROLLBACK'); } catch { /* ignore */ }
      throw err;
    } finally {
      client.release();
    }
  }

  async readColumns() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT event_key, label, as_column, locked FROM configuration.columns`,
    );
    const out = {};
    for (const row of res.rows) {
      out[row.event_key] = {
        label: row.label,
        asColumn: Boolean(row.as_column),
        locked: Boolean(row.locked),
      };
    }
    return out;
  }

  async writeColumns(columns) {
    await this.ensureSchema();
    await this._transaction(async (client) => {
      await client.query('DELETE FROM configuration.columns');
      for (const [key, value] of Object.entries(columns || {})) {
        if (!value || typeof value !== 'object') continue;
        await client.query(
          `INSERT INTO configuration.columns (event_key, label, as_column, locked, updated_at)
           VALUES ($1, $2, $3, $4, now())`,
          [key, String(value.label ?? ''), Boolean(value.asColumn), Boolean(value.locked)],
        );
      }
    });
    return true;
  }

  async readSeverityColors() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT severity, color FROM configuration.severity_colors`,
    );
    const out = {};
    for (const row of res.rows) out[row.severity] = { color: row.color };
    return out;
  }

  async writeSeverityColors(colors) {
    await this.ensureSchema();
    await this._transaction(async (client) => {
      await client.query('DELETE FROM configuration.severity_colors');
      for (const [severity, value] of Object.entries(colors || {})) {
        if (!value || typeof value !== 'object') continue;
        await client.query(
          `INSERT INTO configuration.severity_colors (severity, color, updated_at)
           VALUES ($1, $2, now())`,
          [severity, String(value.color ?? '')],
        );
      }
    });
    return true;
  }

  async readIngestSchema() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT schema, identifier_keys FROM configuration.ingest_schema WHERE id = 1`,
    );
    if (res.rows.length === 0) return null;
    return {
      schema: res.rows[0].schema,
      identifierKeys: Array.isArray(res.rows[0].identifier_keys)
        ? res.rows[0].identifier_keys
        : [],
    };
  }

  async writeIngestSchema({ schema, identifierKeys }) {
    await this.ensureSchema();
    await this.pool.query(
      `INSERT INTO configuration.ingest_schema (id, schema, identifier_keys, updated_at)
       VALUES (1, $1::jsonb, $2::jsonb, now())
       ON CONFLICT (id) DO UPDATE SET
         schema = EXCLUDED.schema,
         identifier_keys = EXCLUDED.identifier_keys,
         updated_at = now()`,
      [JSON.stringify(schema), JSON.stringify(identifierKeys ?? [])],
    );
    return true;
  }

  async _readRetention() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT event_ttl_days, history_ttl_days, history_max_bytes, journal_max_entries
         FROM configuration.retention WHERE id = 1`,
    );
    return res.rows[0] || {
      event_ttl_days: DEFAULT_EVENT_TTL_DAYS,
      history_ttl_days: DEFAULT_HISTORY_TTL_DAYS,
      history_max_bytes: DEFAULT_HISTORY_MAX_BYTES,
      journal_max_entries: DEFAULT_JOURNAL_MAX_ENTRIES,
    };
  }

  async readEventTtlDays() {
    const row = await this._readRetention();
    const days = Number(row.event_ttl_days);
    if (!Number.isSafeInteger(days) || days <= 0) {
      throw new Error(`invalid stored event TTL days: ${row.event_ttl_days}`);
    }
    return days;
  }

  async writeEventTtlDays(days) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE configuration.retention SET event_ttl_days = $1, updated_at = now() WHERE id = 1`,
      [days],
    );
    return true;
  }

  async readHistoryRetentionDays() {
    const row = await this._readRetention();
    const days = Number(row.history_ttl_days);
    if (!Number.isSafeInteger(days) || days <= 0) {
      throw new Error(`invalid stored history retention days: ${row.history_ttl_days}`);
    }
    return days;
  }

  async writeHistoryRetentionDays(days) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE configuration.retention SET history_ttl_days = $1, updated_at = now() WHERE id = 1`,
      [days],
    );
    return true;
  }

  async readHistoryMaxBytes() {
    const row = await this._readRetention();
    const bytes = Number(row.history_max_bytes);
    if (!Number.isSafeInteger(bytes) || bytes <= 0) {
      throw new Error(`invalid stored history max bytes: ${row.history_max_bytes}`);
    }
    return bytes;
  }

  async writeHistoryMaxBytes(bytes) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE configuration.retention SET history_max_bytes = $1, updated_at = now() WHERE id = 1`,
      [bytes],
    );
    return true;
  }

  async readJournalMaxEntries() {
    const row = await this._readRetention();
    const maxEntries = Number(row.journal_max_entries);
    if (!Number.isSafeInteger(maxEntries) || maxEntries <= 0) {
      throw new Error(`invalid stored journal max entries: ${row.journal_max_entries}`);
    }
    return maxEntries;
  }

  async writeJournalMaxEntries(maxEntries) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE configuration.retention SET journal_max_entries = $1, updated_at = now() WHERE id = 1`,
      [maxEntries],
    );
    return true;
  }

  async readStormConfig() {
    await this.ensureSchema();
    const res = await this.pool.query(
      `SELECT enabled, max_per_window, window_ms, record_ttl_ms
         FROM configuration.storm WHERE id = 1`,
    );
    if (res.rows.length === 0) return { ...DEFAULT_STORM_CONFIG };
    const row = res.rows[0];
    return {
      enabled: Boolean(row.enabled),
      maxPerWindow: Number(row.max_per_window),
      windowMs: Number(row.window_ms),
      recordTtlMs: Number(row.record_ttl_ms),
    };
  }

  async writeStormConfig(config) {
    await this.ensureSchema();
    await this.pool.query(
      `UPDATE configuration.storm
          SET enabled = $1, max_per_window = $2, window_ms = $3,
              record_ttl_ms = $4, updated_at = now()
        WHERE id = 1`,
      [Boolean(config.enabled), config.maxPerWindow, config.windowMs, config.recordTtlMs],
    );
    return true;
  }

  async migrateLegacyHistorySettings() {
    const reg = await this.pool.query(
      `SELECT to_regclass('public.history_settings') AS name`,
    );
    if (!reg.rows[0]?.name) return false;
    const old = await this.pool.query(
      `SELECT retention_days FROM public.history_settings WHERE id = 1`,
    );
    if (old.rows.length === 0) return false;
    const days = Number(old.rows[0].retention_days);
    if (!Number.isSafeInteger(days) || days <= 0) return false;
    await this.pool.query(
      `UPDATE configuration.retention SET history_ttl_days = $1, updated_at = now() WHERE id = 1`,
      [days],
    );
    await this.pool.query(`DROP TABLE IF EXISTS public.history_settings`);
    return true;
  }

  async _migrationApplied(name) {
    const res = await this.pool.query(
      `SELECT name FROM configuration.migrations WHERE name = $1`,
      [name],
    );
    return res.rows.length > 0;
  }

  async _markMigration(name) {
    await this.pool.query(
      `INSERT INTO configuration.migrations (name) VALUES ($1) ON CONFLICT (name) DO NOTHING`,
      [name],
    );
  }

  async _migrateOnce(name, fn) {
    if (await this._migrationApplied(name)) return false;
    try {
      await fn();
      await this._markMigration(name);
      return true;
    } catch (err) {
      this.log?.warn('legacy configuration migration failed', { migration: name, err: String(err) });
      return false;
    }
  }

  /**
   * One-time copy of the old Valkey configuration keys into PostgreSQL and of
   * the old `public.history_settings` retention row into `configuration.retention`.
   * Existing rows in PostgreSQL always win, so a restart after an operator's
   * edit can never overwrite the newer configuration with stale values.
   */
  async migrateLegacy(legacy) {
    await this.ensureSchema();

    await this._migrateOnce('valkey:columns', async () => {
      const count = await this.pool.query(`SELECT count(*)::int AS n FROM configuration.columns`);
      if (Number(count.rows[0]?.n || 0) > 0) return;
      const columns = await legacy.readColumns();
      if (columns && Object.keys(columns).length > 0) {
        await this.writeColumns(columns);
        this.log?.info('migrated column configuration from Valkey');
      }
    });

    await this._migrateOnce('valkey:severity-colors', async () => {
      const count = await this.pool.query(`SELECT count(*)::int AS n FROM configuration.severity_colors`);
      if (Number(count.rows[0]?.n || 0) > 0) return;
      const colors = await legacy.readSeverityColors();
      if (colors && Object.keys(colors).length > 0) {
        await this.writeSeverityColors(colors);
        this.log?.info('migrated severity colours from Valkey');
      }
    });

    await this._migrateOnce('valkey:ingest-schema', async () => {
      const existing = await this.pool.query(`SELECT id FROM configuration.ingest_schema WHERE id = 1`);
      if (existing.rows.length > 0) return;
      const raw = await legacy.readIngestSchema();
      if (!raw || !raw.schema) return;
      let schema;
      let identifierKeys = [];
      try {
        schema = JSON.parse(raw.schema);
        identifierKeys = raw.identifierKeys ? JSON.parse(raw.identifierKeys) : [];
      } catch {
        this.log?.warn('legacy ingest-schema migration skipped: invalid JSON');
        return;
      }
      if (schema && !Array.isArray(identifierKeys)) identifierKeys = [];
      if (schema) {
        await this.writeIngestSchema({ schema, identifierKeys });
        this.log?.info('migrated ingest schema from Valkey');
      }
    });

    await this._migrateOnce('valkey:event-ttl', async () => {
      const days = Number(await legacy.readEventTtlDays());
      if (!Number.isSafeInteger(days) || days <= 0) return;
      const current = await this.readEventTtlDays();
      if (current === DEFAULT_EVENT_TTL_DAYS && days !== DEFAULT_EVENT_TTL_DAYS) {
        await this.writeEventTtlDays(days);
        this.log?.info('migrated event retention setting from Valkey', { days });
      }
    });

    await this._migrateOnce('history-settings', async () => {
      if (await this.migrateLegacyHistorySettings()) {
        this.log?.info('migrated history retention from history_settings');
      }
    });
  }

  async close() {
    if (this.ownsPool) await this.pool.end();
  }
}
