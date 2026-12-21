import test from 'node:test';
import assert from 'node:assert/strict';
import { ConfigDb, CONFIG_SCHEMA_SQL } from './configDb.js';

const log = { info() {}, warn() {}, debug() {}, error() {} };
const cfg = { pgHost: 'h', pgPort: 5432, pgDatabase: 'db', pgUser: 'u', pgPassword: 'p', pgPoolMax: 2 };

function fakePg({ historySettings = null } = {}) {
  const state = {
    columns: new Map(),
    colors: new Map(),
    ingest: null,
    retention: {
      event_ttl_days: 7,
      history_ttl_days: 365,
      history_max_bytes: 83886080,
      journal_max_entries: 200,
    },
    storm: { enabled: true, max_per_window: 100, window_ms: 1000, record_ttl_ms: 3600000 },
    migrations: new Set(),
    historySettings,
    droppedHistorySettings: false,
  };

  async function run(sql, params = []) {
    const q = sql.replace(/\s+/g, ' ').trim();

    if (q === 'BEGIN' || q === 'COMMIT' || q === 'ROLLBACK') return { rows: [] };
    if (q.includes('CREATE SCHEMA IF NOT EXISTS configuration')) return { rows: [] };

    if (q.startsWith('SELECT count(*)::int AS n FROM configuration.columns')) {
      return { rows: [{ n: state.columns.size }] };
    }
    if (q.includes('FROM configuration.columns')) {
      return { rows: [...state.columns.values()] };
    }
    if (q.startsWith('DELETE FROM configuration.columns')) {
      state.columns.clear();
      return { rows: [] };
    }
    if (q.startsWith('INSERT INTO configuration.columns')) {
      state.columns.set(params[0], {
        event_key: params[0], label: params[1], as_column: params[2], locked: params[3],
      });
      return { rows: [] };
    }

    if (q.startsWith('SELECT count(*)::int AS n FROM configuration.severity_colors')) {
      return { rows: [{ n: state.colors.size }] };
    }
    if (q.includes('FROM configuration.severity_colors')) {
      return { rows: [...state.colors.values()] };
    }
    if (q.startsWith('DELETE FROM configuration.severity_colors')) {
      state.colors.clear();
      return { rows: [] };
    }
    if (q.startsWith('INSERT INTO configuration.severity_colors')) {
      state.colors.set(params[0], { severity: params[0], color: params[1] });
      return { rows: [] };
    }

    if (q.includes('SELECT schema, identifier_keys FROM configuration.ingest_schema')) {
      return { rows: state.ingest ? [state.ingest] : [] };
    }
    if (q.startsWith('INSERT INTO configuration.ingest_schema')) {
      state.ingest = { schema: JSON.parse(params[0]), identifier_keys: JSON.parse(params[1]) };
      return { rows: [] };
    }
    if (q.includes('SELECT id FROM configuration.ingest_schema')) {
      return { rows: state.ingest ? [{ id: 1 }] : [] };
    }

    if (q.includes('SELECT event_ttl_days, history_ttl_days, history_max_bytes, journal_max_entries FROM configuration.retention')) {
      return { rows: [state.retention] };
    }
    if (q.startsWith('UPDATE configuration.retention SET event_ttl_days')) {
      state.retention = { ...state.retention, event_ttl_days: params[0] };
      return { rows: [] };
    }
    if (q.startsWith('UPDATE configuration.retention SET history_ttl_days')) {
      state.retention = { ...state.retention, history_ttl_days: params[0] };
      return { rows: [] };
    }
    if (q.startsWith('UPDATE configuration.retention SET history_max_bytes')) {
      state.retention = { ...state.retention, history_max_bytes: params[0] };
      return { rows: [] };
    }
    if (q.startsWith('UPDATE configuration.retention SET journal_max_entries')) {
      state.retention = { ...state.retention, journal_max_entries: params[0] };
      return { rows: [] };
    }

    if (q.includes('SELECT enabled, max_per_window, window_ms, record_ttl_ms FROM configuration.storm')) {
      return { rows: [state.storm] };
    }
    if (q.startsWith('UPDATE configuration.storm')) {
      state.storm = {
        enabled: params[0], max_per_window: params[1],
        window_ms: params[2], record_ttl_ms: params[3],
      };
      return { rows: [] };
    }

    if (q.includes("to_regclass('public.history_settings')")) {
      return { rows: [{ name: state.historySettings ? 'history_settings' : null }] };
    }
    if (q.includes('SELECT retention_days FROM public.history_settings')) {
      return { rows: state.historySettings ? [state.historySettings] : [] };
    }
    if (q.startsWith('DROP TABLE IF EXISTS public.history_settings')) {
      state.droppedHistorySettings = true;
      state.historySettings = null;
      return { rows: [] };
    }

    if (q.startsWith('SELECT name FROM configuration.migrations')) {
      return { rows: state.migrations.has(params[0]) ? [{ name: params[0] }] : [] };
    }
    if (q.startsWith('INSERT INTO configuration.migrations')) {
      state.migrations.add(params[0]);
      return { rows: [] };
    }

    throw new Error(`unexpected SQL in fake: ${q}`);
  }

  const pool = {
    query: run,
    connect: async () => ({ query: run, release() {} }),
    end: async () => {},
  };
  return { state, pool };
}

function legacyFrom(state) {
  return {
    async readColumns() {
      return Object.fromEntries([...state.columns].map(([k, r]) => [k, {
        label: r.label, asColumn: r.as_column, locked: r.locked,
      }]));
    },
    async readSeverityColors() {
      return Object.fromEntries([...state.colors].map(([k, r]) => [k, { color: r.color }]));
    },
    async readIngestSchema() {
      return state.ingest
        ? { schema: JSON.stringify(state.ingest.schema), identifierKeys: JSON.stringify(state.ingest.identifier_keys) }
        : {};
    },
    async readEventTtlDays() {
      return String(state.retention.event_ttl_days);
    },
  };
}

test('configuration schema defines all four tables plus the migration ledger', () => {
  for (const table of ['columns', 'severity_colors', 'ingest_schema', 'retention', 'storm', 'migrations']) {
    assert.match(CONFIG_SCHEMA_SQL, new RegExp(`configuration\\.${table}`));
  }
  assert.match(CONFIG_SCHEMA_SQL, /INSERT INTO configuration\.retention \(id\) VALUES \(1\) ON CONFLICT/);
  assert.match(CONFIG_SCHEMA_SQL, /INSERT INTO configuration\.storm \(id\) VALUES \(1\) ON CONFLICT/);
});

test('columns are replaced in one transaction and read back as a map', async () => {
  const { pool, state } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  await db.writeColumns({
    EVT_Device: { label: 'Device', asColumn: true, locked: false },
    EVT_Severity: { label: 'Severity', asColumn: true, locked: true },
  });
  assert.equal(state.columns.size, 2);
  assert.deepEqual(await db.readColumns(), {
    EVT_Device: { label: 'Device', asColumn: true, locked: false },
    EVT_Severity: { label: 'Severity', asColumn: true, locked: true },
  });
});

test('severity colours replace the stored palette', async () => {
  const { pool, state } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  await db.writeSeverityColors({ CRITICAL: { color: '#ff0000' } });
  assert.deepEqual(await db.readSeverityColors(), { CRITICAL: { color: '#ff0000' } });
  assert.equal(state.colors.size, 1);
});

test('the ingest schema round-trips as JSONB', async () => {
  const { pool } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  const schema = { type: 'object', properties: { EVT_Device: { type: 'string' } }, required: ['EVT_Device'] };
  await db.writeIngestSchema({ schema, identifierKeys: ['EVT_Device'] });
  assert.deepEqual(await db.readIngestSchema(), { schema, identifierKeys: ['EVT_Device'] });
});

test('storm config defaults exist and updates round-trip', async () => {
  const { pool } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  assert.deepEqual(await db.readStormConfig(), {
    enabled: true, maxPerWindow: 100, windowMs: 1000, recordTtlMs: 3600000,
  });
  await db.writeStormConfig({ enabled: false, maxPerWindow: 250, windowMs: 500, recordTtlMs: 60000 });
  assert.deepEqual(await db.readStormConfig(), {
    enabled: false, maxPerWindow: 250, windowMs: 500, recordTtlMs: 60000,
  });
});

test('retention defaults exist and both values update independently', async () => {
  const { pool } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  assert.equal(await db.readEventTtlDays(), 7);
  assert.equal(await db.readHistoryRetentionDays(), 365);
  await db.writeEventTtlDays(14);
  assert.equal(await db.readEventTtlDays(), 14);
  assert.equal(await db.readHistoryRetentionDays(), 365);
  await db.writeHistoryRetentionDays(30);
  assert.equal(await db.readHistoryRetentionDays(), 30);
  assert.equal(await db.readEventTtlDays(), 14);
});

test('history capacity and journal cap round-trip independently of the TTLs', async () => {
  const { pool } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  assert.equal(await db.readHistoryMaxBytes(), 83886080);
  assert.equal(await db.readJournalMaxEntries(), 200);
  await db.writeHistoryMaxBytes(60 * 1024 * 1024);
  await db.writeJournalMaxEntries(500);
  assert.equal(await db.readHistoryMaxBytes(), 60 * 1024 * 1024);
  assert.equal(await db.readJournalMaxEntries(), 500);
  assert.equal(await db.readEventTtlDays(), 7);
  assert.equal(await db.readHistoryRetentionDays(), 365);
});

test('the retention migration adds the new columns to an existing table', () => {
  assert.match(CONFIG_SCHEMA_SQL, /ALTER TABLE configuration\.retention ADD COLUMN IF NOT EXISTS history_max_bytes/);
  assert.match(CONFIG_SCHEMA_SQL, /ALTER TABLE configuration\.retention ADD COLUMN IF NOT EXISTS journal_max_entries/);
});

test('writing a new history retention does not touch the legacy table', async () => {
  // The legacy table is only dropped by the one-time migration; a later save
  // must not silently drop a table a running previous-version pod may still read.
  const { pool, state } = fakePg({ historySettings: { retention_days: 90 } });
  const db = new ConfigDb(cfg, log, pool);
  await db.writeHistoryRetentionDays(45);
  assert.equal(state.retention.history_ttl_days, 45);
  assert.equal(state.droppedHistorySettings, false);
});

test('a save after migration never overwrites newer PostgreSQL configuration', async () => {
  const { pool, state } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  await db.ensureSchema();
  await db.writeColumns({ EVT_Device: { label: 'New name', asColumn: true, locked: false } });

  const legacy = {
    async readColumns() { return { EVT_Device: { label: 'Stale name' } }; },
    async readSeverityColors() { return {}; },
    async readIngestSchema() { return {}; },
    async readEventTtlDays() { return '7'; },
  };
  await db.migrateLegacy(legacy);

  assert.equal((await db.readColumns()).EVT_Device.label, 'New name');
  assert.equal(state.migrations.has('valkey:columns'), true);
  assert.equal(state.migrations.has('history-settings'), true);
});

test('migration marks each item applied and does not retry a successful copy', async () => {
  const legacyState = {
    columns: new Map([['EVT_Device', { label: 'Device', as_column: true, locked: false }]]),
    colors: new Map(),
    ingest: null,
    retention: { event_ttl_days: 14, history_ttl_days: 365 },
  };
  const { pool, state } = fakePg();
  const db = new ConfigDb(cfg, log, pool);

  let columnsReads = 0;
  const legacy = legacyFrom(legacyState);
  const readColumns = legacy.readColumns;
  legacy.readColumns = async () => { columnsReads += 1; return readColumns(); };

  await db.migrateLegacy(legacy);
  assert.equal(columnsReads, 1);
  assert.equal((await db.readColumns()).EVT_Device.label, 'Device');
  assert.equal(await db.readEventTtlDays(), 14);
  assert.equal(state.migrations.has('valkey:columns'), true);
  assert.equal(state.migrations.has('valkey:event-ttl'), true);

  await db.migrateLegacy(legacy);
  assert.equal(columnsReads, 1, 'a second startup reads nothing again');
});

test('a failed legacy read stays unrecorded so the next startup retries', async () => {
  const { pool, state } = fakePg();
  const db = new ConfigDb(cfg, log, pool);
  const failing = {
    async readColumns() { throw new Error('valkey down'); },
    async readSeverityColors() { return {}; },
    async readIngestSchema() { return {}; },
    async readEventTtlDays() { return '7'; },
  };
  await db.migrateLegacy(failing);
  assert.equal(state.migrations.has('valkey:columns'), false);

  const ok = {
    async readColumns() { return { EVT_Device: { label: 'Device', asColumn: true, locked: false } }; },
    async readSeverityColors() { return {}; },
    async readIngestSchema() { return {}; },
    async readEventTtlDays() { return '7'; },
  };
  await db.migrateLegacy(ok);
  assert.equal((await db.readColumns()).EVT_Device.label, 'Device');
  assert.equal(state.migrations.has('valkey:columns'), true);
});

test('the legacy history retention row is migrated once and the old table dropped', async () => {
  const { pool, state } = fakePg({ historySettings: { retention_days: 120 } });
  const db = new ConfigDb(cfg, log, pool);
  const noLegacy = {
    async readColumns() { return {}; },
    async readSeverityColors() { return {}; },
    async readIngestSchema() { return {}; },
    async readEventTtlDays() { return '7'; },
  };

  await db.migrateLegacy(noLegacy);
  assert.equal(await db.readHistoryRetentionDays(), 120);
  assert.equal(state.droppedHistorySettings, true);
  assert.equal(state.migrations.has('history-settings'), true);
});

test('a shared pool is not closed by ConfigDb', async () => {
  let ended = false;
  const { pool } = fakePg();
  pool.end = async () => { ended = true; };
  const db = new ConfigDb(cfg, log, pool);
  await db.close();
  assert.equal(ended, false);
});
