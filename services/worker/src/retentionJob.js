/**
 * Nightly history retention job (Kubernetes CronJob).
 */
import { loadPgConfig } from './config.js';
import { createLogger } from './log.js';
import { HistoryDb } from './historyDb.js';

const cfg = loadPgConfig();
const log = createLogger(process.env.FW_LOG_LEVEL || 'info');
const db = new HistoryDb(cfg, log);

try {
  const result = await db.runRetention();
  log.info('history retention completed', result);
} catch (err) {
  log.error('history retention failed', { err: String(err), stack: err?.stack });
  process.exitCode = 1;
} finally {
  await db.close();
}
