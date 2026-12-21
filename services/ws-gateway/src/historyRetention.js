
/**
 * PostgreSQL history-retention configuration.
 *
 * Stored in configuration.retention (one row) and applied by the nightly CronJob.
 */
export const DEFAULT_HISTORY_RETENTION_DAYS = 365;
const SECONDS_PER_DAY = 86400;

export function validateSetHistoryRetention(frame) {
  if (!frame || frame.op !== 'setHistoryRetention') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"setHistoryRetention"}' };
  }
  const days = frame.days;
  if (!Number.isSafeInteger(days) || days <= 0
    || !Number.isSafeInteger(days * SECONDS_PER_DAY * 1000)) {
    return {
      ok: false,
      code: 'bad_history_retention',
      message: 'days must be a positive whole number within the supported range',
    };
  }
  const by = typeof frame.by === 'string' && frame.by.trim() !== ''
    ? frame.by.replace(/\s+/g, ' ').trim().slice(0, 128)
    : 'anonymous';
  return { ok: true, days, by };
}

export function historyRetentionFrame(days) {
  return JSON.stringify({ op: 'historyRetention', days });
}
