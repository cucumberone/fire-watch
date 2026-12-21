
/**
 * PostgreSQL history-retention configuration.
 *
 * Stored in configuration.retention (one row) and applied by the nightly CronJob.
 */
export const DEFAULT_HISTORY_RETENTION_DAYS = 365;
const SECONDS_PER_DAY = 86400;

export const DEFAULT_HISTORY_MAX_BYTES = 80 * 1024 * 1024;
export const HISTORY_MAX_BYTES_LIMITS = { min: 1024 * 1024, max: 1024 * 1024 * 1024 };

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

export function validateSetHistoryMaxBytes(frame) {
  if (!frame || frame.op !== 'setHistoryMaxBytes') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"setHistoryMaxBytes"}' };
  }
  const bytes = frame.bytes;
  if (!Number.isSafeInteger(bytes)
      || bytes < HISTORY_MAX_BYTES_LIMITS.min
      || bytes > HISTORY_MAX_BYTES_LIMITS.max) {
    return {
      ok: false,
      code: 'bad_history_max_bytes',
      message: `bytes must be a whole number from ${HISTORY_MAX_BYTES_LIMITS.min} to ${HISTORY_MAX_BYTES_LIMITS.max}`,
    };
  }
  const by = typeof frame.by === 'string' && frame.by.trim() !== ''
    ? byClean(frame.by)
    : 'anonymous';
  return { ok: true, bytes, by };
}

export function historyMaxBytesFrame(bytes) {
  const n = Number.isSafeInteger(bytes) && bytes > 0 ? bytes : DEFAULT_HISTORY_MAX_BYTES;
  return JSON.stringify({ op: 'historyMaxBytes', bytes: n });
}

function byClean(by) {
  return by.replace(/\s+/g, ' ').trim().slice(0, 128);
}
