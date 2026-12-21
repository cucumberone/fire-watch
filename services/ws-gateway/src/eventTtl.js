/**
 * Global event-record retention configuration.
 */

/** Legacy Valkey hash name kept for migration reads. */
export const EVENT_TTL_KEY = 'config:event-ttl';
export const DEFAULT_EVENT_TTL_DAYS = 7;
const SECONDS_PER_DAY = 86400;

function validDays(days) {
  return Number.isSafeInteger(days)
    && days > 0
    && Number.isSafeInteger(days * SECONDS_PER_DAY * 1000);
}

export function validateSetEventTtl(frame) {
  if (!frame || frame.op !== 'setEventTtl') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"setEventTtl"}' };
  }
  if (!validDays(frame.days)) {
    return {
      ok: false,
      code: 'bad_event_ttl',
      message: 'days must be a positive whole number within the supported range',
    };
  }
  const by = typeof frame.by === 'string' && frame.by.trim() !== ''
    ? frame.by.replace(/\s+/g, ' ').trim().slice(0, 128)
    : 'anonymous';
  return { ok: true, days: frame.days, by };
}

export function eventTtlFrame(days) {
  return JSON.stringify({ op: 'eventTtl', days });
}
