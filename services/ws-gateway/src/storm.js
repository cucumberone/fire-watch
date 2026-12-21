/**
 * Event Storm query support and storm configuration.
 *
 * The http-ingress records a breach per (device, event key) in Valkey at
 * `storm:rec:<hash>` (services/http-ingress/src/storm.js) with `peak`, `limit`,
 * `windowMs`, `shed` and `lastBreachAt`. This module answers the board's Event
 * Storm tab from those records and validates the shared storm configuration.
 */

export const STORM_RECORD_PREFIX = 'storm:rec:';
export const STORM_MAX_RECORDS = 200;

export const STORM_DEFAULTS = {
  enabled: true,
  maxPerWindow: 100,
  windowMs: 1000,
  recordTtlMs: 3600000,
};

export const STORM_CONFIG_LIMITS = {
  maxPerWindow: { min: 1, max: 1000000 },
  windowMs: { min: 100, max: 3600000 },
  recordTtlMs: { min: 1000, max: 604800000 },
};

function validIntInRange(value, limit) {
  return Number.isSafeInteger(value) && value >= limit.min && value <= limit.max;
}

function normaliseBy(by) {
  return typeof by === 'string' && by.trim() !== ''
    ? by.replace(/\s+/g, ' ').trim().slice(0, 128)
    : 'anonymous';
}

/** Validate a `{"op":"setStormConfig", …}` frame. */
export function validateSetStormConfig(frame) {
  if (!frame || frame.op !== 'setStormConfig') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"setStormConfig"}' };
  }
  if (typeof frame.enabled !== 'boolean') {
    return { ok: false, code: 'bad_storm_config', message: 'enabled must be true or false' };
  }
  for (const field of ['maxPerWindow', 'windowMs', 'recordTtlMs']) {
    if (!validIntInRange(frame[field], STORM_CONFIG_LIMITS[field])) {
      const { min, max } = STORM_CONFIG_LIMITS[field];
      return {
        ok: false,
        code: 'bad_storm_config',
        message: `${field} must be a whole number from ${min} to ${max}`,
      };
    }
  }
  return {
    ok: true,
    config: {
      enabled: frame.enabled,
      maxPerWindow: frame.maxPerWindow,
      windowMs: frame.windowMs,
      recordTtlMs: frame.recordTtlMs,
    },
    by: normaliseBy(frame.by),
  };
}

/** Frame carrying the shared storm configuration. */
export function stormConfigFrame(config) {
  const c = { ...STORM_DEFAULTS, ...(config || {}) };
  return JSON.stringify({
    op: 'stormConfig',
    enabled: Boolean(c.enabled),
    maxPerWindow: c.maxPerWindow,
    windowMs: c.windowMs,
    recordTtlMs: c.recordTtlMs,
  });
}

/** Validate a `{"op":"dismissStorm","hash"|"hashes"}` frame. */
export const MAX_STORM_DISMISS = 200;
const HASH_RE = /^[0-9a-f]{32}$/;

export function validateStormDismiss(frame, maxIds = MAX_STORM_DISMISS) {
  if (!frame || frame.op !== 'dismissStorm') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"dismissStorm"}' };
  }
  let raw;
  if (Array.isArray(frame.hashes)) raw = frame.hashes;
  else if (frame.hash !== undefined) raw = [frame.hash];
  else return { ok: false, code: 'bad_hash', message: 'hash or hashes is required' };
  if (raw.length === 0) {
    return { ok: false, code: 'bad_hash', message: 'hashes must not be empty' };
  }
  if (raw.length > maxIds) {
    return { ok: false, code: 'too_many_hashes', message: `limit is ${maxIds}` };
  }
  const hashes = [];
  for (const h of raw) {
    if (typeof h !== 'string' || !HASH_RE.test(h)) {
      return { ok: false, code: 'bad_hash', message: 'every hash must be 32 lowercase hex characters' };
    }
    if (!hashes.includes(h)) hashes.push(h);
  }
  return { ok: true, hashes, hash: hashes[0] };
}

/** Frame telling clients a breach record was dismissed. */
export function stormDismissedFrame(hashes) {
  return JSON.stringify({ op: 'stormDismissed', hashes: Array.isArray(hashes) ? hashes : [hashes] });
}
