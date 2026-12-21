/**
 * Event Storm query support.
 *
 * The http-ingress records a breach per (device, event key) in Valkey at
 * `storm:rec:<hash>` (services/http-ingress/src/storm.js) with `peak`, `limit`,
 * `windowMs`, `shed` and `lastBreachAt`. This module answers the board's Event
 * Storm tab from those records, and mirrors the default storm configuration for a
 * client before the first reply.
 */

export const STORM_RECORD_PREFIX = 'storm:rec:';
export const STORM_MAX_RECORDS = 200;

export const STORM_DEFAULTS = {
  enabled: true,
  maxPerWindow: 100,
  windowMs: 1000,
};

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
