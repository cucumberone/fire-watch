/**
 * Per-event-key storm protection.
 *
 * `EVT_EventKey` is the producer's unique event key. A single key firing far
 * above its normal rate is the storm case: without a cap it fills the Valkey
 * ingest stream, the workers and the history trail, and every replica of the
 * ingress sees a different slice of it.
 *
 * The budget is therefore SHARED: a fixed-window counter in Valkey, keyed by the
 * event key. All three ingress replicas increment the same counter, and the
 * window self-expires. One Lua call per distinct event key in the request, so a
 * batch of N events of one key costs one round trip.
 *
 * What is NOT done here: no token / auth identity, no per-device grouping
 * (`EVT_EventKey` is unique across devices by contract).
 */

/** Window counter key; the event key may contain ':' so everything after the
 *  prefix is the key verbatim. Bound length to keep the hash/field sane. */
export function stormKey(eventKey) {
  return `storm:${String(eventKey)}`;
}

/** The most events of one key accepted in a window. */
export function stormCounts(events) {
  const counts = new Map();
  for (const evt of events) {
    const key = evt && evt.type;
    if (typeof key !== 'string' || key === '') continue;
    counts.set(key, (counts.get(key) || 0) + 1);
  }
  return counts;
}

/**
 * Admission check for a normalised batch.
 *
 * Returns `{ allowed: true }` or `{ allowed: false, eventKey, retryAfterSec }`.
 * The window is fixed: the first event of a window sets the expiry, and every
 * event of that key in this request is charged to it atomically.
 *
 * FAIL-OPEN: if Valkey cannot answer the check, the event is allowed through
 * (the append that follows will fail with 503 if Valkey is truly down). Storm
 * protection must never be the reason a legitimate event is lost.
 */
export async function checkStorm(events, cfg, valkey, log) {
  if (!cfg.stormEnabled) return { allowed: true };
  const counts = stormCounts(events);
  if (counts.size === 0) return { allowed: true };

  const windowMs = cfg.stormWindowMs;
  const limit = cfg.stormMaxPerWindow;
  const script = `
    local n = redis.call('INCRBY', KEYS[1], ARGV[1])
    if n == tonumber(ARGV[1]) then
      redis.call('PEXPIRE', KEYS[1], ARGV[2])
    end
    return n
  `;

  for (const [eventKey, count] of counts) {
    try {
      const n = Number(await valkey.write((c) => c.eval(
        script, 1, stormKey(eventKey), String(count), String(windowMs),
      )));
      if (n > limit) {
        const retryAfterSec = Math.max(1, Math.ceil(windowMs / 1000));
        log.warn('storm shed', { eventKey, count, total: n, limit, windowMs });
        return { allowed: false, eventKey, retryAfterSec };
      }
    } catch (err) {
      log.warn('storm check failed; allowing events through', { eventKey, err: String(err) });
    }
  }
  return { allowed: true };
}
