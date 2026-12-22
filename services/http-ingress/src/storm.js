/**
 * Per-(EVT_Device, EVT_EventKey) storm protection.
 *
 * `EVT_EventKey` is unique per device, not globally: the same key can exist on
 * many devices. A storm is one device reporting one event key far above its
 * normal rate. Without a cap it fills the Valkey ingest stream, the workers and
 * the history trail, and every replica of the ingress sees a different slice.
 *
 * The settings are read from PostgreSQL `configuration.storm` by `SchemaSource`
 * and passed in as the current storm configuration object.
 *
 * The budget is therefore SHARED: a fixed-window counter in Valkey, keyed by the
 * (device, event key) pair. All three ingress replicas increment the same
 * counter, and the window self-expires. One Lua call per distinct pair in the
 * request, so a batch of N events of one pair costs one round trip.
 *
 * The key is hashed, like the event record key, so arbitrary device strings
 * cannot collide via a delimiter and the key length stays bounded:
 *   storm:<sha256(device + 0x1f + eventKey)[0:32]>
 *
 * What is NOT done here: no token / auth identity.
 */
import { createHash } from 'node:crypto';

const SEP = '\u001f';

export const STORM_DEFAULTS = {
  enabled: true,
  maxPerWindow: 100,
  windowMs: 1000,
  recordTtlMs: 3600000,
};

/** Hash the (device, event key) pair into the counter key. */
export function stormKey(device, eventKey) {
  const canonical = `${String(device ?? '')}${SEP}${String(eventKey ?? '')}`;
  const hash = createHash('sha256').update(canonical).digest('hex').slice(0, 32);
  return `storm:${hash}`;
}

/** Hash the pair into the breach-record key shown in the Event Storm tab. */
export function stormRecordKey(device, eventKey) {
  return `storm:rec:${stormKey(device, eventKey).slice('storm:'.length)}`;
}

/** The display summary of a normalised event, if it has one. */
function summaryOf(evt) {
  const msg = evt?.payload?.msg ?? evt?.payload?.EVT_Summary ?? evt?.summary ?? '';
  return typeof msg === 'string' ? msg : String(msg ?? '');
}

/** Count events per (device, event key) pair. */
export function stormCounts(events) {
  const counts = new Map();
  for (const evt of events) {
    const device = evt && evt.source;
    const eventKey = evt && evt.type;
    if (typeof device !== 'string' || device === '') continue;
    if (typeof eventKey !== 'string' || eventKey === '') continue;
    const key = stormKey(device, eventKey);
    const summary = summaryOf(evt);
    const entry = counts.get(key);
    if (entry) {
      entry.count += 1;
      if (!entry.summary && summary) entry.summary = summary;
    } else {
      counts.set(key, { count: 1, device, eventKey, summary });
    }
  }
  return counts;
}

/**
 * Admission check for a normalised batch.
 *
 * Returns `{ allowed: true }` or
 * `{ allowed: false, device, eventKey, retryAfterSec }`.
 * The window is fixed: the first event of a window sets the expiry, and every
 * event of that pair in this request is charged to it atomically.
 *
 * FAIL-OPEN: if Valkey cannot answer the check, the event is allowed through
 * (the append that follows will fail with 503 if Valkey is truly down). Storm
 * protection must never be the reason a legitimate event is lost.
 */
export async function checkStorm(events, config, valkey, log) {
  if (!config || !config.enabled) return { allowed: true };
  const counts = stormCounts(events);
  if (counts.size === 0) return { allowed: true };

  const windowMs = config.windowMs;
  const limit = config.maxPerWindow;
  const script = `
    local n = redis.call('INCRBY', KEYS[1], ARGV[1])
    if n == tonumber(ARGV[1]) then
      redis.call('PEXPIRE', KEYS[1], ARGV[2])
    end
    return n
  `;

  for (const [key, { count, device, eventKey, summary }] of counts) {
    try {
      const n = Number(await valkey.write((c) => c.eval(
        script, 1, key, String(count), String(windowMs),
      )));
      if (n > limit) {
        const retryAfterSec = Math.max(1, Math.ceil(windowMs / 1000));
        log.warn('storm shed', { device, eventKey, count, total: n, limit, windowMs });
        await recordBreach(device, eventKey, n, count, limit, windowMs, config, valkey, log, summary);
        return { allowed: false, device, eventKey, retryAfterSec };
      }
    } catch (err) {
      log.warn('storm check failed; allowing events through', { device, eventKey, err: String(err) });
    }
  }
  return { allowed: true };
}

/**
 * Persist a breaching (device, event key) for the Event Storm tab.
 *
 * Written only on a breach, so normal traffic writes nothing. The record keeps the
 * configured limit/window, the observed peak and the shed count; the TTL is
 * `configuration.storm.record_ttl_ms` so a culprit stays visible briefly after the
 * storm. Best-effort: a failed record must not turn a shed into an accepted event.
 */
async function recordBreach(device, eventKey, peak, shed, limit, windowMs, config, valkey, log, summary = '') {
  const key = stormRecordKey(device, eventKey);
  const ttlMs = config.recordTtlMs;
  const script = `
    local cur = tonumber(redis.call('HGET', KEYS[1], 'peak') or '0')
    if tonumber(ARGV[1]) > cur then cur = tonumber(ARGV[1]) end
    redis.call('HSET', KEYS[1],
      'device', ARGV[2],
      'eventKey', ARGV[3],
      'peak', tostring(cur),
      'limit', ARGV[4],
      'windowMs', ARGV[5],
      'lastBreachAt', ARGV[6])
    redis.call('HINCRBY', KEYS[1], 'shed', ARGV[7])
    if ARGV[9] ~= '' then
      redis.call('HSET', KEYS[1], 'summary', ARGV[9])
    end
    redis.call('PEXPIRE', KEYS[1], ARGV[8])
    return 1
  `;
  try {
    await valkey.write((c) => c.eval(
      script, 1, key,
      String(peak), String(device), String(eventKey), String(limit),
      String(windowMs), String(Date.now()), String(shed), String(ttlMs),
      String(summary ?? ''),
    ));
  } catch (err) {
    log.warn('storm record write failed', { device, eventKey, err: String(err) });
  }
}
