/**
 * Append a batch to the ingest stream and wait for replication.
 *
 * The batch is one MULTI/EXEC, so a request is all-or-nothing: either every
 * event in it is in the stream or none is, and nginx's retry cannot leave half a
 * batch behind.
 *
 * `202` claims the event is durable. Two things make that true:
 *
 *   1. The master accepts the XADD only when `min-replicas-to-write` is satisfied;
 *      otherwise it answers NOREPLICAS and this throws -> 503.
 *   2. `WAIT <waitReplicas> <timeout>` blocks until that many replicas have
 *      acknowledged the write. Without it a master crash in the replication gap
 *      loses an event that was already answered 202 (docs/http-ingress.md §3).
 *
 * BOUNDED IN-REQUEST RETRY
 *
 * A failover takes Sentinel a few seconds: down-after 5s, quorum, promotion. A
 * request that lands in that window fails with NOREPLICAS or a connection error
 * even though the write will succeed once the new master is promoted. Retrying
 * a few times in-process — re-resolving the master on every attempt — turns
 * those into added latency instead of an immediate 503, and keeps the
 * availability window short without adding a durable buffer.
 *
 * Only failures BEFORE the batch is appended are retried. `NOT_REPLICATED`
 * (EXEC succeeded, WAIT returned short) is not retried: the batch may already be
 * in the stream, and a second attempt would add a duplicate arrival with a new
 * stream-entry id. That case keeps its existing 503 -> nginx retry contract.
 */
import { ValkeyClient } from './valkey.js';

const MAX_RETRY_DELAY_MS = 5000;

/**
 * True for the failures where the batch was NOT appended and a later attempt
 * against the current master can succeed.
 */
export function isRetryableAppendError(err) {
  if (!err) return false;
  if (err.code === 'NOT_REPLICATED') return false;
  const msg = String(err?.message || err);
  if (ValkeyClient.isNoReplicas(err)) return true;
  return /READONLY|Connection is closed|Stream isn't writeable|ECONNREFUSED|ECONNRESET|EPIPE|ETIMEDOUT|Connection timeout|not ready|no sentinel could resolve/i.test(msg);
}

export class StreamWriter {
  constructor(cfg, valkey, log) {
    this.cfg = cfg;
    this.valkey = valkey;
    this.log = log;
  }

  /**
   * Append with bounded re-resolution retries.
   *
   * `attempts` counts the first try. Between attempts the client is reset so the
   * next attempt asks Sentinel for the master again, and the delay backs off
   * exponentially up to MAX_RETRY_DELAY_MS.
   *
   * @param {Array<string[]>} entries  field/value arrays, one per event
   */
  async appendBatch(entries) {
    const attempts = Math.max(1, Number(this.cfg.ingestRetryAttempts ?? 7));
    const baseDelay = Math.max(0, Number(this.cfg.ingestRetryDelayMs ?? 500));
    const budgetMs = Math.max(0, Number(this.cfg.ingestRetryBudgetMs ?? 15000));
    const deadline = Date.now() + budgetMs;

    let lastErr;
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      try {
        return await this.appendOnce(entries);
      } catch (err) {
        lastErr = err;
        const remaining = deadline - Date.now();
        if (attempt >= attempts || !isRetryableAppendError(err) || remaining <= 0) throw err;
        const delay = Math.min(baseDelay * 2 ** (attempt - 1), MAX_RETRY_DELAY_MS);
        this.log.warn('ingest append failed, retrying', {
          attempt,
          maxAttempts: attempts,
          delayMs: Math.min(delay, remaining),
          err: String(err?.message || err),
        });
        if (typeof this.valkey.reset === 'function') await this.valkey.reset();
        const wait = Math.min(delay, remaining);
        if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
      }
    }
    throw lastErr;
  }

  /** One attempt: MULTI/EXEC the batch, then WAIT for replication. */
  async appendOnce(entries) {
    const { streamKey, waitReplicas, confirmTimeoutMs } = this.cfg;
    const ids = await this.valkey.write(async (c) => {
      const multi = c.multi();
      for (const fields of entries) multi.xadd(streamKey, '*', ...fields);
      const res = await multi.exec();
      // A per-command error inside MULTI is reported in the tuples, not thrown.
      for (const [err] of res || []) if (err) throw err;
      if (waitReplicas > 0) {
        const acked = Number(await c.wait(waitReplicas, confirmTimeoutMs));
        if (acked < waitReplicas) {
          const err = new Error(`only ${acked}/${waitReplicas} replicas acknowledged within ${confirmTimeoutMs} ms`);
          err.code = 'NOT_REPLICATED';
          throw err;
        }
      }
      return res.map(([, id]) => id);
    });
    return ids;
  }
}
