/**
 * History hand-off from the ingest pipeline.
 *
 * The ingest stream must not wait on PostgreSQL. Each delivery is appended to a
 * small Valkey stream (`fw:stream:history`); the history-writer sidecar batches
 * those rows into PostgreSQL. The worker pays one XADD per delivery.
 */
import { summaryOf } from './keygen.js';

export function historyRow({
  evt, storedPayload, brokerTs, bareKey, deliveryId, eventId,
}) {
  return {
    deliveryId: String(deliveryId ?? ''),
    id: String(eventId ?? evt.id ?? ''),
    key: String(bareKey ?? ''),
    source: String(evt.source ?? ''),
    type: String(evt.type ?? ''),
    severity: String(evt.severity ?? ''),
    displaySeverity: String(evt.payload?.EVT_Severity ?? evt.severity ?? ''),
    msg: summaryOf(evt),
    brokerTs: Number(brokerTs),
    ts: String(evt.ts ?? ''),
    payload: storedPayload ?? {},
  };
}

export async function enqueueHistory({
  valkey, evt, storedPayload, brokerTs, bareKey, deliveryId, eventId, cfg, log,
}) {
  const row = historyRow({ evt, storedPayload, brokerTs, bareKey, deliveryId, eventId });
  if (typeof valkey.enqueueHistory === 'function') {
    await valkey.enqueueHistory(cfg.historyStreamKey, [
      'deliveryId', row.deliveryId, 'row', JSON.stringify(row),
    ], cfg.waitReplicas);
  } else {
    await valkey.write((c) => c.xadd(
      cfg.historyStreamKey, '*', 'deliveryId', row.deliveryId,
      'row', JSON.stringify(row),
    ));
  }
  if (log) log.debug('delivery queued for history', { deliveryId, key: bareKey });
  return row;
}
