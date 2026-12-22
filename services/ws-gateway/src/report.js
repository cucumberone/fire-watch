/**
 * Reporting query support.
 *
 * A report is an aggregate over the PostgreSQL `history_events` table, the same
 * per-delivery audit trail the History tab reads. The date range is the same
 * preset/custom window contract as `op: history` so an operator sees one date
 * picker behaviour across the audit trail and the report.
 */
import { HISTORY_RANGES } from './ack.js';

export const REPORT_RANGES = HISTORY_RANGES;
export const DEFAULT_REPORT_RANGE = '24h';

const VOLUME_BUCKET_CANDIDATES_MS = [
  60 * 1000,
  5 * 60 * 1000,
  15 * 60 * 1000,
  30 * 60 * 1000,
  60 * 60 * 1000,
  3 * 60 * 60 * 1000,
  6 * 60 * 60 * 1000,
  12 * 60 * 60 * 1000,
  24 * 60 * 60 * 1000,
  7 * 24 * 60 * 60 * 1000,
];

/** Pick a readable bucket size so the volume chart has at most ~300 points. */
export function selectVolumeBucketMs(sinceMs, untilMs, maxPoints = 300) {
  const span = Math.max(0, Number(untilMs) - Number(sinceMs));
  if (span <= 0) return VOLUME_BUCKET_CANDIDATES_MS[0];
  for (const bucket of VOLUME_BUCKET_CANDIDATES_MS) {
    if (span / bucket <= maxPoints) return bucket;
  }
  return VOLUME_BUCKET_CANDIDATES_MS[VOLUME_BUCKET_CANDIDATES_MS.length - 1];
}

/** Validate a `{"op":"report"}` frame. */
export function validateReportQuery(frame, { now = Date.now() } = {}) {
  if (!frame || frame.op !== 'report') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"report"}' };
  }

  let customRange = false;
  let sinceMs = null;
  let untilMs = null;
  if (frame.sinceMs !== undefined || frame.untilMs !== undefined) {
    if (!Number.isFinite(frame.sinceMs) || !Number.isFinite(frame.untilMs)) {
      return {
        ok: false,
        code: 'bad_range',
        message: 'sinceMs and untilMs must both be finite numbers',
      };
    }
    sinceMs = Math.max(0, Math.floor(frame.sinceMs));
    untilMs = Math.min(now, Math.floor(frame.untilMs));
    if (sinceMs > untilMs) {
      return {
        ok: false,
        code: 'bad_range',
        message: 'sinceMs must be earlier than or equal to untilMs',
      };
    }
    customRange = true;
  }

  const range = typeof frame.range === 'string' && REPORT_RANGES[frame.range]
    ? frame.range
    : DEFAULT_REPORT_RANGE;

  return {
    ok: true,
    range: customRange ? 'custom' : range,
    customRange,
    sinceMs: customRange ? sinceMs : now - REPORT_RANGES[range],
    untilMs: customRange ? untilMs : now,
  };
}

/** The reply frame for a report. */
export function reportFrame(report, verdict) {
  return JSON.stringify({
    op: 'report',
    report,
    range: verdict.range,
    customRange: verdict.customRange,
    sinceMs: verdict.sinceMs,
    untilMs: verdict.untilMs,
  });
}
