import test from 'node:test';
import assert from 'node:assert/strict';
import { validateReportQuery, reportFrame, REPORT_RANGES, selectVolumeBucketMs } from './report.js';

test('report defaults to 24h and supports the history retention windows', () => {
  const now = 1_800_000_000_000;
  const v = validateReportQuery({ op: 'report' }, { now });
  assert.equal(v.ok, true);
  assert.equal(v.range, '24h');
  assert.equal(v.untilMs - v.sinceMs, 24 * 60 * 60 * 1000);
  assert.equal(REPORT_RANGES['365d'], 365 * 24 * 60 * 60 * 1000);
  assert.equal(validateReportQuery({ op: 'report', range: '9y' }).range, '24h');
});

test('report accepts an explicit custom range and clamps it to now', () => {
  const now = 100000;
  const v = validateReportQuery({ op: 'report', sinceMs: 50000, untilMs: 120000 }, { now });
  assert.equal(v.ok, true);
  assert.equal(v.customRange, true);
  assert.equal(v.range, 'custom');
  assert.equal(v.sinceMs, 50000);
  assert.equal(v.untilMs, now);
});

test('report rejects partial, inverted, or non-numeric custom ranges', () => {
  const now = 100000;
  assert.equal(validateReportQuery({ op: 'report', sinceMs: 50000 }, { now }).code, 'bad_range');
  assert.equal(validateReportQuery({ op: 'report', untilMs: 50000 }, { now }).code, 'bad_range');
  assert.equal(validateReportQuery({ op: 'report', sinceMs: 'x', untilMs: 50000 }, { now }).code, 'bad_range');
  assert.equal(validateReportQuery({ op: 'report', sinceMs: 80000, untilMs: 50000 }, { now }).code, 'bad_range');
  assert.equal(validateReportQuery(null).code, 'bad_op');
});

test('reportFrame carries the aggregate and the exact window', () => {
  const verdict = validateReportQuery({ op: 'report', range: '1h' }, { now: 200000 });
  const frame = JSON.parse(reportFrame({ total: 3, bySeverity: [{ severity: 'CRITICAL', count: 2 }] }, verdict));
  assert.equal(frame.op, 'report');
  assert.equal(frame.report.total, 3);
  assert.equal(frame.range, '1h');
  assert.equal(frame.sinceMs, verdict.sinceMs);
  assert.equal(frame.untilMs, verdict.untilMs);
});

test('volume buckets keep the chart bounded and readable', () => {
  assert.equal(selectVolumeBucketMs(0, 60 * 60 * 1000), 60 * 1000);
  assert.equal(selectVolumeBucketMs(0, 24 * 60 * 60 * 1000), 30 * 60 * 1000);
  assert.equal(selectVolumeBucketMs(0, 7 * 24 * 60 * 60 * 1000), 3 * 60 * 60 * 1000);
  assert.equal(selectVolumeBucketMs(0, 365 * 24 * 60 * 60 * 1000), 7 * 24 * 60 * 60 * 1000);
});
