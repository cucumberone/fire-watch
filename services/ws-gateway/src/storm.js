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
