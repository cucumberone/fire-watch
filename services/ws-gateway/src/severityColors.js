/**
 * Severity colour configuration.
 *
 * Maps each internal severity onto the colour its badge and row use. GLOBAL, like
 * the data-to-columns configuration: it lives in Valkey (`config:severity-colors`)
 * and is broadcast on change, so every operator and every pod sees one palette.
 *
 * Keys are the internal severities the tables render. FATAL is included even though
 * the ingest schema has no FATAL producer value — the internal scale has five
 * values and the colour picker should cover all five.
 */

/** Hash holding the configuration. Field = severity, value = JSON `{color}`. */
export const SEVERITY_COLORS_KEY = 'config:severity-colors';

/**
 * The built-in palette, mirroring the CSS tokens in services/frontend/build.js.
 * `color` is the badge background; the foreground is derived from contrast.
 */
export const SEVERITY_COLOR_DEFAULTS = [
  { key: 'FATAL', label: 'Fatal', color: '#000000', producers: [] },
  { key: 'CRITICAL', label: 'Critical', color: '#dc2626', producers: ['CRITICAL', 'MAJOR'] },
  { key: 'WARNING', label: 'Warning', color: '#f59e0b', producers: ['WARNING', 'MINOR', 'INDETERMINATE'] },
  { key: 'HARMLESS', label: 'Harmless', color: '#16a34a', producers: ['INFORMATION'] },
  { key: 'CLOSE', label: 'Close', color: '#15803d', producers: ['CLEAR', 'HARMLESS'] },
];

export const SEVERITY_COLOR_KEYS = SEVERITY_COLOR_DEFAULTS.map((c) => c.key);
const KEY_SET = new Set(SEVERITY_COLOR_KEYS);

const HEX_RE = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i;

/** Trim, lowercase and expand a 3-digit hex to 6 digits. Returns '' when invalid. */
export function cleanHexColor(value) {
  if (typeof value !== 'string') return '';
  const s = value.trim().toLowerCase();
  if (!HEX_RE.test(s)) return '';
  if (s.length === 4) {
    return `#${s[1]}${s[1]}${s[2]}${s[2]}${s[3]}${s[3]}`;
  }
  return s;
}

/** Defaults as a map `{SEVERITY: {color}}`. */
export function defaultSeverityColors() {
  const out = {};
  for (const c of SEVERITY_COLOR_DEFAULTS) out[c.key] = { color: c.color };
  return out;
}

/** Merge stored overrides onto the defaults; unknown keys and bad colours ignored. */
export function mergeSeverityColors(stored) {
  const out = defaultSeverityColors();
  if (!stored || typeof stored !== 'object') return out;
  for (const [key, value] of Object.entries(stored)) {
    if (!KEY_SET.has(key) || !value || typeof value !== 'object') continue;
    const color = cleanHexColor(value.color);
    if (color) out[key] = { color };
  }
  return out;
}

/**
 * Validate an inbound `{"op":"setSeverityColors","colors":{…}}`.
 *
 * Rejects the WHOLE frame on any unknown severity or invalid colour, like
 * `validateSetColumns`: a half-applied palette is worse than a refusal.
 */
export function validateSetSeverityColors(frame) {
  if (!frame || frame.op !== 'setSeverityColors') {
    return { ok: false, code: 'bad_op', message: 'expected {"op":"setSeverityColors"}' };
  }
  if (!frame.colors || typeof frame.colors !== 'object' || Array.isArray(frame.colors)) {
    return { ok: false, code: 'bad_colors', message: 'colors must be an object' };
  }
  const out = {};
  for (const [key, value] of Object.entries(frame.colors)) {
    if (!KEY_SET.has(key)) {
      return {
        ok: false,
        code: 'unknown_severity',
        message: `${JSON.stringify(key)} is not a severity; allowed: ${SEVERITY_COLOR_KEYS.join(', ')}`,
      };
    }
    if (!value || typeof value !== 'object') {
      return { ok: false, code: 'bad_value', message: `${key} must be an object` };
    }
    const color = cleanHexColor(value.color);
    if (!color) {
      return { ok: false, code: 'bad_color', message: `${key}.color must be a hex colour like #dc2626` };
    }
    out[key] = { color };
  }
  if (Object.keys(out).length === 0) {
    return { ok: false, code: 'bad_colors', message: 'colors must not be empty' };
  }
  const by = typeof frame.by === 'string' && frame.by.trim() !== ''
    ? frame.by.replace(/\s+/g, ' ').trim().slice(0, 128)
    : 'anonymous';
  return { ok: true, colors: out, by };
}

/** Frame carrying the current palette (defaults merged over stored). */
export function severityColorsFrame(colors) {
  return JSON.stringify({ op: 'severityColors', colors });
}
