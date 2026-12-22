/**
 * Runtime configuration resolution and payload decoding.
 *
 * Pure functions, no DOM — which is what makes them testable in Node.
 *
 * Two behaviours here are requirements from the design, not conveniences:
 *
 *  1. `resolveWsHostFromPage` — when enabled, the frontend substitutes
 *     location.hostname and keeps the port, so a deployment does not need to
 *     hard-code the node address.
 *
 *  2. `decodePayload` — `msgc` may be gzip + base64. A decode failure must
 *     degrade to a visible marker, never blank an alert
 *     (docs/payload-and-compression.md §5.2).
 */

/**
 * Resolve the WebSocket URL.
 *
 * @param {object} config      parsed config.json
 * @param {string} pageHost    location.hostname
 * @param {boolean} pageSecure location.protocol === 'https:'
 */
export function resolveWsUrl(config, pageHost, pageSecure) {
  const raw = String(config?.wsUrl || '');
  if (raw === '') return '';

  let url;
  try {
    url = new URL(raw);
  } catch {
    return '';
  }

  if (config.resolveWsHostFromPage) {
    url.hostname = pageHost;
  }
  // A wss:// URL on an https page is correct. A ws:// URL on an https page will
  // be blocked by the browser as mixed content, so upgrade it rather than
  // failing silently.
  if (pageSecure && url.protocol === 'ws:') {
    url.protocol = 'wss:';
  }
  return url.toString();
}

/** True when a payload field is in the compressed wire form. */
export function isCompressedField(value) {
  return Boolean(value && typeof value === 'object' && typeof value.__gz === 'string');
}

const DECODE_FAILED = '[undecodable payload]';

/**
 * Decode a single payload field.
 *
 * `gunzip` is injected so this module has no browser-only dependency and can be
 * tested under Node.
 */
export async function decodeField(value, gunzip, maxBytes) {
  if (!isCompressedField(value)) return value;
  try {
    const bytes = base64ToBytes(value.__gz);
    const out = await gunzip(bytes);
    const text = new TextDecoder().decode(out);
    if (text.length > maxBytes) {
      return `${text.slice(0, maxBytes)}\n…[truncated at ${maxBytes} bytes]`;
    }
    return text;
  } catch {
    return DECODE_FAILED;
  }
}

/** Decode every compressed field of an event payload. Never throws. */
export async function decodePayload(payload, gunzip, maxBytes) {
  if (!payload || typeof payload !== 'object') return payload;
  const out = {};
  for (const [k, v] of Object.entries(payload)) {
    out[k] = await decodeField(v, gunzip, maxBytes);
  }
  return out;
}

/** Browser/Node base64 → bytes. */
export function base64ToBytes(b64) {
  if (typeof Buffer !== 'undefined') return new Uint8Array(Buffer.from(b64, 'base64'));
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i += 1) bytes[i] = bin.charCodeAt(i);
  return bytes;
}

/**
 * Wire field names → the names the UI uses.
 *
 * Dragonfly, the message contract and the audit WAL all say `msg` / `msgc`
 * (docs/payload-and-compression.md §1). The UI calls them **Summary** and
 * **MsgCompleteString**, because "msgc" explains nothing to the person reading
 * the screen and "Message" would collide with the whole event.
 *
 * The rename lives here, in one pure function, for two reasons: the components
 * never touch the wire names, so the vocabulary cannot drift field by field,
 * and the mapping is testable without a DOM.
 */
export const WIRE_FIELD = { summary: 'msg', msgCompleteString: 'msgc' };

/**
 * Fields the workers enrich onto an event before it reaches Dragonfly.
 *
 * `wire` lists every spelling accepted, because these come from an upstream
 * alarm system and the casing has not been normalised: `CIF` and `AlarmIDKey`
 * are acronym-bearing and keep `ID` uppercase, `SupportGroupName` is plain
 * PascalCase. Matching is explicit rather than case-insensitive so a genuine
 * `cif` (some unrelated field) can never be mistaken for the enriched one.
 */
/**
 * The ingest-schema keys whose COLUMN is configurable, and their defaults.
 *
 * Mirrors `COLUMN_DEFAULTS` in services/ws-gateway/src/columns.js. The gateway is
 * authoritative — it validates and stores — but the form has to render BEFORE the
 * first reply arrives, and it must not offer a key the server would reject. A test
 * asserts the two lists match, so this cannot drift silently.
 *
 * `locked` means the table renders that value itself (the severity badge, the
 * summary cell) and this configuration therefore cannot hide it.
 */
export const COLUMN_DEFAULTS = [
  // `locked` means the table renders this itself and it can never be hidden —
  // Severity is a badge and Summary is the row's text, not generic cells.
  //
  // `defaultOn` is the STARTING visibility for a new browser. Severity, Summary and
  // Count are always shown; of the remaining keys only the Event Key joins them, so
  // the board opens on the columns that carry the signal. Everything else is one
  // tick away in the column selector, and the choice is remembered per browser.
  { key: 'EVT_Severity', label: 'Severity', locked: true },
  { key: 'EVT_Summary', label: 'Summary', locked: true },
  { key: 'EVT_EventKey', label: 'Event Key', defaultOn: true },
  { key: 'EVT_Device', label: 'Device', defaultOn: false },
  { key: 'EVT_Agent', label: 'Agent', defaultOn: false },
  { key: 'EVT_AgentOwner', label: 'Agent owner', defaultOn: false },
  { key: 'EVT_Environment', label: 'Environment', defaultOn: false },
  { key: 'EVT_Identifier', label: 'Identifier', defaultOn: false },
  { key: 'EVT_Details', label: 'Details', defaultOn: false },
  { key: 'EVT_URL', label: 'URL', defaultOn: false },
];

/**
 * Severity palette defaults, mirroring SEVERITY_COLOR_DEFAULTS in
 * services/ws-gateway/src/severityColors.js and the CSS tokens in build.js.
 */
export const SEVERITY_COLOR_DEFAULTS = [
  { key: 'FATAL', label: 'Fatal', color: '#000000', producers: [] },
  { key: 'CRITICAL', label: 'Critical', color: '#dc2626', producers: ['CRITICAL', 'MAJOR'] },
  { key: 'WARNING', label: 'Warning', color: '#f59e0b', producers: ['WARNING', 'MINOR', 'INDETERMINATE'] },
  { key: 'HARMLESS', label: 'Harmless', color: '#16a34a', producers: ['INFORMATION'] },
  { key: 'CLOSE', label: 'Close', color: '#15803d', producers: ['CLEAR', 'HARMLESS'] },
];
export const SEVERITY_COLOR_KEYS = SEVERITY_COLOR_DEFAULTS.map((c) => c.key);

export const DEFAULT_EVENT_TTL_DAYS = 7;
export const DEFAULT_HISTORY_RETENTION_DAYS = 365;

export const STORM_CONFIG_DEFAULTS = {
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

export function isValidStormConfigValue(field, value) {
  const limit = STORM_CONFIG_LIMITS[field];
  return Boolean(limit) && Number.isSafeInteger(value) && value >= limit.min && value <= limit.max;
}

export function mergeStormConfig(stored) {
  const out = { ...STORM_CONFIG_DEFAULTS };
  if (!stored || typeof stored !== 'object') return out;
  if (typeof stored.enabled === 'boolean') out.enabled = stored.enabled;
  for (const field of ['maxPerWindow', 'windowMs', 'recordTtlMs']) {
    if (isValidStormConfigValue(field, stored[field])) out[field] = stored[field];
  }
  return out;
}

export function isValidEventTtlDays(days) {
  return Number.isSafeInteger(days)
    && days > 0
    && Number.isSafeInteger(days * 86400 * 1000);
}

export const DEFAULT_HISTORY_MAX_BYTES = 80 * 1024 * 1024;
export const HISTORY_MAX_BYTES_LIMITS = { min: 1024 * 1024, max: 1024 * 1024 * 1024 };
export const DEFAULT_JOURNAL_MAX_ENTRIES = 200;
export const JOURNAL_MAX_ENTRIES_LIMITS = { min: 1, max: 5000 };

export function isValidHistoryMaxBytes(bytes) {
  return Number.isSafeInteger(bytes)
    && bytes >= HISTORY_MAX_BYTES_LIMITS.min
    && bytes <= HISTORY_MAX_BYTES_LIMITS.max;
}

export function isValidJournalMaxEntries(n) {
  return Number.isSafeInteger(n)
    && n >= JOURNAL_MAX_ENTRIES_LIMITS.min
    && n <= JOURNAL_MAX_ENTRIES_LIMITS.max;
}

export const MB = 1024 * 1024;

const HEX_COLOR_RE = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i;

export function cleanHexColor(value) {
  if (typeof value !== 'string') return '';
  const s = value.trim().toLowerCase();
  if (!HEX_COLOR_RE.test(s)) return '';
  if (s.length === 4) return `#${s[1]}${s[1]}${s[2]}${s[2]}${s[3]}${s[3]}`;
  return s;
}

function hexToRgb(hex) {
  const c = cleanHexColor(hex);
  if (!c) return null;
  return [parseInt(c.slice(1, 3), 16), parseInt(c.slice(3, 5), 16), parseInt(c.slice(5, 7), 16)];
}

function rgbToHex([r, g, b]) {
  const h = (n) => Math.max(0, Math.min(255, Math.round(n))).toString(16).padStart(2, '0');
  return `#${h(r)}${h(g)}${h(b)}`;
}

/** Relative luminance (0..1) of an RGB triple. */
function luminance([r, g, b]) {
  const f = (v) => {
    const s = v / 255;
    return s <= 0.03928 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  };
  return 0.2126 * f(r) + 0.7152 * f(g) + 0.0722 * f(b);
}

/** Text colour that reads on the given background: near-black or white. */
export function contrastText(hex) {
  const rgb = hexToRgb(hex);
  if (!rgb) return '#ffffff';
  return luminance(rgb) > 0.45 ? '#1a1a1a' : '#ffffff';
}

/** Blend `hex` over `baseHex` at `alpha` of the foreground colour. */
export function blendHex(hex, baseHex, alpha) {
  const fg = hexToRgb(hex);
  const bg = hexToRgb(baseHex) || [255, 255, 255];
  if (!fg) return baseHex;
  return rgbToHex(fg.map((v, i) => v * alpha + bg[i] * (1 - alpha)));
}

/**
 * CSS custom properties overriding the built-in severity palette.
 *
 * Only severities whose colour differs from the built-in default are emitted, so
 * an untouched install still follows the light/dark CSS tokens exactly. The
 * badge, row tint and coloured left bar are all derived from the chosen colour so
 * they cannot disagree.
 *
 * @param {object} colors  `{SEVERITY: {color}}` (merged map)
 * @param {boolean} dark   whether the dark palette base is in effect
 */
export function severityPaletteVars(colors, dark) {
  const merged = mergeSeverityColors(colors);
  const defaults = defaultSeverityColors();
  const out = {};
  for (const c of SEVERITY_COLOR_DEFAULTS) {
    const key = c.key;
    const color = merged[key].color;
    if (color === defaults[key].color) continue;
    const base = dark ? '#141414' : '#ffffff';
    const rowBg = blendHex(color, base, dark ? 0.24 : 0.14);
    const rowFg = contrastText(rowBg);
    const k = key.toLowerCase();
    out[`--sev-${k}-bg`] = color;
    out[`--sev-${k}-fg`] = contrastText(color);
    out[`--row-${k}`] = rowBg;
    out[`--row-${k}-fg`] = rowFg;
    out[`--bar-${k}`] = color;
  }
  return out;
}

export function defaultSeverityColors() {
  const out = {};
  for (const c of SEVERITY_COLOR_DEFAULTS) out[c.key] = { color: c.color };
  return out;
}

export function mergeSeverityColors(stored) {
  const out = defaultSeverityColors();
  if (!stored || typeof stored !== 'object') return out;
  const keys = new Set(SEVERITY_COLOR_KEYS);
  for (const [key, value] of Object.entries(stored)) {
    if (!keys.has(key) || !value || typeof value !== 'object') continue;
    const color = cleanHexColor(value.color);
    if (color) out[key] = { color };
  }
  return out;
}

/** Configurable keys in presentation order. */
export const COLUMN_KEYS = COLUMN_DEFAULTS.map((c) => c.key);

/** Defaults as a map, the shape the wire carries. */
export function defaultColumns() {
  const out = {};
  for (const c of COLUMN_DEFAULTS) {
    out[c.key] = { label: c.label, asColumn: Boolean(c.defaultOn || c.locked), locked: Boolean(c.locked) };
  }
  return out;
}

/**
 * Merge a stored configuration onto the defaults, for the same reason the gateway
 * does: a key with no stored value keeps its default, so an empty store means "all
 * defaults" rather than "no columns", and a key added to the schema later appears
 * automatically.
 *
 * Only LABELS come from here. Visibility is per-operator and lives in localStorage
 * (see `applyVisibility`), because renaming a header is a team convention — two
 * operators should not disagree about what a column is called — while which columns
 * an individual wants on screen is a personal preference. Storing the two together
 * was the original mistake: a rename would silently change everyone's visible set.
 *
 * `locked` always comes from the DEFAULTS. A stored `locked: false` must not be able
 * to turn a core column into a hiding one — that flag describes what the table can
 * render, not a preference.
 */
export function mergeColumns(stored) {
  const out = defaultColumns();
  if (!stored || typeof stored !== 'object') return out;
  for (const [key, value] of Object.entries(stored)) {
    if (!out[key] || !value || typeof value !== 'object') continue;
    if (typeof value.label === 'string' && value.label.trim() !== '') {
      out[key].label = value.label.trim();
    }
  }
  return out;
}

/**
 * The columns a table should render, in schema order.
 *
 * Only the ones flagged `asColumn`. Locked entries are always included — the tables
 * render Severity and Summary themselves, so hiding them would silently drop a
 * column the configuration has no control over.
 */
export function visibleColumns(columns, hidden = []) {
  const merged = mergeColumns(columns);
  const off = new Set(Array.isArray(hidden) ? hidden : []);
  return COLUMN_KEYS
    .filter((k) => merged[k].locked || !off.has(k))
    .map((k) => ({ key: k, label: merged[k].label, locked: merged[k].locked }));
}

/**
 * The keys an operator has turned OFF, as a validated array.
 *
 * The complement of what `visibleColumns` takes, because "hidden" is the smaller set
 * and the one that actually needs remembering: a new key added to the schema arrives
 * VISIBLE rather than needing an entry to appear. Locked keys are dropped — they
 * cannot be hidden, so a stored entry for one is stale data rather than a preference.
 *
 * Unknown keys survive the call deliberately: an operator may have hidden a key that
 * the ingest contract no longer defines, and silently rewriting their storage on read
 * would be a write they did not ask for. `visibleColumns` ignores anything not in
 * COLUMN_KEYS, so the effect is nil.
 */
export function normaliseHidden(hidden) {
  if (!Array.isArray(hidden)) return [];
  const locked = new Set(COLUMN_DEFAULTS.filter((c) => c.locked).map((c) => c.key));
  const out = [];
  for (const k of hidden) {
    if (typeof k !== 'string' || locked.has(k)) continue;
    if (!out.includes(k)) out.push(k);
  }
  return out;
}

/** The default hidden set: every unlocked key that is not `defaultOn`. */
export function defaultHidden() {
  return COLUMN_DEFAULTS.filter((c) => !c.locked && !c.defaultOn).map((c) => c.key);
}

export const ENRICHED_FIELDS = [
  { key: 'device', label: 'Device', wire: ['EVT_Device', 'device'] },
  { key: 'agent', label: 'Agent', wire: ['EVT_Agent', 'agent'] },
  { key: 'agentOwner', label: 'Agent owner', wire: ['EVT_AgentOwner', 'agentOwner'] },
  { key: 'eventKey', label: 'Event key', wire: ['EVT_EventKey', 'eventKey'] },
  { key: 'environment', label: 'Environment', wire: ['EVT_Environment', 'environment'] },
  // These three were missing, so the column picker offered Identifier, Details and
  // URL and ticking one changed nothing — `configuredColumns` walks this list, and a
  // key with no entry has no cell to render. `toViewEvent` sets all three, so only
  // the accessor was absent.
  //
  // `identifier` is the producer's `EVT_Identifier` (never the generated fallback,
  // which would be noise in a column), `url` is the deep link, and `details` is the
  // long body — the same string `msgCompleteString` carries, under the name an
  // operator is mapping.
  { key: 'identifier', label: 'Identifier', wire: ['EVT_Identifier', 'identifier'] },
  { key: 'details', label: 'Details', wire: ['EVT_Details', 'details'] },
  { key: 'url', label: 'URL', wire: ['EVT_URL', 'url'] },
];

/**
 * The configuration key behind each enriched view field.
 *
 * `ENRICHED_FIELDS` predates this feature and is keyed by the VIEW name (`device`),
 * while the configuration is keyed by the WIRE name (`EVT_Device`) — because that is
 * what an operator is mapping. This is the bridge, in one place, so the two
 * vocabularies cannot drift apart field by field.
 */
export const ENRICHED_WIRE_KEY = {
  device: 'EVT_Device',
  agent: 'EVT_Agent',
  agentOwner: 'EVT_AgentOwner',
  eventKey: 'EVT_EventKey',
  environment: 'EVT_Environment',
  identifier: 'EVT_Identifier',
  details: 'EVT_Details',
  url: 'EVT_URL',
};

// Columns whose value has no natural length bound. Details is the whole body and a
// URL can be anything, so as a `nowrap` cell either would set the width of the
// entire table. The table clamps these and keeps the full value in a tooltip.
export const CLAMPED_COLUMNS = new Set(['details', 'url']);
export function isClampedColumn(key) {
  return CLAMPED_COLUMNS.has(key);
}

/**
 * The enriched columns a table should render, with the CONFIGURED label.
 *
 * Only fields that (a) have a configuration row and (b) are flagged `asColumn`.
 * `EVT_Identifier`, `EVT_Details` and `EVT_URL` are not enriched view fields, so
 * promoting one to a column is stored but not yet rendered — they have no
 * `toViewEvent` accessor. That is a deliberate limit rather than a bug: adding a
 * column means adding a field to the view shape, not just flipping a flag.
 */
/**
 * The enriched columns a table should render, with the CONFIGURED label.
 *
 * `hidden` is the operator's LOCAL visibility list (see `normaliseHidden`), not part
 * of the stored configuration: the label is shared, the visible set is personal.
 *
 * Only fields that have a configuration row and are not hidden. Every entry in
 * ENRICHED_FIELDS has a `toViewEvent` accessor, so anything offered here can actually
 * render — the list and the picker cannot drift apart.
 */
export function configuredColumns(columns, hidden = []) {
  const merged = mergeColumns(columns);
  const off = new Set(Array.isArray(hidden) ? hidden : []);
  const out = [];
  for (const f of ENRICHED_FIELDS) {
    const wireKey = ENRICHED_WIRE_KEY[f.key];
    const cfg = wireKey ? merged[wireKey] : null;
    if (!cfg || off.has(wireKey)) continue;
    out.push({ ...f, label: cfg.label });
  }
  return out;
}

// ---------------------------------------------------------------------------
// Ingest schema
//
// The client carries the DEFAULT contract because the gateway does not ship
// `schemas/` and the form has to render before the first reply. `readFileSync` is
// not available in the browser, so the defaults are a LITERAL here — and
// `lib.test.js` reads the real file from disk and asserts the two agree, which is
// the same guard `COLUMN_KEYS` already has.
//
// Consequence to keep in mind: adding a key to the schema file means editing this
// list too, and the test is what makes that fail rather than silently ship a form
// that cannot offer the new key.
// ---------------------------------------------------------------------------

/**
 * Keys that cannot be removed and cannot stop being required.
 *
 * Mirrors `CORE_KEYS` in the gateway and ingress. The form shows them as fixed rows:
 * every one of them is load-bearing downstream (device + summary IS the record key,
 * severity drives the mapping and the enum, event key is the type column).
 */
export const INGEST_CORE_KEYS = [
  'EVT_Severity',
  'EVT_Summary',
  'EVT_Device',
  'EVT_EventKey',
  'EVT_Agent',
  'EVT_AgentOwner',
];

/** Longest key name accepted by the gateway. */
export const MAX_KEY_LEN = 64;
/** Longest identifier-key selection. */
export const MAX_IDENTIFIER_KEYS = 8;

/** The producer severities, as the schema declares them. */
export const INGEST_SEVERITIES = [
  'CLEAR', 'HARMLESS', 'INFORMATION', 'INDETERMINATE', 'WARNING', 'MINOR', 'MAJOR', 'CRITICAL',
];

/** Human labels for the default keys, matching the published schema titles. */
const INGEST_TITLES = {
  EVT_Device: 'Device/server/host that event is about',
  EVT_EventKey: 'EventKey needed to ensure automations, ownership, handling etc.',
  EVT_Identifier: 'Optional event ID/identifier',
  EVT_Severity: "Events' default/original severity",
  EVT_Summary: 'Event summary',
  EVT_Details: 'Details message',
  EVT_Agent: 'What tool/technology is sending the event',
  EVT_AgentOwner: 'Support team owning the tool sending the event',
  EVT_URL: 'Optional link/deep link to a page with full event details',
  EVT_Environment: 'Optional environment of the event',
};

/**
 * The default contract, in the order the form should present it.
 *
 * Order matters and is not alphabetical: the six core keys first, because they are
 * the ones an operator cannot change and reads the list top-down to understand what
 * the pipeline needs.
 */
export const INGEST_DEFAULT_KEYS = [
  'EVT_Severity',
  'EVT_Summary',
  'EVT_Device',
  'EVT_EventKey',
  'EVT_Agent',
  'EVT_AgentOwner',
  'EVT_Identifier',
  'EVT_Details',
  'EVT_Environment',
  'EVT_URL',
];

/** A key name is usable when it can be a hash field, a cell and a JSON property. */
export function isValidIngestKey(name) {
  return typeof name === 'string'
    && /^EVT_[A-Za-z0-9_]+$/.test(name)
    && name.length <= MAX_KEY_LEN;
}

/** Build a default schema document from the literal key list. */
export function defaultIngestSchema() {
  const properties = {};
  for (const key of INGEST_DEFAULT_KEYS) {
    properties[key] = {
      type: 'string',
      title: INGEST_TITLES[key] || key,
      default: '',
      ...(key === 'EVT_Severity' ? { enum: [...INGEST_SEVERITIES] } : {}),
    };
  }
  return {
    $schema: 'http://json-schema.org/draft-07/schema#',
    title: 'Fire-Watch ingest event',
    type: 'object',
    additionalProperties: true,
    properties,
    required: [...INGEST_CORE_KEYS],
  };
}

/**
 * The contract to render: the STORED document when there is one, else the default.
 *
 * A stored document is used as-is (not merged with the defaults), because it IS the
 * schema: if an operator removed a key, the ingress no longer accepts it, and a form
 * that merged the default back in would let it be re-added without the pipeline
 * ever seeing it. The core six cannot be removed anyway — the validator refuses
 * that — so the only keys missing from a stored document are ones that were
 * genuinely dropped on purpose.
 */
export function resolveIngestSchema(stored, source) {
  if ((source === 'postgres' || source === 'valkey') && stored && stored.properties) return stored;
  return defaultIngestSchema();
}

/** The property names of a schema, in document order. */
export function ingestSchemaKeys(schema) {
  return schema && schema.properties ? Object.keys(schema.properties) : [];
}

/** A one-line description for a key: its title, else the key itself. */
export function ingestKeyLabel(schema, key) {
  const def = schema?.properties?.[key];
  const title = def?.title;
  return typeof title === 'string' && title.trim() !== '' ? title.trim() : key;
}

/**
 * What the identifier hash is currently built from, as one readable string.
 *
 * An empty selection means the legacy identity — the condition key (device +
 * summary) computed by the worker — and the UI must SAY that rather than show an
 * empty list, or an operator cannot tell "nothing selected" from "not loaded".
 */
export function identifierPolicyText(keys) {
  if (!Array.isArray(keys) || keys.length === 0) {
    return 'No hash: the record key stays device + summary (the condition).';
  }
  return `sha256(${keys.join(' + ')}) → event:<32 hex>`;
}


/** gzip marker, matching services/worker/src/event.js. */
const GZ_MARK = '__gz';

/** First non-empty value of the given keys, or undefined. */
function firstPresent(source, names) {
  if (!source || typeof source !== 'object') return undefined;
  for (const name of names) {
    const value = source[name];
    if (value !== undefined && value !== null && value !== '') return value;
  }
  return undefined;
}

/** Display text for a leaf value. Booleans read as yes/no, not true/false. */
function asText(value) {
  if (value === undefined || value === null) return '';
  if (typeof value === 'boolean') return value ? 'yes' : 'no';
  return String(value);
}

/**
 * Display text for a payload field that may still be in the COMPRESSED wire form.
 *
 * The compressed form is an object (`{__gz: "<base64>"}`), and `String({})` is
 * `"[object Object]"` — which is what the All events sheet used to show after a
 * producer sent `EVT_Details`. A compressed field has no meaningful text until it
 * is decoded, so it renders as nothing and the row hides its detail link rather
 * than offering a fold that reveals garbage. `decodePayload` is what actually
 * decodes; this is the guard for every path that did not run it.
 */
function asPayloadText(value) {
  if (isCompressedField(value)) return '';
  if (value !== null && typeof value === 'object') return '';
  return asText(value);
}

/** Parse a timestamp into epoch ms, falling back when it is unusable. */
function asTime(value, fallback) {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value !== '') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return parsed;
  }
  return fallback;
}

/** Positive integer, else the fallback. Rejects 0, negatives and NaN. */
function asCount(value, fallback) {
  const n = typeof value === 'number' ? value : Number.parseInt(String(value ?? ''), 10);
  return Number.isFinite(n) && n > 0 ? n : fallback;
}

/**
 * Map a wire event to its view shape. Never mutates, never throws; a missing
 * payload yields empty strings rather than `undefined`, so a row can never
 * render `undefined` as text.
 *
 * Occurrence fields come from the worker's enrichment when present. Without
 * enrichment a single raw event is its own first and last occurrence with a
 * count of 1 — which is the honest answer, not a guess.
 */
export function toViewEvent(evt) {
  const payload = evt?.payload;
  const fallbackTs = asTime(evt?.brokerTs, asTime(evt?.ts, undefined));

  const view = {
    ...evt,
    // The untouched wire record. The inspector shows this rather than the view
    // event, or every field would appear twice: once as `payload.CIF` and once
    // as the derived `cif`.
    wire: evt,
    summary: asPayloadText(firstPresent(payload, [WIRE_FIELD.summary])),
    // Only a non-empty complete string is worth a disclosure toggle. This is the
    // field that arrives COMPRESSED (`{__gz:…}`) whenever a producer sends a long
    // `EVT_Details`, so it must go through the guard too — otherwise the fold
    // renders the string "[object Object]", which is what the All events sheet
    // showed. Decoding happens in `decodePayload` on the paths that can await;
    // where it did not run, this yields '' and the row simply has no fold.
    msgCompleteString: asPayloadText(firstPresent(payload, [WIRE_FIELD.msgCompleteString])),
    // Order matters: a producer-supplied timestamp wins, then the RECORD's own
    // value, and only then `brokerTs`.
    //
    // `firstSeen` / `lastSeen` on the row are the fold's authoritative episode
    // boundaries. Falling straight through to `fallbackTs` threw them away, and
    // `brokerTs` is rewritten on EVERY delivery — so All events showed a "first
    // occurrence" that advanced with each repeat, and First == Last on a row whose
    // Count was 3. Open alerts read `row.firstSeen` directly and were correct, which
    // is what made the two tabs disagree about the same record.
    firstOccurrence: asTime(
      firstPresent(payload, ['FirstOccurrence', 'firstOccurrence', 'first_occurrence']),
      asTime(evt?.firstOccurrence, fallbackTs),
    ),
    lastOccurrence: asTime(
      firstPresent(payload, ['LastOccurrence', 'lastOccurrence', 'last_occurrence']),
      asTime(evt?.lastOccurrence, asTime(evt?.lastSeen, fallbackTs)),
    ),
    count: asCount(firstPresent(payload, ['Count', 'count']), 1),
    // The record's own repeat counter. The All events table renders `alertCount`
    // because it used to be a ROLLUP column joined in from a separate alert hash;
    // now the row IS the record, so the fold's `count` on the row is the same
    // number and there is nothing to join. Without this the column read `—` on
    // every row whose payload had no producer-side `Count` — i.e. all of them,
    // since the `EVT_*` schema has no such field.
    alertCount: asCount(
      firstPresent(payload, ['Count', 'count']),
      asCount(evt?.count, asCount(evt?.alertCount, null)),
    ),
  };

  // The badge must show the PRODUCER's severity, not the internal one.
  //
  // `severity` is the internal value after the ingress mapped it down onto five
  // levels (docs/event-schema.md §3). A producer never sends `CLOSE` — it sends
  // `CLEAR` — so rendering the mapped value told an operator their event had a
  // severity that does not exist. The original is always preserved in
  // `payload.EVT_Severity`, so prefer it whenever the record came through the
  // `EVT_*` contract.
  //
  // Retirement signals keep their internal name visible through `isRetirement`,
  // which drives the row styling, so the meaning is not lost: the row still dims
  // as a retirement, and the badge says what was actually reported.
  view.displaySeverity = asText(firstPresent(payload, ['EVT_Severity'])) || view.severity;

  for (const field of ENRICHED_FIELDS) {
    view[field.key] = asPayloadText(firstPresent(payload, field.wire));
  }
  // `details` is the same string as `msgCompleteString`, which has already been
  // through the compressed-field guard. Reusing it keeps ONE decode path: a second
  // reading of `payload.msgc` here would render `[object Object]` on the paths that
  // had not decompressed yet.
  view.details = view.msgCompleteString;

  // The event key also lives on the RECORD as `type`, and a close has to fall back
  // to it.
  //
  // An operator close builds its own envelope, and until it copied `type` into
  // `payload.EVT_EventKey` a closed row rendered a blank Event key — while the
  // record's own `type` field held exactly that value. The payload is the primary
  // source (it is what the producer sent), but the record field is the same fact and
  // must be used when the payload has no copy.
  //
  // This also repairs rows closed BEFORE that fix: they are already stored without
  // the field, and re-deriving it on display is cheaper and safer than rewriting
  // history.
  if (!view.eventKey) view.eventKey = asText(evt?.type);
  return view;
}

/**
 * Flatten a record into ordered `[key, value]` pairs for the inspector.
 *
 * Nested objects and arrays are walked with dotted / indexed paths rather than
 * being stringified, because the point of right-clicking is to see the fields
 * *inside* `payload`, not `[object Object]`. `undefined` keys are omitted (an
 * absent field is noise); `null` is shown, because absence and explicit null
 * are different facts.
 */
/**
 * Field names that hold an absolute point in time.
 *
 * The Information panel used to show these raw, which produced a list mixing
 * three formats: `1794319171950` (epoch ms), `2026-11-10T10:00:00.000Z` (ISO) and
 * the human clock used everywhere else in the UI. Comparing two timestamps by eye
 * in that list is the whole reason an operator opens it.
 *
 * Matched by NAME rather than by sniffing values, because a bare number is
 * ambiguous — a count of 1794319171950 and a timestamp of the same value are
 * indistinguishable, and guessing wrong would rewrite a legitimate number.
 */
const TIME_KEYS = new Set([
  'ts', 'timestamp', 'brokerts', 'broker_ts', 'closedat', 'closed_at',
  'firstseen', 'first_seen', 'lastseen', 'last_seen', 'ackedat', 'acked_at',
  'firstoccurrence', 'lastoccurrence', 'closedatms', 'episodestarted',
]);

/** Is this field name a timestamp? Case- and separator-insensitive. */
export function isTimeField(name) {
  if (typeof name !== 'string') return false;
  // Strip separators so `brokerTs`, `broker_ts` and `broker-ts` are one key.
  const flat = name.toLowerCase().replace(/[_.-]/g, '');
  if (TIME_KEYS.has(flat)) return true;
  // A row carries the record's fields TWICE, under two vocabularies: the raw hash
  // fields (`closedAt`, `ackedAt`) and the view fields the gateway derives from them
  // (`alertClosedAt`, `alertAckedAt`). The view names are the ones a record actually
  // shows, because `_row()` maps `closedAt` → `alertClosedAt` in
  // services/ws-gateway/src/valkey.js.
  //
  // Without this the closed timestamp rendered as a raw epoch — `1795722434752` —
  // while `ackedAt` immediately above it rendered as `2026-11-26 20:47:14
  // (1795722434752)`. Two timestamps, two formats, one screen.
  //
  // Stripping the prefix rather than listing the names keeps the rule in one place: a
  // future `alertXxxAt` is covered without another entry, and it cannot drift from
  // the TIME_KEYS set.
  if (flat.startsWith('alert')) return TIME_KEYS.has(flat.slice('alert'.length));
  return false;
}

/**
 * Render a timestamp value as `YYYY-MM-DD HH:MM:SS`, keeping the raw form beside
 * it so nothing is lost.
 *
 * Accepts epoch ms and ISO strings. Returns null when the value is not a usable
 * time, so the caller can fall back to the raw rendering rather than printing
 * "Invalid Date".
 */
export function formatTimeValue(value) {
  if (value === null || value === undefined) return null;

  let ms;
  if (typeof value === 'number') {
    // Seconds vs milliseconds: an epoch in seconds is ~1e9, ms ~1e12. Anything
    // below 1e11 cannot be a millisecond timestamp in this century, so it is
    // read as seconds rather than silently resolving to 1970.
    ms = value < 1e11 ? value * 1000 : value;
  } else if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed === '') return null;
    // A pure-digit string is an epoch, not a date string. `new Date('17...')`
    // would parse it as a year.
    if (/^-?\d+$/.test(trimmed)) {
      const n = Number(trimmed);
      ms = n < 1e11 ? n * 1000 : n;
    } else {
      ms = Date.parse(trimmed);
    }
  } else {
    return null;
  }

  if (!Number.isFinite(ms)) return null;
  const human = formatClock(ms);
  if (!human) return null;
  // The raw value is kept in parentheses: the exact instant still matters when
  // correlating with a producer's log, and hiding it would be a lossy "fix".
  return `${human}  (${value})`;
}

export function recordEntries(record, { formatTimes = true } = {}) {
  const out = [];
  // A cycle is not expected on the wire, but right-clicking a record must never
  // be able to blow the stack — one malformed payload would blank the whole UI.
  const seen = new WeakSet();

  const walk = (value, path) => {
    if (value === undefined) return;
    // A missing record and an empty record both mean "nothing to show"; an
    // entry with a blank key would render as a row of empty cells.
    if (path === '' && value === null) return;
    if (value === null) {
      out.push([path, 'null']);
      return;
    }
    if (typeof value === 'object') {
      if (seen.has(value)) {
        out.push([path, '[circular]']);
        return;
      }
      seen.add(value);
      if (typeof value[GZ_MARK] === 'string') {
        out.push([path, `[gzip, ${value[GZ_MARK].length} base64 chars]`]);
        return;
      }
      if (Array.isArray(value)) {
        if (value.length === 0) out.push([path, '[]']);
        else value.forEach((item, i) => walk(item, `${path}[${i}]`));
        return;
      }
      const keys = Object.keys(value);
      if (keys.length === 0) {
        // Same for a root-level empty object: no key to attach it to.
        if (path !== '') out.push([path, '{}']);
        return;
      }
      for (const k of keys) walk(value[k], path === '' ? k : `${path}.${k}`);
      return;
    }
    // Leaf value. `String(value)` for everything, except a field whose NAME says
    // it is a timestamp — then show the human clock with the raw value kept in
    // parentheses. The leaf key is the last path segment, so `payload.firstSeen`
    // is recognised without the container name mattering.
    if (formatTimes) {
      const leaf = path.slice(path.lastIndexOf('.') + 1).replace(/\[\d+\]$/, '');
      if (isTimeField(leaf)) {
        const pretty = formatTimeValue(value);
        if (pretty) {
          out.push([path, pretty]);
          return;
        }
      }
    }
    out.push([path, String(value)]);
  };
  walk(record, '');
  return dropRedundantId(out);
}

/**
 * Remove `id` from the inspector when it is a duplicate of `key`.
 *
 * They are the same value on every record, because the gateway sets both to the bare
 * record key (`_row()` in services/ws-gateway/src/valkey.js): one record per
 * CONDITION has a single address, so `id` and `key` stop being different things.
 *
 * It is confusing rather than merely redundant. The reader sees `id` and `key` with
 * one value and reasonably asks which one is the identity — and the field they might
 * expect `id` to be is `lastId` (the stream entry id of the newest delivery) or
 * `eventId` (the producer's message id), both of which ARE distinct and both of which
 * sit further down the list.
 *
 * Display-only on purpose. `id` stays on the wire and in the row object because
 * `toViewEvent` and `insertAllEvent` fall back to `e?.key ?? e?.id`, and the delete
 * path carries an id — removing the field itself would be a much larger change for no
 * reader-visible benefit.
 *
 * `id` is kept when there is no `key` at all, which is the one case it still carries
 * information.
 *
 * @param {Array<[string, string]>} entries  the flattened inspector rows
 */
function dropRedundantId(entries) {
  const valueOf = (name) => entries.find(([k]) => k === name)?.[1];
  const key = valueOf('key');
  const id = valueOf('id');
  if (key === undefined || id === undefined || key !== id) return entries;
  return entries.filter(([k]) => k !== 'id');
}

/** Epoch ms → locale clock time, or '' when the value is not a usable time. */
/**
 * Format an epoch-ms value as `YYYY-MM-DD HH:MM:SS`, 24-hour.
 *
 * Deliberately hand-rolled rather than `toLocaleTimeString()`:
 *
 * - `toLocale*` output depends on the browser's locale and OS settings, so two
 *   operators looking at the same alert could see different strings, and the
 *   same page could render differently after a locale change. An operations
 *   board needs one unambiguous format.
 * - The 12-hour clock lost the AM/PM distinction off the edge of a narrow
 *   column, which made 01:05 and 13:05 look identical.
 * - The date was missing entirely, so events from yesterday were
 *   indistinguishable from today's.
 *
 * Local time, not UTC: an operator correlates against the wall clock in front of
 * them. The inspector shows the raw ISO/epoch values for anyone who needs UTC.
 */
export function formatClock(ms) {
  if (!Number.isFinite(ms)) return '';
  const d = new Date(ms);
  if (Number.isNaN(d.getTime())) return '';
  const p = (n, w = 2) => String(n).padStart(w, '0');
  return (
    `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())} ` +
    `${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`
  );
}

/** Severity ranking for sorting and display. Retirement events rank last. */
/**
 * Sort order for the alert table: most urgent first, retirements last.
 *
 * These are the INTERNAL severities. A producer's `MAJOR` arrives as `CRITICAL`
 * and `MINOR`/`INDETERMINATE` as `WARNING`, mapped once in the ingress, so the UI
 * never has to know the source scale.
 */
export const SEVERITY_RANK = {
  FATAL: 0, CRITICAL: 1, WARNING: 2, HARMLESS: 3, CLOSE: 4,
  // `DELETED` ranks last: an erased record is a trail entry, not something to
  // triage, and it must never sort above a live incident.
  DELETED: 5,
};

/**
 * Retirement signals: these end an alert episode rather than starting one.
 *
 * `CLOSED` is included because it is the DISPLAY label an operator close carries.
 * The stored severity is still `CLOSE` (the fold only knows the internal scale), so
 * this accepts both spellings rather than making every caller aware of which side
 * of the pipeline it is holding.
 */
export function isRetirement(severity) {
  return severity === 'CLOSE' || severity === 'HARMLESS' || severity === 'CLOSED';
}

/**
 * A producer's own severity -> the INTERNAL severity whose colour it should use.
 *
 * Mirrors `SEVERITY_MAP` in `services/http-ingress/src/normalise.js`. It exists
 * because the badge's text and its colour come from different places, and the two
 * can disagree on a CLOSED row:
 *
 *   an operator close overwrites `severity` with `CLOSE` but leaves `payload`
 *   untouched, so the badge said **WARNING** in **green** — a colour that belongs
 *   to a different severity than the word next to it. Same shape when a re-read
 *   row carries an older event whose payload is still `MAJOR`.
 *
 * Colour is the primary signal in this table, so it follows whatever severity is
 * actually displayed. A genuine retirement still lands on green: `CLEAR` and
 * `HARMLESS` both map to `CLOSE`, which is the documented retirement colour.
 */
const DISPLAY_TO_COLOUR = {
  FATAL: 'FATAL',
  CRITICAL: 'CRITICAL',
  MAJOR: 'CRITICAL',
  MINOR: 'WARNING',
  WARNING: 'WARNING',
  INDETERMINATE: 'WARNING',
  INFORMATION: 'HARMLESS',
  HARMLESS: 'CLOSE',
  CLEAR: 'CLOSE',
  CLOSE: 'CLOSE',
  // An OPERATOR close. The gateway injects it with the internal `CLOSE` severity
  // but the display label `CLOSED`, so an operator can tell a human-ended incident
  // from a source-sent CLEAR at a glance. Same green as every other retirement.
  CLOSED: 'CLOSE',
  // An operator DELETE. Not a severity at all — an ACTION — so it maps to itself
  // and gets its own colour. Mapping it onto `CLOSE` would say the incident was
  // resolved when it was erased, which is the opposite claim.
  DELETED: 'DELETED',
};

/**
 * The severity whose COLOUR a badge/row should use.
 *
 * `internal` is the stored severity (what the fold and the indexes use); `display`
 * is the label the operator reads. When the label is a known producer value the
 * colour follows it, so the badge can never show the word `WARNING` on a green
 * chip. Anything unrecognised (an empty label, a producer inventing its own value,
 * a legacy record) falls back to the internal severity, which is what the colour
 * classes were defined for.
 *
 * @param {string} internal  stored severity: FATAL | CRITICAL | WARNING | HARMLESS | CLOSE
 * @param {string} [display] the label rendered in the badge
 */
export function colourSeverity(internal, display) {
  const key = typeof display === 'string' ? display.trim().toUpperCase() : '';
  return DISPLAY_TO_COLOUR[key] || internal;
}

/**
 * Resolve the colour scheme actually in effect.
 *
 * `preference` is the user's stored choice ('auto' | 'light' | 'dark');
 * `systemDark` is the OS setting. Pure, so the switch logic is testable without
 * a DOM.
 */
export function resolveTheme(preference, systemDark) {
  if (preference === 'dark' || preference === 'light') return preference;
  return systemDark ? 'dark' : 'light';
}

/** CSS class marking a row with its severity, used by the row-colour mode. */
export function severityRowClass(severity, extra) {
  const base = `row-${String(severity || 'unknown').toLowerCase()}`;
  return extra ? `${base} ${extra}` : base;
}

/**
 * Apply a fold verdict to the local alert map.
 *
 * The UI must honour `applied` or it will show a close/reopen flicker on stale
 * CLOSEs and a count that increments 1000 times a minute
 * (docs/event-lifecycle.md §9).
 *
 * Returns a NEW map; never mutates the input.
 */
/**
 * Fold one `op: alert` frame into the alert map.
 *
 * @param {Map} map
 * @param {object} frame
 * @param {string} frame.key
 * @param {number} frame.applied  1/2 applied, 3 retired, 0/undef ignored
 * @param {object} [frame.event]  the event that caused it, when there is one
 * @param {object} [frame.row]    the alert's CURRENT state from the server:
 *   `{ severity, firstSeen, lastSeen, count, event }`. Sent for a content
 *   duplicate, which has no event of its own — without it a client that never saw
 *   the original has nothing to render a row from.
 */
export function applyAlert(map, { key, applied, event, row }) {
  const next = new Map(map);
  if (applied === 0 || applied === null || applied === undefined) {
    // Stale, backfill, or a DUPLICATE the fold dropped. Duplicates are removed
    // server-side by the (timestamp, id) watermark, so they never reach the
    // counter and must not touch the row here either.
    return next;
  }
  if (applied === 3) {
    next.delete(key);
    return next;
  }
  if (applied === 1 || applied === 2) {
    // 2 is accepted as an alias for 1 so a gateway still running the previous
    // build (which emitted 2 for a coalesced repeat) cannot freeze a row during
    // a rolling update. Both now mean the same thing: the event was applied.
    //
    // A CONTENT duplicate arrives on this same path with NO event of its own: the
    // copy was discarded by the worker, so only the rollup moved. Since a recent
    // change it carries `row`, the server's view of the alert, so even a client
    // that has never seen this key can build the row.
    const prev = next.get(key);

    // A row we have never seen, with no event and no server-supplied state: there
    // is nothing to render — no severity, no summary, no timestamp. Creating one
    // anyway is what produced a `severity: undefined` row, and rendering that
    // threw inside Badge and unmounted the whole tree (the blank page). The next
    // `resync` supplies the real row, so ignoring this frame is safe: `count` is
    // owned by the fold, so only this client is briefly stale.
    if (!prev && !event && !row) return next;

    // The server's row is authoritative where it exists, because it knows the
    // fold's real count. Only its counts are used when we already have the row,
    // so a repeat cannot make the visible count jump around.
    //
    // `row.count` ALREADY INCLUDES this occurrence: the fold incremented it
    // before the gateway read the hash. Adding one on top double-counts — the
    // symptom was a CLEAR followed by a re-send showing Count 2 instead of 1,
    // because the new episode had count 1 and the client made it 2.
    next.set(key, {
      key,
      // Never downgrade a known severity to undefined because a later frame had
      // nothing to read it from.
      severity: event?.severity ?? row?.severity ?? prev?.severity,
      // The gateway's row calls these `firstOccurrence` / `lastOccurrence` (that is
      // the field set the wire has always used for a row), so BOTH spellings are
      // accepted here. Reading only `firstSeen` silently ignored the server's value
      // and fell through to `Date.now()`, which put "First occurrence" at the moment
      // the browser received the frame — different on every reload.
      firstSeen: prev?.firstSeen
        ?? row?.firstOccurrence ?? row?.firstSeen
        ?? event?.brokerTs ?? Date.now(),
    // A repeat IS an occurrence, so lastSeen moves — and it must move FORWARD.
    //
    // THE BUG THIS FIXES. One arrival produces TWO frames: `op: event` (carrying
    // brokerTs) and `op: alert` (usually carrying neither `event` nor `row`). The
    // alert frame used to compute `event?.brokerTs ?? row?.lastSeen ?? Date.now()`,
    // so with neither field it took Date.now() — the CLIENT's clock — and could
    // land BELOW the broker timestamp the event frame had already written. Measured
    // on the deployed app: Last occurrence went 21:51:11 -> 21:51:07 while Count
    // climbed 2 -> 3. A clock that runs backwards is worse than a stale one.
    //
    // The rule is therefore not "prefer the newest field" — it is:
    //
    //   a frame WITH a timestamp  ->  max(prev, event.brokerTs, row.lastSeen)
    //   a frame WITHOUT one       ->  never move backwards, but do advance
    //
    // The second case cannot be `Date.now()` outright (the client clock may trail
    // the broker's by more than an occurrence interval), and it cannot be `prev`
    // either (the column would freeze for the most common frame type). Advancing by
    // a millisecond keeps it strictly increasing and honest: "this happened now,
    // after the previous one".
    lastSeen: (() => {
      const prevSeen = prev?.lastSeen ?? 0;
      const candidates = [event?.brokerTs, row?.lastOccurrence, row?.lastSeen]
        .filter((t) => Number.isFinite(t) && t > 0);
      if (candidates.length > 0) return Math.max(prevSeen, ...candidates);
      // No timestamp in the frame: advance past whatever we have, using the wall
      // clock only when it is actually ahead.
      return Math.max(prevSeen + 1, Date.now());
    })(),
      // The fold's own number when the frame carries it, because a client-side
      // increment can drift. It does NOT double-count: `row.count` is read after
      // the fold applied this arrival, so it already includes it.
      //
      // Measured on the cluster: three identical events showed Count 6, because one
      // arrival produced two frames and BOTH incremented. Preferring the server's
      // authoritative number removes that class of bug outright — two increments
      // can disagree, one number cannot.
      count: row?.count ?? ((prev?.count ?? 0) + 1),
      // The latest applied event is the record worth inspecting: right-clicking
      // an alert row must show the enriched fields of the occurrence that put
      // the row there, not a synthetic merge of every event ever folded in.
      event: event ?? prev?.event ?? row?.event,
    });
    return next;
  }
  return next;
}

/**
 * Insert an event into a bounded, id-sorted list.
 *
 * Sorting is by broker timestamp, not arrival order: cross-worker delivery can
 * invert (docs/frontend.md §4).
 *
 * De-duplication is on `id` **plus `brokerTs`**, not `id` alone. An absorbed
 * repeat keeps the original's id — the copy was never stored, so there is no
 * second record — but it is a distinct ARRIVAL and the tail exists to show
 * arrivals. Deduping on id alone hid every repeat after the first, so two runs of
 * the same probe produced one row. A genuine redelivery carries the same
 * `brokerTs`, so it is still dropped.
 */
export function insertEvent(list, evt, limit) {
  if (!evt?.id) return list;
  const dup = list.some((e) => e.id === evt.id && (e.brokerTs ?? null) === (evt.brokerTs ?? null));
  if (dup) return list;
  const next = [...list, evt];
  next.sort((a, b) => (a.brokerTs ?? 0) - (b.brokerTs ?? 0));
  return next.length > limit ? next.slice(next.length - limit) : next;
}

/**
 * Stable React key for one All-events row.
 *
 * Built from the RECORD KEY plus the arrival timestamp, and it MUST be built the
 * same way everywhere a row is looked up by key — the selection list, the row's
 * `key` prop, and the lookup in the right-click handler.
 *
 * Why not `id`: a live row's `id` is the producer's MESSAGE id while a queried
 * row's `id` is the record key (the gateway sets `id === key` when it reads the
 * hash). Using `id` therefore produced two different keys for one record depending
 * on how the row arrived, so selecting a row and then acting on it could fail to
 * find the row it had just selected.
 *
 * The arrival timestamp stays in the key because two DIFFERENT records can share a
 * `brokerTs` (two conditions reported in the same millisecond) and React requires
 * unique keys. Falling back to `id` keeps rows from an older worker selectable.
 */
export function allEventRowKey(evt) {
  if (!evt) return '';
  return `${evt.key ?? evt.id}@${evt.brokerTs ?? ''}`;
}

/**
 * Append a live event to the All Events list.
 *
 * De-duplicates on the RECORD KEY, not the message id. The two lists answer
 * different questions:
 *
 *   Live events  — "what arrived", so a repeat is a distinct row (same content,
 *                  new message id and arrival time) and belongs on screen.
 *   All events   — "what is STORED", which is one record per CONDITION. Two
 *                  arrivals of the same condition are one row here, because the
 *                  query behind this tab returns one row for them.
 *
 * WHY `key` AND NOT `id`. Those two identities are NOT the same object any more:
 *
 *   a queried row  (gateway `_row()`)        has  id === key === <32-hex>
 *   a live row     (worker's `op: event`)    has  id === <message id>   and
 *                                                 key === <32-hex>
 *
 * De-duplicating on `id` therefore failed to collapse the two, so every record
 * that arrived live AND was later returned by a query appeared TWICE — once with
 * a message id and once with the record key. The same mismatch made the React row
 * keys disagree, so the two copies rendered as separate rows rather than being
 * reconciled.
 *
 * Falling back to `id` keeps a frame from an older worker (which publishes no
 * `key`) from being dropped entirely.
 */
export function insertAllEvent(list, evt, limit) {
  const identity = (e) => e?.key ?? e?.id;
  const incoming = identity(evt);
  if (!incoming) return list;
  if (list.some((e) => identity(e) === incoming)) return list;
  const next = [...list, evt];
  next.sort((a, b) => (a.brokerTs ?? 0) - (b.brokerTs ?? 0));
  return next.length > limit ? next.slice(next.length - limit) : next;
}

/** Exponential backoff with jitter, capped. */
export function backoffDelay(attempt, { base = 500, cap = 30000 } = {}) {
  const exp = Math.min(cap, base * 2 ** Math.max(0, attempt));
  return Math.round(exp * (0.5 + Math.random() * 0.5));
}

/**
 * Does this `bad_op` error mean the SERVER is too old to know an op we send?
 *
 * Only resolvable by redeploying the gateway, so the client has to stop asking
 * rather than retrying forever. This is a deploy-skew case: the frontend bundle
 * and the ws-gateway image are separate artifacts, so a newer page can talk to an
 * older gateway. The symptom without this guard is `bad_op: unknown op resync`
 * every resync interval, and again on every reconnect, for as long as the two
 * versions disagree.
 *
 * Matching on the message text is not ideal, but `bad_op` is generic — it covers
 * any unrecognised op — and the gateway does not distinguish "unknown" from
 * "unsupported". Narrowing to an exact `unknown op <name>` match keeps a genuine
 * malformed-frame bug visible instead of silently disarming the resync.
 *
 * @param {object} frame  an `op: 'error'` frame
 * @param {string} op     the op we sent
 */
export function isUnsupportedOpError(frame, op) {
  if (!frame || frame.op !== 'error' || frame.code !== 'bad_op') return false;
  if (typeof frame.message !== 'string') return false;
  return frame.message.trim() === `unknown op ${op}`;
}


/**
 * Distinct severities present in the All Events rows, for the filter's options.
 *
 * Returns what the operator SEES — `displaySeverity`, the producer's own value —
 * rather than the internal one. The badge renders the producer's name, so an option
 * list of internal names would offer `CLOSE` for rows labelled `CLEAR`; picking what
 * you can see has to work.
 *
 * Derived from the data, not a fixed list: a window of two events should not offer
 * eight severities that match nothing.
 */
export function eventSeverities(events) {
  const set = new Set();
  for (const e of events || []) {
    const sev = e?.displaySeverity || e?.severity;
    if (sev) set.add(sev);
  }
  return [...set].sort();
}

/**
 * Filter the All Events rows.
 *
 * Pure and exported so the matching rules can be tested without a DOM. It
 * searches the fields an operator can actually see plus the summary, because
 * "which switch was flapping last Tuesday" is a free-text question.
 *
 * @param {Array} events   view events (already through `toViewEvent`)
 * @param {string} text    free text, case-insensitive
 * @param {string} severity  exact severity, or '' for all. Matched against the
 *   label the BADGE renders — `displaySeverity`, falling back to the internal one
 *   when the producer sent none.
 *
 *   Matching the internal field as well looked helpful and was not: the option list
 *   is built from displayed labels, so selecting `CRITICAL` matched every row whose
 *   stored severity was CRITICAL — including rows badged `MAJOR`, because MAJOR maps
 *   down to CRITICAL on ingest. The operator picks a value and gets rows showing a
 *   different one, which reads as a broken filter. One label, one meaning.
 */
export function filterEvents(events, text, severity) {
  const needle = String(text || '').trim().toLowerCase();
  const list = events || [];
  const want = String(severity || '');
  const bySeverity = want
    ? list.filter((e) => (e.displaySeverity || e.severity) === want)
    : list;
  if (!needle) return bySeverity;
  return bySeverity.filter((e) => {
    const hay = [
      e.id, e.source, e.type, e.severity, e.displaySeverity,
      e.summary, e.device, e.agent, e.agentOwner, e.eventKey, e.environment,
    ].filter(Boolean).join(' ').toLowerCase();
    return hay.includes(needle);
  });
}

/**
 * The count shown in a tab's badge.
 *
 * Exists because this was a chain of ternaries ending in `: closed.count`, so when
 * the All events tab was added it silently inherited the CLOSED count — the tab
 * showed a number while its table was empty, which reads as a broken query rather
 * than a wrong badge.
 *
 * Explicit per tab, and it THROWS on an unknown id: a new tab must decide what its
 * badge means instead of quietly borrowing another tab's number.
 *
 * @param {string} tabId
 * @param {{alerts:number, events:number, allEvents:number, closed:number}} counts
 */
export function tabBadgeCount(tabId, counts) {
  switch (tabId) {
    case 'alerts': return counts.alerts;
    case 'events': return counts.events;
    // Loaded rows, not a live total: this tab is a bounded query, so its badge is
    // "how many I currently hold".
    case 'all': return counts.allEvents;
    // Loaded rows of the Event Storm query (breaching device+eventKey pairs).
    case 'storm': return counts.storm;
    // `history` has NO badge, by design: its count is a page size the operator
    // chose (50/100/200), not a fact about the system. A number that reports the
    // limit you just set tells you nothing, and it would have to be re-read on
    // every window change to stay honest. A tab whose badge is meaningless is
    // better off without one, so it is absent from the switch AND from the UI.
    default:
      throw new Error(`tabBadgeCount: unknown tab "${tabId}" — give it an explicit count`);
  }
}

/**
 * Visual state of the link between the connection chip and the database chip.
 *
 * `ok` only when BOTH are healthy. That is the whole point of the pair: a socket can
 * be perfectly connected while the gateway cannot read, which is a stale board with a
 * green chip. Showing the combined state on the line means "all connections are fine"
 * is one glance rather than two readings.
 *
 * Three states rather than two, because "not told yet" is not the same as "down".
 * Rendering unknown as red would cry wolf on every page load; rendering it as green
 * would be a lie.
 *
 * @param {string} socket  socket status: idle | connecting | connected | reconnecting | misconfigured
 * @param {boolean|null} db  database health; null means not reported yet
 */
export function linkState(socket, db) {
  // A known-bad socket is BAD, whatever the database says: the browser cannot reach
  // the gateway, so the whole path is down. Reporting `unknown` here would dress a
  // definite failure up as uncertainty.
  if (socket === 'reconnecting' || socket === 'misconfigured') return 'bad';
  // `idle`/`connecting` genuinely are unknown — nothing has been attempted yet.
  if (socket !== 'connected') return 'unknown';
  if (db === null || db === undefined) return 'unknown';
  return db ? 'ok' : 'bad';
}


/** Local datetime input value (`YYYY-MM-DDTHH:MM`) for an epoch. */
export function toDateTimeLocalValue(ms) {
  const d = new Date(ms);
  if (!Number.isFinite(d.getTime())) return '';
  const p = (n) => String(n).padStart(2, '0');
  return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}T${p(d.getHours())}:${p(d.getMinutes())}`;
}

/** Parse a datetime-local value into epoch ms, else NaN. */
export function fromDateTimeLocalValue(value) {
  if (typeof value !== 'string' || value.trim() === '') return NaN;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : NaN;
}

export function isValidHistoryRange(sinceMs, untilMs) {
  return Number.isFinite(sinceMs) && Number.isFinite(untilMs) && sinceMs <= untilMs;
}

/** A duration in milliseconds, for the Report summary. */
export function formatDuration(ms) {
  if (!Number.isFinite(ms) || ms < 0) return '';
  const s = Math.floor(ms / 1000);
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ${m % 60}m`;
  return `${Math.floor(h / 24)}d ${h % 24}h`;
}

/** Percentage of `part` in `total`, 0–100, safe for total 0. */
export function sharePercent(part, total) {
  const n = Number(part) || 0;
  const d = Number(total) || 0;
  if (d <= 0) return 0;
  return Math.round((n / d) * 1000) / 10;
}
