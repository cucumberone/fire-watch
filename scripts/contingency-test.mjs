#!/usr/bin/env node
/**
 * contingency-test.mjs — steady-state ingest check with a full read-back.
 *
 * Posts ONE event every 3 seconds for 15 minutes (300 events), then compares the
 * posted set against Valkey and prints a report.
 *
 * WHY EVERY EVENT IS A DISTINCT CONDITION
 * ---------------------------------------
 * The record model is one hash per condition:
 *
 *   event:<sha256(EVT_Device + 0x1f + EVT_Summary)[0:32]>
 *
 * A repeated summary folds into the SAME record (`count` increments, no second
 * key), so a run of 300 identical events would only ever prove that one record
 * exists with `count: 300`. To verify that every individual event landed, each
 * one carries its own sequence number in `EVT_Summary`, which gives it its own
 * record key. The report then checks each derived key individually:
 *
 *   - the hash exists in Valkey;
 *   - `msg`, `source` and `state` match what was posted;
 *   - `count` is accounted for (normally 1; >1 is reported as a duplicate arrival
 *     after a retried 503, never hidden);
 *   - the key is present in idx:event:all, idx:event:open and idx:source:<device>.
 *
 * Record keys are derived with the SAME modules the ingress and worker use
 * (services/http-ingress/src/normalise.js and services/worker/src/keygen.js),
 * not by re-implementing the hash in this script.
 *
 * HTTP 202 is the only accepted ingest response. 503/429 are retried with a short
 * backoff (matching nginx's retryable contract); 4xx is non-retryable and aborts
 * the run, because a bad token or payload will not improve by repeating it.
 *
 * Usage
 * -----
 *   node scripts/contingency-test.mjs
 *   node scripts/contingency-test.mjs --url http://192.168.50.2:30900/events
 *   node scripts/contingency-test.mjs --namespace fire-watch-lab
 *   node scripts/contingency-test.mjs --interval 1 --duration 1 --wait 30
 *
 * Configuration
 * -------------
 *   --url URL          ingest endpoint (default: INGEST_URL, INGEST_HOST, or a
 *                      node address discovered through kubectl)
 *   --token T          ingest token (default: FW_INGEST_TOKEN or .env)
 *   --namespace NS     Kubernetes namespace (default: --namespace, NAMESPACE,
 *                      .env NAMESPACE, then auto-detected from Valkey pods)
 *   --pod POD          Valkey pod; otherwise the current master is found via ROLE
 *   --interval SEC     seconds between events (default 3)
 *   --duration MIN     run duration in minutes (default 15)
 *   --wait SEC         seconds to wait for the stream/workers to settle (default 60)
 *
 * The Valkey password is not read locally: valkey-cli runs inside the Valkey pod
 * and uses that container's own VALKEY_PASSWORD environment variable.
 */
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { execFileSync } from 'node:child_process';

const ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');

const DEFAULTS = {
  intervalSec: 3,
  durationMin: 15,
  waitSec: 60,
  nodePort: 30900,
  device: 'contingency-device',
  eventKey: 'contingency.test',
  agent: 'ContingencyTest',
  agentOwner: 'AM-000001',
  environment: 'contingency',
  maxAttempts: 4,
};

const RETRYABLE_HTTP = new Set([429, 503]);
const FATAL_HTTP = new Set([400, 401, 404, 405, 413]);

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function fail(msg) {
  process.stderr.write(`contingency-test: ${msg}\n`);
  process.exit(2);
}

function readDotEnv() {
  try {
    const out = {};
    for (const line of readFileSync(join(ROOT, '.env'), 'utf8').split('\n')) {
      const m = /^\s*([A-Z0-9_]+)\s*=\s*(.*)$/.exec(line);
      if (m) out[m[1]] = m[2].trim().replace(/^["']|["']$/g, '');
    }
    return out;
  } catch {
    return {};
  }
}

function parseArgs(argv) {
  const cfg = { ...DEFAULTS, url: null, token: null, namespace: null, pod: null };
  const next = (i, flag) => {
    const v = argv[i + 1];
    if (v === undefined) fail(`${flag} needs a value`);
    return v;
  };

  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i];
    switch (a) {
      case '--url': cfg.url = next(i, a); i += 1; break;
      case '--token': cfg.token = next(i, a); i += 1; break;
      case '--namespace': cfg.namespace = next(i, a); i += 1; break;
      case '--pod': cfg.pod = next(i, a); i += 1; break;
      case '--interval': cfg.intervalSec = Number(next(i, a)); i += 1; break;
      case '--duration': cfg.durationMin = Number(next(i, a)); i += 1; break;
      case '--wait': cfg.waitSec = Number(next(i, a)); i += 1; break;
      case '-h':
      case '--help':
        usage();
        process.exit(0);
        break;
      default:
        fail(`unknown argument: ${a}`);
    }
  }

  if (!Number.isFinite(cfg.intervalSec) || cfg.intervalSec <= 0) {
    fail('--interval must be a positive number of seconds');
  }
  if (!Number.isFinite(cfg.durationMin) || cfg.durationMin <= 0) {
    fail('--duration must be a positive number of minutes');
  }
  if (!Number.isFinite(cfg.waitSec) || cfg.waitSec < 0) {
    fail('--wait must be >= 0 seconds');
  }
  return cfg;
}

function usage() {
  process.stdout.write(
    'contingency-test.mjs — post 1 event every 3 s for 15 min, then verify Valkey\n\n' +
    '  --url URL          ingest endpoint (default: INGEST_URL/INGEST_HOST or kubectl)\n' +
    '  --token T          ingest token (default: FW_INGEST_TOKEN or .env)\n' +
    '  --namespace NS     Kubernetes namespace (default: auto-detected)\n' +
    '  --pod POD          Valkey pod (default: current master found via ROLE)\n' +
    '  --interval SEC     seconds between events (default 3)\n' +
    '  --duration MIN     duration in minutes (default 15)\n' +
    '  --wait SEC         seconds to wait for workers/stream after sending (default 60)\n\n' +
    'Default run: 300 events (15 min / 3 s). Each event is a distinct condition, so\n' +
    'the report can verify every expected event:<key> record individually.\n',
  );
}

// --------------------------------------------------------------------- kubectl
function kubectl(args, opts = {}) {
  return execFileSync('kubectl', args, {
    encoding: 'utf8',
    timeout: 30000,
    maxBuffer: 64 * 1024 * 1024,
    ...opts,
  });
}

function kubectlLines(args) {
  const out = kubectl(args);
  return out.split('\n').map((s) => s.trim()).filter(Boolean);
}

function listValkeyPods(ns) {
  try {
    return kubectlLines([
      '-n', ns, 'get', 'pods', '-l', 'app.kubernetes.io/name=valkey',
      '-o', 'jsonpath={range .items[*]}{.metadata.name}{"\\n"}{end}',
    ]);
  } catch {
    return [];
  }
}

function resolveNamespace(explicit, dotenv) {
  const candidates = [];
  if (explicit) {
    candidates.push(explicit);
  } else {
    if (process.env.NAMESPACE) candidates.push(process.env.NAMESPACE);
    if (dotenv.NAMESPACE) candidates.push(dotenv.NAMESPACE);
    candidates.push('fire-watch');
  }

  for (const ns of [...new Set(candidates)]) {
    if (listValkeyPods(ns).length > 0) return ns;
  }

  // An explicit namespace that has no Valkey pods is an error, not a hint.
  if (explicit) return null;

  // The microk8s-lab overlay deploys into its own namespace, so the committed
  // .env's fire-watch name does not always match the cluster in front of us.
  try {
    const namespaces = [...new Set(kubectlLines([
      'get', 'pods', '-A', '-l', 'app.kubernetes.io/name=valkey',
      '-o', 'jsonpath={range .items[*]}{.metadata.namespace}{"\\n"}{end}',
    ]))];
    if (namespaces.length === 1) return namespaces[0];
    if (namespaces.length > 1) {
      fail(`Valkey pods found in multiple namespaces (${namespaces.join(', ')}); pass --namespace`);
    }
  } catch {
    // fall through to the error below
  }
  return null;
}

/**
 * Run valkey-cli inside the Valkey pod.
 *
 * The pod already has VALKEY_PASSWORD from the fire-watch-valkey Secret, so the
 * password never has to be read from .env or passed on a command line. With
 * `input` given and no positional args, valkey-cli reads commands from stdin.
 */
function valkeyCli(ns, pod, args = [], { input } = {}) {
  const argv = ['-n', ns, 'exec'];
  if (input !== undefined) argv.push('-i');
  argv.push(
    pod, '-c', 'valkey', '--',
    'sh', '-c', 'exec valkey-cli -p 6379 --no-auth-warning -a "$VALKEY_PASSWORD" --raw "$@"',
    'sh',
    ...args,
  );
  return kubectl(argv, input !== undefined ? { input } : {});
}

function findValkeyMaster(ns, explicitPod) {
  if (explicitPod) return explicitPod;

  const pods = listValkeyPods(ns);
  if (pods.length === 0) {
    fail(`no Valkey pods found in namespace ${ns} (try --namespace fire-watch-lab)`);
  }
  for (const pod of pods) {
    try {
      const role = valkeyCli(ns, pod, ['ROLE']).trim().split('\n')[0].trim().toLowerCase();
      if (role.startsWith('master')) return pod;
    } catch {
      // try the next pod
    }
  }
  fail(`could not find a Valkey master among: ${pods.join(', ')}`);
  return null;
}

function readInt(ns, pod, args) {
  try {
    const out = valkeyCli(ns, pod, args).trim();
    if (!out) return null;
    const first = out.split('\n')[0].trim();
    const n = Number(first);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}

function readPending(ns, pod) {
  try {
    const out = valkeyCli(ns, pod, ['XPENDING', 'fw:stream:ingest', 'workers']).trim();
    const first = out.split('\n')[0].trim();
    const n = Number(first);
    return Number.isFinite(n) ? n : null;
  } catch {
    return null;
  }
}

// -------------------------------------------------------------------- endpoint
function resolveToken(cfg, dotenv) {
  return cfg.token || process.env.FW_INGEST_TOKEN || dotenv.FW_INGEST_TOKEN || '';
}

async function resolveEndpoint(cfg, dotenv) {
  if (cfg.url) return cfg.url;

  const dotenvUrl = process.env.INGEST_URL || dotenv.INGEST_URL;
  if (dotenvUrl) return dotenvUrl;

  const port = Number(process.env.INGEST_NODEPORT || dotenv.INGEST_NODEPORT) || cfg.nodePort;
  const host = process.env.INGEST_HOST || dotenv.INGEST_HOST;
  const candidates = [];
  if (host) candidates.push(`http://${host}:${port}/events`);

  try {
    const ips = kubectlLines([
      'get', 'nodes',
      '-o', 'jsonpath={range .items[*]}{.status.addresses[?(@.type=="InternalIP")].address}{"\\n"}{end}',
    ]);
    for (const ip of ips) {
      const url = `http://${ip}:${port}/events`;
      if (!candidates.includes(url)) candidates.push(url);
    }
  } catch {
    // kubectl unavailable; handled below
  }

  if (candidates.length === 0) {
    fail(
      'cannot determine the ingest endpoint.\n' +
      '  Set INGEST_HOST or INGEST_URL, or pass --url http://<node>:30900/events',
    );
  }

  for (const url of candidates) {
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Ingest-Token': 'probe' },
        body: '{}',
        signal: AbortSignal.timeout(4000),
      });
      if ([401, 400, 202].includes(res.status)) return url;
    } catch {
      // try next candidate
    }
  }

  fail(
    'no reachable ingest endpoint. Tried:\n' +
    candidates.map((u) => `  ${u}`).join('\n') +
    '\n  Check: kubectl -n <namespace> get svc http-ingress',
  );
  return null;
}

// ---------------------------------------------------------------------- events
function buildEventSet(total, runId, cfg) {
  const width = String(total).length;
  const events = [];
  for (let i = 0; i < total; i += 1) {
    const seq = String(i + 1).padStart(width, '0');
    events.push({
      EVT_Device: cfg.device,
      EVT_EventKey: cfg.eventKey,
      EVT_Identifier: `contingency-${runId}-${seq}`,
      EVT_Severity: 'WARNING',
      EVT_Summary: `Contingency test ${seq}/${total} run ${runId}`,
      EVT_Details: `Contingency load test event ${i + 1} of ${total} (run ${runId})`,
      EVT_Agent: cfg.agent,
      EVT_AgentOwner: cfg.agentOwner,
      EVT_Environment: cfg.environment,
    });
  }
  return events;
}

async function postWithRetry(url, token, payload, maxAttempts) {
  let attempts = 0;
  let status = null;
  let body = '';
  let error = null;
  let latencyMs = 0;

  while (attempts < maxAttempts) {
    attempts += 1;
    const started = Date.now();
    try {
      const res = await fetch(url, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Ingest-Token': token },
        body: JSON.stringify(payload),
        signal: AbortSignal.timeout(30000),
      });
      latencyMs = Date.now() - started;
      status = res.status;
      body = await res.text();
      if (status === 202) return { status, body, attempts, latencyMs, error: null };
      if (!RETRYABLE_HTTP.has(status)) return { status, body, attempts, latencyMs, error: null };
    } catch (err) {
      latencyMs = Date.now() - started;
      const cause = err?.cause;
      error = cause?.code || cause?.errno || cause?.message || err?.message || String(err);
      status = null;
      body = String(err);
    }
    if (attempts < maxAttempts) await sleep(500 * attempts);
  }
  return { status, body, attempts, latencyMs, error };
}

// ------------------------------------------------------------------ validation
/**
 * One EVAL checks every expected record and all three index memberships.
 *
 * Missing hash fields come back as Lua `false` from HMGET; they are coalesced to
 * '' so the JSON reply has no nulls in an array and the caller can compare it
 * against the expected strings directly. The script is passed as a single argv
 * element (never through a shell string), so quoting cannot corrupt it.
 */
const VERIFY_LUA = `
local out = {}
for i = 4, #KEYS do
  local k = KEYS[i]
  local bare = string.sub(k, 7)
  local f = redis.call('HMGET', k, 'msg', 'source', 'state', 'count', 'lastSeen')
  out[#out + 1] = {
    key = bare,
    exists = redis.call('EXISTS', k),
    msg = f[1] or '',
    source = f[2] or '',
    state = f[3] or '',
    count = f[4] or '',
    lastSeen = f[5] or '',
    all = redis.call('ZSCORE', KEYS[1], bare) or '',
    open = redis.call('ZSCORE', KEYS[2], bare) or '',
    src = redis.call('ZSCORE', KEYS[3], bare) or '',
  }
end
return cjson.encode(out)
`;

function verifyRecords(ns, pod, cfg, expected) {
  const keys = expected.map((e) => e.key);
  const out = valkeyCli(ns, pod, [
    'EVAL', VERIFY_LUA,
    String(3 + keys.length),
    'idx:event:all', 'idx:event:open', `idx:source:${cfg.device}`,
    ...keys.map((k) => `event:${k}`),
  ]).trim();
  let rows;
  try {
    rows = JSON.parse(out);
  } catch {
    throw new Error(`could not parse Valkey verification reply: ${out.slice(0, 200)}`);
  }
  if (!Array.isArray(rows)) throw new Error('Valkey verification reply was not an array');

  const byKey = new Map(rows.map((r) => [r.key, r]));
  const result = {
    missing: [],
    fieldProblems: [],
    countAnomalies: [],
    allMissing: [],
    openMissing: [],
    srcMissing: [],
  };

  for (const e of expected) {
    const r = byKey.get(e.key);
    // Index membership is checked for every expected key, including records
    // missing from storage: counting only the records that exist would report a
    // misleading "300/300 in idx:event:all" when four records are absent.
    if (!r || typeof r.all !== 'string' || r.all === '') result.allMissing.push(e.key);
    if (!r || typeof r.open !== 'string' || r.open === '') result.openMissing.push(e.key);
    if (!r || typeof r.src !== 'string' || r.src === '') result.srcMissing.push(e.key);

    if (!r || Number(r.exists) !== 1) {
      result.missing.push(e);
      continue;
    }
    if (r.msg !== e.expectedMsg || r.source !== e.expectedSource || r.state !== 'open') {
      result.fieldProblems.push({
        key: e.key,
        expected: { msg: e.expectedMsg, source: e.expectedSource, state: 'open' },
        got: { msg: r.msg, source: r.source, state: r.state },
      });
      continue;
    }
    const count = Number(r.count);
    if (!Number.isFinite(count) || count < 1) {
      result.fieldProblems.push({
        key: e.key,
        expected: { count: '>= 1' },
        got: { count: r.count },
      });
    } else if (count !== 1) {
      result.countAnomalies.push({ key: e.key, count });
    }
  }
  return result;
}

function latencyStats(values) {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const sum = sorted.reduce((a, b) => a + b, 0);
  const at = (p) => sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))];
  return {
    min: sorted[0],
    avg: Math.round(sum / sorted.length),
    p95: at(0.95),
    max: sorted[sorted.length - 1],
  };
}

function fmtDuration(ms) {
  const total = Math.max(0, Math.round(ms / 1000));
  const m = Math.floor(total / 60);
  const s = total % 60;
  if (m === 0) return `${s}s`;
  return `${m}m ${String(s).padStart(2, '0')}s`;
}

// ----------------------------------------------------------------------- main
async function main() {
  const cfg = parseArgs(process.argv.slice(2));
  const dotenv = readDotEnv();

  const token = resolveToken(cfg, dotenv);
  if (!token) {
    fail('no ingest token: set FW_INGEST_TOKEN, pass --token, or put it in .env');
  }

  const namespace = resolveNamespace(cfg.namespace, dotenv);
  if (!namespace) {
    fail(
      'could not find the fire-watch namespace.\n' +
      '  The Valkey pods are matched by app.kubernetes.io/name=valkey.\n' +
      '  Pass --namespace <ns> if the cluster context is not the intended one.',
    );
  }

  const master = findValkeyMaster(namespace, cfg.pod);
  const url = await resolveEndpoint(cfg, dotenv);

  // Derive record keys with the real ingress/worker code, not a second hash.
  const { fromUpstream } = await import('../services/http-ingress/src/normalise.js');
  const { bareKeyFor } = await import('../services/worker/src/keygen.js');

  const intervalMs = cfg.intervalSec * 1000;
  const durationMs = cfg.durationMin * 60 * 1000;
  const total = Math.max(1, Math.ceil(durationMs / intervalMs));
  const runId = process.env.RUN_ID || Date.now().toString(36);

  const events = buildEventSet(total, runId, cfg);
  const expectedAll = events.map((evt) => {
    const canonical = fromUpstream(evt);
    return {
      key: bareKeyFor(canonical),
      expectedMsg: canonical.payload.msg,
      expectedSource: canonical.source,
      summary: evt.EVT_Summary,
      raw: evt,
    };
  });
  const uniqueKeys = new Set(expectedAll.map((e) => e.key));
  if (uniqueKeys.size !== expectedAll.length) {
    fail(`generated ${expectedAll.length} events but only ${uniqueKeys.size} unique record keys`);
  }

  process.stdout.write(
    `contingency-test: run=${runId}\n` +
    `  endpoint : ${url}\n` +
    `  valkey   : ${namespace}/${master} (master)\n` +
    `  plan     : ${total} events, 1 every ${cfg.intervalSec}s for ${cfg.durationMin}m` +
      ` (send window ${fmtDuration((total - 1) * intervalMs)})\n` +
    `  records  : ${uniqueKeys.size} distinct event:<key> expected\n` +
    `  waiting ${total * cfg.intervalSec}s to finish the run...\n\n`,
  );

  const baseline = {
    zcardAll: readInt(namespace, master, ['ZCARD', 'idx:event:all']),
    ingestLen: readInt(namespace, master, ['XLEN', 'fw:stream:ingest']),
    dlqLen: readInt(namespace, master, ['XLEN', 'fw:stream:dlq']),
  };

  const results = [];
  const statusCounts = new Map();
  const latencies = [];
  let totalAttempts = 0;
  let retries = 0;
  let abortedReason = null;
  let fatal = false;

  const startedAt = Date.now();

  for (let i = 0; i < total; i += 1) {
    const due = startedAt + i * intervalMs;
    const wait = due - Date.now();
    if (wait > 0) await sleep(wait);

    const exp = expectedAll[i];
    const res = await postWithRetry(url, token, exp.raw, cfg.maxAttempts);
    totalAttempts += res.attempts;
    retries += res.attempts - 1;
    if (res.latencyMs > 0) latencies.push(res.latencyMs);

    const label = res.status === null ? 'NET_ERR' : String(res.status);
    statusCounts.set(label, (statusCounts.get(label) || 0) + 1);
    const accepted = res.status === 202;
    results.push({
      index: i,
      key: exp.key,
      expectedMsg: exp.expectedMsg,
      expectedSource: exp.expectedSource,
      status: res.status,
      statusLabel: label,
      attempts: res.attempts,
      latencyMs: res.latencyMs,
      body: res.body,
      error: res.error,
      accepted,
    });

    const pad = String(i + 1).padStart(String(total).length);
    const time = new Date().toISOString().slice(11, 19);
    process.stdout.write(
      `[${pad}/${total}] ${time} HTTP ${label}` +
      (res.attempts > 1 ? ` (${res.attempts} attempts)` : '') +
      ` key=${exp.key}` +
      (accepted ? '' : ` ${String(res.body || res.error || '').slice(0, 160)}`) +
      '\n',
    );

    if (!accepted && res.status !== null && FATAL_HTTP.has(res.status)) {
      fatal = true;
      abortedReason = `aborted on non-retryable HTTP ${res.status} at event ${i + 1}: ` +
        String(res.body || '').slice(0, 200);
      break;
    }
  }

  if (!fatal) {
    const endAt = startedAt + durationMs;
    if (Date.now() < endAt) await sleep(endAt - Date.now());
  }
  const sendFinishedAt = Date.now();

  // ---- settle: wait until every attempted record (and its indexes) is present
  const expected = results.map((r) => ({
    key: r.key,
    expectedMsg: r.expectedMsg,
    expectedSource: r.expectedSource,
  }));
  let verification = {
    missing: expected.map((e) => e),
    fieldProblems: [],
    countAnomalies: [],
    allMissing: [],
    openMissing: [],
    srcMissing: [],
  };
  const drainStarted = Date.now();
  const deadline = drainStarted + cfg.waitSec * 1000;
  let backlog = null;
  let pending = null;

  if (expected.length > 0) {
    while (true) {
      try {
        verification = verifyRecords(namespace, master, cfg, expected);
      } catch (err) {
        verification = {
          missing: expected.slice(),
          fieldProblems: [],
          countAnomalies: [],
          allMissing: [],
          openMissing: [],
          srcMissing: [],
          verifyError: String(err),
        };
      }
      backlog = readInt(namespace, master, ['XLEN', 'fw:stream:ingest']);
      pending = readPending(namespace, master);

      const settled = verification.missing.length === 0
        && verification.fieldProblems.length === 0
        && verification.allMissing.length === 0
        && verification.openMissing.length === 0
        && verification.srcMissing.length === 0;
      if (settled || verification.verifyError || Date.now() >= deadline) break;
      await sleep(1500);
    }
  }
  const drainMs = Date.now() - drainStarted;

  const after = {
    zcardAll: readInt(namespace, master, ['ZCARD', 'idx:event:all']),
    ingestLen: readInt(namespace, master, ['XLEN', 'fw:stream:ingest']),
    dlqLen: readInt(namespace, master, ['XLEN', 'fw:stream:dlq']),
    pending,
  };
  const finishedAt = Date.now();

  // ---- report ------------------------------------------------------------
  const acceptedCount = results.filter((r) => r.accepted).length;
  const failedResults = results.filter((r) => !r.accepted);
  const lats = latencyStats(latencies);

  const reasons = [];
  if (results.length !== total) {
    reasons.push(`only ${results.length}/${total} events were attempted`);
  }
  if (failedResults.length > 0) {
    reasons.push(`${failedResults.length} event(s) did not receive HTTP 202`);
  }
  if (verification.missing.length > 0) {
    reasons.push(`${verification.missing.length} record(s) missing from Valkey`);
  }
  if (verification.fieldProblems.length > 0) {
    reasons.push(`${verification.fieldProblems.length} record(s) have mismatched fields`);
  }
  if (verification.allMissing.length > 0) {
    reasons.push(`${verification.allMissing.length} record(s) absent from idx:event:all`);
  }
  if (verification.openMissing.length > 0) {
    reasons.push(`${verification.openMissing.length} record(s) absent from idx:event:open`);
  }
  if (verification.srcMissing.length > 0) {
    reasons.push(`${verification.srcMissing.length} record(s) absent from idx:source:${cfg.device}`);
  }
  if (verification.verifyError) {
    reasons.push(`Valkey verification failed: ${verification.verifyError}`);
  }

  const notes = [];
  if (verification.countAnomalies.length > 0) {
    notes.push(
      `${verification.countAnomalies.length} record(s) have count != 1 ` +
      '(duplicate arrival — expected only when a 503 was retried after the write landed)',
    );
  }
  if (baseline.dlqLen !== null && after.dlqLen !== null && after.dlqLen > baseline.dlqLen) {
    notes.push(`fw:stream:dlq grew from ${baseline.dlqLen} to ${after.dlqLen}`);
  }
  if (after.ingestLen !== null && after.ingestLen > 0) {
    notes.push(`fw:stream:ingest still holds ${after.ingestLen} entr${after.ingestLen === 1 ? 'y' : 'ies'}`);
  }
  if (after.pending !== null && after.pending > 0) {
    notes.push(`consumer group workers still has ${after.pending} pending entr${after.pending === 1 ? 'y' : 'ies'}`);
  }

  const pass = reasons.length === 0;

  const line = '='.repeat(68);
  process.stdout.write(`\n${line}\n  FIRE-WATCH CONTINGENCY TEST REPORT\n${line}\n`);
  process.stdout.write(`Run ID             : ${runId}\n`);
  process.stdout.write(`Started            : ${new Date(startedAt).toISOString()}\n`);
  process.stdout.write(`Finished           : ${new Date(finishedAt).toISOString()}\n`);
  process.stdout.write(`Wall time          : ${fmtDuration(finishedAt - startedAt)}\n`);
  process.stdout.write(`Endpoint           : ${url}\n`);
  process.stdout.write(`Valkey master      : ${namespace}/${master}\n`);
  process.stdout.write(`Namespace          : ${namespace}\n`);
  process.stdout.write(`Device / event key : ${cfg.device} / ${cfg.eventKey}\n`);

  process.stdout.write('\nINGEST\n');
  process.stdout.write(`  Planned events        ${total}\n`);
  process.stdout.write(`  Attempted events      ${results.length}\n`);
  process.stdout.write(`  Accepted (HTTP 202)   ${acceptedCount}\n`);
  process.stdout.write(`  Non-202 final         ${failedResults.length}\n`);
  process.stdout.write(`  Total POST attempts   ${totalAttempts}\n`);
  process.stdout.write(`  Retries               ${retries}\n`);
  process.stdout.write(`  HTTP status breakdown : ${[...statusCounts.entries()].sort().map(([k, v]) => `${k}×${v}`).join(', ') || '(none)'}\n`);
  if (lats) {
    process.stdout.write(
      `  POST latency (ms)     min ${lats.min} / avg ${lats.avg} / p95 ${lats.p95} / max ${lats.max}\n`,
    );
  }
  if (abortedReason) process.stdout.write(`  Aborted               : ${abortedReason}\n`);

  process.stdout.write('\nVALKEY COMPARISON\n');
  process.stdout.write(`  Expected records      ${expected.length}\n`);
  process.stdout.write(`  Found in Valkey       ${expected.length - verification.missing.length}\n`);
  process.stdout.write(`  Missing               ${verification.missing.length}\n`);
  process.stdout.write(`  Field mismatches      ${verification.fieldProblems.length}\n`);
  process.stdout.write(`  count != 1            ${verification.countAnomalies.length}\n`);
  process.stdout.write(`  In idx:event:all      ${expected.length - verification.allMissing.length}/${expected.length}\n`);
  process.stdout.write(`  In idx:event:open     ${expected.length - verification.openMissing.length}/${expected.length}\n`);
  process.stdout.write(`  In idx:source         ${expected.length - verification.srcMissing.length}/${expected.length}\n`);
  process.stdout.write(`  Drain wait            ${fmtDuration(drainMs)}\n`);
  process.stdout.write(`  Stream backlog        XLEN fw:stream:ingest = ${after.ingestLen ?? 'unknown'}\n`);
  process.stdout.write(`  Dead letter           XLEN fw:stream:dlq    = ${after.dlqLen ?? 'unknown'}\n`);
  process.stdout.write(`  Pending (workers)     ${after.pending ?? 'unknown'}\n`);
  if (baseline.zcardAll !== null && after.zcardAll !== null) {
    const delta = after.zcardAll - baseline.zcardAll;
    process.stdout.write(
      `  idx:event:all size    ${baseline.zcardAll} -> ${after.zcardAll} (${delta >= 0 ? '+' : ''}${delta})\n`,
    );
  }

  if (verification.missing.length > 0) {
    process.stdout.write(`\nMISSING RECORDS (first ${Math.min(10, verification.missing.length)} of ${verification.missing.length})\n`);
    for (const e of verification.missing.slice(0, 10)) {
      process.stdout.write(`  event:${e.key}  device=${e.expectedSource}  summary="${e.expectedMsg}"\n`);
    }
  }
  if (verification.fieldProblems.length > 0) {
    process.stdout.write(`\nFIELD MISMATCHES (first ${Math.min(10, verification.fieldProblems.length)} of ${verification.fieldProblems.length})\n`);
    for (const p of verification.fieldProblems.slice(0, 10)) {
      process.stdout.write(
        `  event:${p.key}  expected=${JSON.stringify(p.expected)}  got=${JSON.stringify(p.got)}\n`,
      );
    }
  }
  if (failedResults.length > 0) {
    process.stdout.write(`\nFAILED POSTS (first ${Math.min(10, failedResults.length)} of ${failedResults.length})\n`);
    for (const r of failedResults.slice(0, 10)) {
      process.stdout.write(
        `  #${r.index + 1} HTTP ${r.statusLabel} after ${r.attempts} attempt(s) ` +
        `key=${r.key} ${String(r.body || r.error || '').slice(0, 200)}\n`,
      );
    }
  }
  if (notes.length > 0) {
    process.stdout.write('\nNOTES\n');
    for (const n of notes) process.stdout.write(`  - ${n}\n`);
  }

  process.stdout.write(`\nVERDICT: ${pass ? 'PASS' : 'FAIL'}`);
  if (pass) {
    process.stdout.write(` — all ${acceptedCount} posted events are present in Valkey.\n`);
  } else {
    process.stdout.write(`\n  ${reasons.map((r) => `- ${r}`).join('\n  ')}\n`);
  }

  if (after.ingestLen !== null && after.ingestLen > 0) {
    process.stdout.write(`Stream backlog after the run: ${after.ingestLen} (see notes).\n`);
  }

  process.exitCode = pass ? 0 : 1;
}

main().catch((err) => {
  process.stderr.write(`contingency-test: ${err?.stack || err}\n`);
  process.exit(1);
});
