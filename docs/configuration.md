# Configuration

The seven configuration pages, reached from the **Configuration** submenu in the left navigation rail:

1. **Data to columns** — maps each `EVT_*` key the ingress accepts onto the name
   shown in the GUI.
2. **Ingest schema** — which `EVT_*` keys are accepted and which keys mint the
   record identity.
3. **Severity colours** — the shared badge/row palette.
4. **Event retention** — the shared TTL for event-record keys, entered in days.
5. **History retention** — PostgreSQL delivery-history retention, entered in days
   (default 365). The nightly retention job deletes older history rows. Also holds
   the history capacity guard (`configuration.retention.history_max_bytes`, default
   80 MiB) that the `history-writer` applies before the 100 MiB volume fills.
6. **Journal** — per-incident note cap (`configuration.retention.journal_max_entries`,
   default 200). Notes themselves expire with the event-retention window.
7. **Event Storm** — per-`(EVT_Device, EVT_EventKey)` storm protection settings used
   by the HTTP ingress.

**Visibility is NOT here.** Which columns an operator sees is a per-browser setting,
chosen from the **column picker** in the header (§10.1) and stored in
`localStorage`. This page edits the shared column **names** only. What a header is *called* is a team convention — two operators should
not disagree about that — while which columns an individual wants on screen is
their own business. Storing the two together was the original mistake: one
operator's rename silently changed everyone's visible set.

## 1. Global, not per-user

The configuration lives in PostgreSQL in the `configuration` schema (see §14) and is
broadcast on change, so **every user of this Fire-Watch sees one set of columns**.

A per-browser preference would mean two operators looking at the same incident and
seeing different columns, with no way to tell whose view was the intended one. That
is the opposite of what a board is for, so the choice was not offered.

| | |
|---|---|
| Storage | PostgreSQL `configuration.columns` (`event_key` PK, `label`, `as_column`, `locked`, `updated_at`) |
| Lifetime | **no expiry** — rows persist until rewritten or deleted by an operator configuration save |
| Who writes | the gateway (`op: setColumns`), after validating against the schema |
| Who reads | the frontend, via `op: columns` on every connect |

**No expiry** is deliberate. Configuration that expired would silently revert every
column name to its default on some later day — indistinguishable from a lost edit,
and only noticeable during an incident when someone wonders why the headers changed.

## 2. An empty store means "all defaults"

`mergeColumns()` overlays whatever is stored onto the built-in defaults, so:

- a fresh install has **no rows** in `configuration.columns` at all, and renders
  exactly as it did before this feature existed;
- a key added to the schema later appears automatically, with its default name,
  instead of being invisible until somebody remembers to edit the config;
- a partially-written store cannot blank a column.

The corollary is that the store is never the source of truth for the DEFAULTS — those
are code, in both the gateway and the client, and a test asserts the two lists match
each other and the schema.

## 3. The allowlist is the schema

`COLUMN_DEFAULTS` mirrors `schemas/event-ingest.schema.json`. The list is duplicated
rather than read at runtime, because the gateway image does not ship `schemas/` — so
a **test** reads the schema file and asserts the key sets are equal, on both sides:

| Test | Asserts |
|---|---|
| `services/ws-gateway/src/columns.test.js` | `COLUMN_KEYS` == the schema's `EVT_*` properties |
| `services/frontend/src/lib.test.js` | the client's `COLUMN_KEYS` == the same schema |

A key added to the contract therefore fails a test until it is configurable, rather
than quietly never appearing in the form.

## 4. Locked rows

`EVT_Severity` and `EVT_Summary` are listed so the form shows the **complete**
mapping, but they are `locked`:

- the table renders them itself — a severity badge and a summary cell, not a generic
  text column — so this configuration has no control over them;
- `locked` always comes from the DEFAULTS and is **never** taken from storage, so a
  stored `locked: false` cannot hide the severity badge;
- the form disables both inputs and shows `always — the table renders it` in the
  "Shown by" column.

The form sends only the unlocked rows back (`pickEditable`). Sending a locked row
would let the panel overwrite a flag it does not own.

## 5. Editing is local until Save

The draft lives in component state; the gateway is only called on **Save for
everyone**.

A form that wrote on every keystroke would broadcast a rename to every open board
mid-word, so a half-typed header would flash onto someone else's screen during an
incident. The panel shows an explicit *"Unsaved changes. Nothing is shared until you
press Save"* notice and offers **Reset**.

After a save the client re-renders from the **server's echo**, not from what it sent:
the gateway merges the submission over the stored copy and replies with the result, so
the form can never show a value the server rejected.

## 6. What is configurable and what renders

| Key | View field (`ENRICHED_FIELDS`) | Renders as a column? |
|---|---|---|
| `EVT_Device`, `EVT_Agent`, `EVT_AgentOwner`, `EVT_EventKey`, `EVT_Environment` | yes | **yes** — with the configured label, when not hidden locally |
| `EVT_Identifier`, `EVT_Details`, `EVT_URL` | yes (`identifier`, `details`, `url`) | **yes** — with the configured label, when not hidden locally |
| `EVT_Severity`, `EVT_Summary` | always | always, locked |

All eight unlocked keys have a `toViewEvent` accessor and are in `ENRICHED_FIELDS`,
so `configuredColumns()` in `lib.js` can render each one. `EVT_Details` reads the
decoded `payload.msgc`; Details and URL are clamped (`CLAMPED_COLUMNS`). Which of
them a given operator sees is the per-browser column picker (§10.1), not this page.

**Open alerts renders them too, from the alert's event.** It used to render only the
fixed columns, so ticking a key here changed nothing — and the two tables disagreed
about whether the configuration was in effect. The values come off `alert.event`
(the view event the rollup carries), because the alert itself only holds
severity/first/last/count; `alert.event ?? alert` keeps a row readable while the event
is still in flight.

A key added through **Ingest schema** also appears on this page (§10.1.1) and can be
renamed; operator-added keys have no `ENRICHED_FIELDS` entry, so renaming one is
stored but it does not render as a column until the client's mapping is extended.

## 7. Unhiding is not "hidden from Information"

Unchecking **Visible as column** removes the COLUMN. The value is still in the record,
still searchable in the inspector, and still present in the JSON the inspector shows —
which is exactly what the label promises. It is not a redaction, and it is not
access control: everything is visible to anyone who can open the board.

## 8. Protocol

```json
{"op":"columns"}
{"op":"columns","columns":{"EVT_Device":{"label":"Device","asColumn":true,"locked":false}, …}}

{"op":"setColumns","by":"gunnar","columns":{"EVT_Agent":{"label":"Tool","asColumn":true}}}
{"op":"columns","columns":{ …the MERGED result… }}
```

`setColumns` is validated as a whole: one unknown key, one blank name or one
non-boolean `asColumn` rejects the entire frame and names the problem. A
half-applied configuration would leave the form showing one thing and the tables
another, which is worse than a refusal.

Known keys are `COLUMN_KEYS`; in addition any `EVT_[A-Za-z0-9_]{1,61}` name is
accepted, so a key an operator added in Ingest schema can be renamed here
(§10.1.1). Labels are collapsed to single spaces and capped at `MAX_LABEL_LEN`
(40). The originator gets the authoritative merged result, and every other pod's
clients receive `{"op":"columns",…}` on `fw:ch:alerts`.

A successful write is broadcast on `fw:ch:alerts` as `{"kind":"columns"}`, so every
open board updates without a reload. The writing pod skips its own echo, for the same
reason ack and close do.

## 9. Failure behaviour

| Failure | Effect |
|---|---|
| `op: columns` read fails | the gateway answers with the **defaults**. A board rendered with the built-in names is the pre-feature behaviour, not a broken one — an operator mid-incident needs the table, not a config panel |
| `setColumns` write fails | `columns_failed`; the form keeps its draft and the notice stays |
| broadcast fails | the write is durable; other pods keep their old copy until they reload. Logged at `error` because the state genuinely diverges |
| client not yet answered | it renders the built-in defaults, so the first paint is correct rather than blank |

## 10. Ingest schema — which keys are accepted, and what identifies a record

The second configuration page. It edits two things that are one contract:

1. **Which `EVT_*` keys the ingress accepts.** Starts as
   `schemas/event-ingest.schema.json`; an operator can add keys to it.
2. **Which keys mint an identity when `EVT_Identifier` arrives empty.** The
   resulting hash becomes the record key.

Both are stored in one row of `configuration.ingest_schema` and applied by the HTTP
ingress **without a redeploy**.

### 10.1 Storage

| | |
|---|---|
| Storage | PostgreSQL `configuration.ingest_schema` row `id=1` |
| `schema` | the whole JSON Schema document, as JSONB |
| `identifier_keys` | JSONB array of `EVT_*` keys used for the identifier hash |
| Lifetime | **no expiry** |
| Who writes | the gateway (`op: setIngestSchema`), after validating both halves |
| Who reads | the **HTTP ingress**, on a 5 s poll; the frontend via `op: ingestSchema` |

One row, not two keys: the two fields describe a single decision, and a key-by-key
write could be read between the halves — a stored selection naming a key the stored
schema had just dropped would make the ingress hash a field that never arrives.

**No expiry**, for the same reason `configuration.columns` has none: a contract that
expired would silently stop accepting a key on some later day, and the producer's
`400` would point at its payload rather than at this.

### 10.2 The file is still the default, and the fallback

`schemas/event-ingest.schema.json` is shipped in the ingress image and remains
load-bearing:

| Situation | Contract in force |
|---|---|
| `configuration.ingest_schema` absent | the file |
| `configuration.ingest_schema` unreadable / fails validation | the **previous** contract; the file at boot |
| `configuration.ingest_schema` valid | the stored document |
| PostgreSQL unreachable | the previous contract (ingestion continues) |

A corrupted config therefore degrades to "no new keys accepted", never to "nothing
is accepted". The ingress logs the reason at `error` and keeps serving.

The gateway image does **not** ship `schemas/`, so it cannot answer with a default
document of its own: `op: ingestSchema` answers `{schema: null, source: "file"}` and
the **client** renders its own copy. `lib.test.js` reads the real schema file and
asserts that copy matches, on keys, `required` and the severity enum.

### 10.3 The core six are immutable

`EVT_Device`, `EVT_Summary`, `EVT_Severity`, `EVT_EventKey`, `EVT_Agent`,
`EVT_AgentOwner` must stay present **and required**. The validator refuses a document
that removes one or drops it from `required`, and the form shows those rows with
their Remove button disabled.

They are not preferences — the pipeline is built on them:

| Key | Why it cannot go |
|---|---|
| `EVT_Device`, `EVT_Summary` | they *are* the default record key, `sha256(device + 0x1f + summary)` |
| `EVT_Severity` | the mapping onto the internal scale, and the `enum` that defines it |
| `EVT_EventKey` | the table's type column and the subscription filter |
| `EVT_Agent`, `EVT_AgentOwner` | shown on every row |

Letting a web form remove one would break ingestion for every producer, with the
symptom appearing in the payloads rather than here.

### 10.4 Only `type: "string"` properties

Enforced, not a JSON Schema limitation. Every value is stored as text in a hash
field and rendered as text in a table cell, so a `number` or `object` property would
be silently stringified and a `required` check on it would compare against
`"undefined"`.

Operator-added keys are carried into `payload` with a **1024-character** bound and no
further validation — the point of adding a key is to accept a value the code does not
know about. The loop walks the *contract*, never the request, so a producer posting
an unknown `EVT_Whatever` cannot mint hash fields on the record.

### 10.5 The identifier hash

When `identifierKeys` is non-empty and `EVT_Identifier` arrives blank, the **ingress**
computes

```
event:<sha256(normalise(values of the selected keys, joined by 0x1f))[0:32]>
```

and puts it on the envelope as `key`. The worker uses it in place of the condition
key (`services/worker/src/keygen.js`).

Where it is computed matters: the hash has to be **in the stream entry**. The worker,
the gateway's operator close, the verification scripts and any replay job all need it,
and only the producer sees the raw request. The worker re-validates the shape
(32 lowercase hex) rather than trusting it — a bad key would mint a record no index
member and no client can address.

| Rule | Why |
|---|---|
| **Empty selection** means the legacy identity | an install that never opens the page behaves exactly as before |
| A **supplied** `EVT_Identifier` wins, and no hash key is produced | keying on a per-delivery id would turn every repeat into a new record |
| Values are **whitespace-normalised** before hashing | an upstream tool padding its summary differently would mint a new key each time |
| **All values blank** falls back to a random id | a hash of "everything empty" is a constant, so every such event would collapse onto ONE record |
| Case is **preserved** | merging `Disk Full` and `disk full` is a stronger claim than the data supports |

An operator close sends the record's own `key` when there is one, so a CLOSE retires
the record that was clicked instead of deriving a different key beside it.

### 10.6 Protocol

```json
{"op":"ingestSchema"}
{"op":"ingestSchema","schema":{…},"identifierKeys":["EVT_Device","EVT_EventKey"],
 "identifierKeyChoices":["EVT_Severity",…],"source":"valkey","version":"stored"}

{"op":"setIngestSchema","by":"gunnar","schema":{…},"identifierKeys":["EVT_Device"]}
{"op":"ingestSchema", …the STORED document… }
```

`setIngestSchema` validates the schema and the selection **together** and rejects the
whole frame on any problem. A schema saved without its selection, or a selection
naming a key the new schema dropped, would make the ingress hash a field that never
arrives — one constant key for the whole fleet. A partial save is therefore refused
rather than merged.

A successful write is broadcast on `fw:ch:alerts` as `{"kind":"ingestSchema"}`, so
every open form updates without a reload. The writing pod skips its own echo, for the
same reason ack and close do.

### 10.7 Failure behaviour

| Failure | Effect |
|---|---|
| `op: ingestSchema` read fails | answers `source: "file"` with `schema: null` — the client renders its own copy of the file contract, and the ingress is running that same default |
| stored document is not JSON | same answer; the ingress logs it and keeps its previous contract |
| `setIngestSchema` write fails | `ingest_schema_failed`; the form keeps its draft |
| broadcast fails | the write is durable and the ingress picks it up on its next poll; other pods' clients keep the old copy |
| an added key is missing from a payload | the key is simply absent; only keys added to `required` are enforced |

## 10.1 The column picker (per browser)

An icon in the header, beside the theme and row-colour toggles, opens a dropdown
listing every unlocked ingest key with a checkbox.

| | |
|---|---|
| Storage | `localStorage['fw:hiddenColumns']`, a JSON array of **hidden** keys |
| Scope | one browser — never broadcast, never in Valkey |
| Default | Severity, Summary and **Event Key** visible; every other unlocked key hidden |

**Hidden, not shown.** The stored set is the complement, because that is the smaller
one and it degrades correctly: a key added to the ingest schema later arrives
*visible* rather than needing an entry to appear. `normaliseHidden()` drops locked
keys and non-strings, so stale or hand-edited storage cannot hide the severity badge.

**Absent storage is not "hide nothing".** With no stored value the client applies
`defaultHidden()`, so a new browser opens on the columns that carry the signal. An
empty stored array is a real choice — the operator turned everything on — and is
respected. Unreadable JSON falls back to the defaults rather than to "show all".

**Severity and Summary are not switchable.** They are `locked`: the table renders a
severity badge and a summary cell, not generic cells, so a checkbox for either would
promise a control that does nothing. Count and the two occurrence columns are part of
the fixed layout for the same kind of reason — a row with no time reference is not
useful.

**Renames come from here, visibility does not.** The picker reads the
`configuration.columns` labels, so a renamed header shows the operator's name in the
menu. It writes only to `localStorage`. The menu also offers **Reset to defaults**,
which restores `defaultHidden()`.

### 10.1.1 Operator-added keys

Data to columns lists **every key the ingest contract declares**, not just the
client's build-time copy: `COLUMN_KEYS` first (it carries the presentation order and
the `locked` flags), then any key from `configuration.ingest_schema` that it does not
know. Without that union, a key added from Configuration → Ingest schema could never be given a
name — the one thing the page exists to do.

The gateway accepts those names too. Its allowlist was `COLUMN_KEYS` exactly, so it
rejected what the form was happy to send; it now also accepts `EVT_[A-Za-z0-9_]{1,61}`
— the same shape the ingest contract enforces for an added key, so a name that could
not be an ingest key still cannot be stored as a column name.

Note the asymmetry: the page can rename an operator-added key, and the gateway stores
it, but `configuredColumns()` walks the client's `ENRICHED_FIELDS`, so an added key
has no column to render yet. Extending that mapping is a code change.


## 11. Severity colours

The third configuration page. Maps each internal severity (`FATAL`, `CRITICAL`,
`WARNING`, `HARMLESS`, `CLOSE`) onto the colour its badge and row use. Producer
values from `EVT_Severity` are mapped onto those five by the ingress; `MAJOR` shares
the Critical colour and `CLEAR` shares the Close colour (the page lists which
producer values each row covers).

| | |
|---|---|
| Storage | PostgreSQL `configuration.severity_colors` (`severity` PK, `color`, `updated_at`) |
| Lifetime | **no expiry** |
| Who writes | the gateway (`op: setSeverityColors`), after validating every colour |
| Who reads | the frontend, via `op: severityColors` on every connect; broadcast on change |
| Defaults | the CSS tokens in `build.js` / `SEVERITY_COLOR_DEFAULTS` (`#000000`, `#dc2626`, `#f59e0b`, `#16a34a`, `#15803d`) |

**Global, like Data to columns.** A per-browser palette would mean two operators
looking at one incident with different colours, so the choice is shared and
broadcast on save.

### 11.1 Protocol

```json
{"op":"severityColors"}
{"op":"severityColors","colors":{"CRITICAL":{"color":"#dc2626"}, …}}

{"op":"setSeverityColors","by":"gunnar","colors":{"CRITICAL":{"color":"#ff0000"}}}
{"op":"severityColors","colors":{ …the MERGED palette… }}
```

`setSeverityColors` rejects the whole frame on an unknown severity or an invalid
hex colour (3- or 6-digit, expanded to 6 lowercase). A changed severity emits CSS
custom properties (`--sev-<key>-bg/fg`, `--row-<key>`, `--row-<key>-fg`,
`--bar-<key>`) on the app root (`severityPaletteVars` in `lib.js`); an unchanged
severity is not emitted, so an untouched install keeps the light/dark CSS exactly
as before. The row tint is derived by blending the chosen
colour over the theme background, and the text colour is picked by luminance, so
badge, row tint and the coloured left bar cannot disagree.

## 12. Event retention

The fourth Configuration page sets how many days event hashes are retained in
Valkey. The default is **7 days**, matching the baseline capacity model in
[sizing.md](sizing.md). The setting is global and persisted in PostgreSQL:

| | |
|---|---|
| Storage | PostgreSQL `configuration.retention` row `id=1`, column `event_ttl_days` |
| Lifetime | no expiry |
| Who writes | the gateway (`op: setEventTtl`) |
| Who reads | workers, polling every 5 seconds; the gateway and frontend |
| Default | 7 days |

Workers use the stored value for the event hash `PEXPIRE` and for pruning the
timeline indexes. The same value is the alert/ack TTL and the journal-note TTL: the
alert hash and the event record are the SAME key, so there is no separate alert TTL.
Existing event keys keep the expiry they already have until the key receives its next
event write; saving a new value does not scan or immediately expire/extend existing keys.
The gateway re-reads it every 5 seconds (and immediately after a save) so ack, close,
and journal writes use the stored window.

```json
{"op":"eventTtl"}
{"op":"setEventTtl","days":14,"by":"gunnar"}
```

If a worker cannot read the setting, it keeps its current value and retries. When
there is no stored value, it uses `FW_EVENT_TTL` (604800 seconds by default).

## 13. History retention

The fifth Configuration page sets how many days delivery history is retained in the
PostgreSQL `history_events` table. The default is **365 days**.

| | |
|---|---|
| Storage | PostgreSQL `configuration.retention` row `id=1`, column `history_ttl_days` |
| Who writes | the gateway (`op: setHistoryRetention`) |
| Who reads | gateway and frontend; the nightly `history-retention` CronJob |
| Default | 365 days |

The nightly CronJob deletes rows whose `broker_ts` is older than the configured
window. The 100 MiB history database also enforces a capacity guard in the
`history-writer` sidecar, evicting the oldest rows when the database exceeds
`configuration.retention.history_max_bytes` (default 80 MiB) so a busy day cannot
fill the volume and break writes.

```json
{"op":"historyRetention"}
{"op":"setHistoryRetention","days":365,"by":"gunnar"}
{"op":"historyRetention","days":365}
```

The setting is broadcast on `fw:ch:alerts` after a durable write. If the gateway
cannot read or write it, the history retention request returns an error; the form
keeps its draft for retry.

The same page carries the **History capacity guard** (MiB, stored as bytes in
`configuration.retention.history_max_bytes`). The `history-writer` reads it before each
capacity check, so a save applies without a redeploy.

```json
{"op":"historyMaxBytes"}
{"op":"setHistoryMaxBytes","bytes":62914560,"by":"gunnar"}
```

## 13.2 Journal

The sixth Configuration page sets how many notes one incident keeps in Valkey
(`configuration.retention.journal_max_entries`, default **200**). The journal's TTL is
the event-retention window; there is no separate journal TTL.

```json
{"op":"journalConfig"}
{"op":"setJournalConfig","maxEntries":200,"by":"gunnar"}
```

The gateway re-reads the cap on its retention poll and updates it immediately after a
save. A lower cap trims older notes on the next append; it does not sweep existing
lists.

## 13.3 Event Storm

The seventh Configuration page controls the HTTP ingress's per-`(EVT_Device,
EVT_EventKey)` storm protection. The ingress reads the stored row on its schema
poll (`FW_SCHEMA_POLL_MS`), so a save applies without a redeploy.

| | |
|---|---|
| Storage | PostgreSQL `configuration.storm` row `id=1` |
| `enabled` | whether storm protection is active |
| `max_per_window` | event budget per pair per window |
| `window_ms` | fixed window length in milliseconds |
| `record_ttl_ms` | how long a breach record stays in the Event Storm tab |
| Who writes | the gateway (`op: setStormConfig`) |
| Who reads | the HTTP ingress on its poll; the gateway and frontend |

```json
{"op":"stormConfig"}
{"op":"setStormConfig","enabled":true,"maxPerWindow":100,"windowMs":1000,"recordTtlMs":3600000,"by":"gunnar"}
```

The defaults (`enabled=true`, `maxPerWindow=100`, `windowMs=1000`,
`recordTtlMs=3600000`) match the old ingress environment variables. The setting is
broadcast on `fw:ch:alerts` after a durable write.

## 13.4 Reporting

The left rail also has a **Reporting** submenu with two pages: **Report** and
**Live events**. Report queries PostgreSQL `history_events` through the gateway's
`op: report` and aggregates every delivery in the chosen window: total deliveries, distinct conditions/devices/event keys, deliveries
by severity, top devices, top event keys, and the busiest conditions with first/last
timestamps. The report also includes an **Ingress volume over time** histogram; the
gateway buckets `history_events` into readable time slices (at most ~90 points) and
the frontend renders them as an SVG bar chart. The reporting panel puts the **Window**
selector above the custom MUI date-time pickers. It uses the same preset/custom range
contract as History (`range`, or explicit `sinceMs`/`untilMs`), so one picker
behaviour applies to both.

```json
{"op":"report","range":"24h"}
{"op":"report","sinceMs":1796000000000,"untilMs":1796086400000}
```

## 14. Storage schema

All seven configuration pages live in the PostgreSQL `configuration` schema:

| Table | Contents |
|---|---|
| `configuration.columns` | Data to columns: `event_key` → `label`, `as_column`, `locked` |
| `configuration.severity_colors` | Severity colours: `severity` → `color` |
| `configuration.ingest_schema` | Ingest schema: one row `id=1` with `schema` JSONB and `identifier_keys` JSONB |
| `configuration.retention` | Event/alert/journal TTL (`event_ttl_days`), history retention (`history_ttl_days`), history capacity guard (`history_max_bytes`), journal note cap (`journal_max_entries`), one row `id=1` |
| `configuration.storm` | Event Storm protection settings, one row `id=1` |
| `configuration.migrations` | One-time legacy migration ledger |

The gateway is the only writer; the HTTP ingress reads `ingest_schema` and `storm` on
a poll and the worker and nightly retention job read `configuration.retention`. Every
row persists in the PostgreSQL data volume.

## 15. Migration from Valkey and `history_settings`

On gateway startup, one time per install, `ConfigDb.migrateLegacy` moves:

- `config:columns` → `configuration.columns`
- `config:severity-colors` → `configuration.severity_colors`
- `input-schema` → `configuration.ingest_schema`
- `config:event-ttl` → `configuration.retention.event_ttl_days`
- `public.history_settings.retention_days` → `configuration.retention.history_ttl_days`, then drops `public.history_settings`

Existing PostgreSQL rows win, each migration is recorded in
`configuration.migrations`, and a failed legacy read is retried on the next startup.
The old Valkey keys are left in place as a read-only backup; the gateway no longer
writes them.
