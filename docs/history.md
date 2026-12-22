# History — the per-delivery audit trail

Every other read path in this system answers a question about a **condition**.
This one answers questions about a **delivery**, and it exists because the record
model cannot.

## 1. Why a second copy of the data

`event:<key>` is ONE hash per condition, updated **in place**. After an incident
has repeated 400 times the record looks exactly like it did after the first
report, except for `count` and `lastSeen`. That is the correct model for a board
an operator works from — one row per thing that is wrong — but it destroys every
fact about the individual arrivals:

| Question | `event:<key>` | History |
|---|---|---|
| how bad is it now? | yes | no (it has no state) |
| how many times did it fire in total? | yes (`count`) | yes, by counting rows |
| **when** did it fire? | only the last time | **every time** |
| what did the source send at 02:14? | only if nothing arrived after | **yes** |
| how many arrivals in this hour? | no | **yes** |

So every delivery writes a second, independent hash — forked BEFORE the fold, so
nothing it does can suppress a row. Roughly doubles storage, which was accepted, and
it is bounded by a shorter retention (§4).

## 2. Shape

```text
fw:stream:history   stream  durable hand-off to the PostgreSQL history-writer
history_events      table   one row per delivery, retained 365 days by default
```

`<deliveryId>` is the **stream entry id** — `<ms>-<seq>`, assigned by the master at
`XADD` (`deliveryIdFor()` in [`services/worker/src/store.js`](../services/worker/src/store.js)).
It is not derived from the message id and not scoped to the condition. Three
consequences, all required:

- a true redelivery of the SAME stream entry reuses the same entry id, so the
  `hist:` hash is rewritten in place — the audit trail records one row per unique
  stream entry, not one per processing attempt; a duplicate delivery to a new
  entry (producer re-send, nginx re-POST) gets a new entry id and therefore its own
  row;
- a condition that fires 400 times keeps 400 rows instead of overwriting itself
  down to one;
- the id is the value the record stores as `lastId`, so an audit row is reachable
  from the incident it belongs to by address rather than by a time-range scan.

It used to be a minted UUID. The stream already assigns a unique id per entry, so
minting a second one recorded a fact twice and made the audit row's own id useless
for correlating back to the entry it came from.

The CONDITION key lives inside the hash as the `key` field. Putting it in the key
name would reintroduce exactly that overwrite.

### 2.1 Fields

Written from the same sanitised values the fold is about to write to the record,
so the two cannot drift:

| Field | Note |
|---|---|
| `key` | the CONDITION this delivery belongs to (`<32 hex>`) |
| `id` | the producer's message id — repeated across rows when a message is redelivered |
| `source`, `type`, `msg`, `payload`, `severity`, `displaySeverity` | what arrived |
| `brokerTs` | when WE received it — the ms part of the stream entry ID |
| `ts` | when the source claims it fired |

The ROW ID is not a field: it is the key name, `hist:<stream entry id>`. Nothing
repeats it inside the hash, because the record's `lastId` already holds it when you
need to go the other way.

Deliberately **absent**: `count`, `firstSeen`, `lastSeen`, `state`, `ackedBy`,
`closedBy`, `closedAt`. Every one of those describes the condition at read time.
Copying them would create a second, competing source of truth that silently goes
stale the moment the next arrival lands — and an operator reading `count: 1` on an
audit row of a condition with `count: 400` would have no way to know which number
lied.

There is deliberately **no `applied` field**. The fork happens before the fold, so
at write time no verdict exists — and inventing one would mean the trail could only
describe what the dedup accepted, which is the limitation this design removes. The
verdict is a property of the CONDITION and lives on the record; the State column on
Live events / All events is where it is read.

## 3. It is written BEFORE the fold, not inside it

`recordDelivery()` in `services/worker/src/store.js`, called from the worker's
message handler **before** `persistEvent()` runs the fold.

An earlier version wrote the audit row inside `event-fold.lua`, atomically with the
state. That was wrong for this requirement, and wrong in a way that was easy to miss:
the fold is the dedup, so a row written inside it could only ever describe the
arrivals the fold **accepted** (plus redeliveries its watermark happened to
recognise). The one question an audit trail exists to answer —

> what did the ingest stream actually hand us, and how many times?

— was still unanswerable for anything the guard dropped.

So the fork is first and unconditional. The fold then runs and knows nothing about
it. Consequences, all intended:

| | |
|---|---|
| every accepted message produces exactly one row | including the ones the fold will reject |
| a delivery never overwrites a DIFFERENT entry | the id is the stream entry id, unique per entry |
| the write still precedes the `XACK`+`XDEL` | a crash after processing but before recording would leave a hole in the log |

It is one `MULTI` of `HSET` + `PEXPIRE` + `ZADD`, so the row and its index member
cannot disagree. A per-command error inside the `MULTI` is checked and re-thrown,
because ioredis reports those in the result tuples rather than throwing — swallowing
them would leave an index member with no hash behind it, rendering as an empty row.

### 3.1 What is lost by moving it out of the script

One thing: the row and the record are no longer written in the same atomic step, so
a crash between them leaves a recorded delivery whose record was never updated. That
is the correct trade — a gap in the log is worse than a gap in the cache, and the
entry is still pending, so it is delivered again (rewriting the same `hist:` row with the
same entry id, which is accurate).

## 3.2 The one row the worker cannot write: an operator DELETE

`hist:` is normally owned by the worker, which forks every delivery before the fold
(§3). A **delete** is the exception, and it has to be.

Deleting removes the record and every index member it appears in
([acknowledge.md](acknowledge.md) §10). There is no delivery left for the worker to
see — the event never enters the pipeline at all — so the trail would have a hole
exactly where a human made an irreversible decision.

So the gateway writes that row itself, via `appendHistory()` / `appendHistories()`, **before** it deletes. Its delivery id is `delete-<key>-<nowMs>`, so each delete gets its own audit row even when the record key repeats later.

| | |
|---|---|
| **Why before** | The summary, device and severity live only in the hash about to be removed. Afterwards there is nothing left to describe. |
| **Why it aborts the delete on failure** | Losing the audit trail for an irreversible action is worse than the operator retrying. The row is the only proof the event existed. |
| **Severity** | `DELETED`, in both `severity` and `displaySeverity` |
| **`EVT_WasSeverity`** | what the event was, so "we deleted a CRITICAL" stays answerable |
| **`key`** | the condition key, so the row points at what it erased |

### 3.2.1 `DELETED` is not a severity

It is an **action**, and it is deliberately not mapped onto `CLOSE`:

- `CLOSE` says the incident was resolved. A delete says it was **erased**. Those are
  opposite claims and the trail must not blur them.
- It is therefore not a `isRetirement()` value either, so it does not get the dimmed
  retirement styling.
- Its badge is muted slate, not the retirement green and not alarm red: it is a fact
  in a log, not something to triage.
- It sorts **last** in `SEVERITY_RANK`, below every real severity.

The colour and the label are wired through `colourSeverity` and the `.sev-deleted`
class, so a deleted row is visually distinct from every condition severity without
inventing a sixth level of urgency.

## 4. Retention — 365 days by default, in PostgreSQL

History rows are stored in the small PostgreSQL `history_events` table (100 MiB PVC,
100 MiB memory limit, default 365-day retention, configurable in Configuration → History retention). The worker only appends a durable
XADD to `fw:stream:history`; the `history-writer` sidecar batches rows into PostgreSQL
so a slow history database never stalls ingestion. The History tab reads PostgreSQL
through the gateway.

Two mechanisms, both needed:

- nightly CronJob `history-retention` deletes rows older than the configurable `configuration.retention.history_ttl_days` (365 days by default)
- the `history-writer` sidecar evicts the oldest rows when the database exceeds `configuration.retention.history_max_bytes` (default 80 MiB), configured under **Configuration → History retention**

The gateway's ranges include `365d`; the retention setting controls how far back rows can exist.

## 5. The tab

`History` is the fourth tab (after Open alerts, All events and Event Storm), read-only, newest first. Live events is a Reporting page, not a Console tab.

| Column | Note |
|---|---|
| Severity | the arrival's own severity, coloured the same way as everywhere else (`colourSeverity`) |
| **Received** | the arrival timestamp (`brokerTs`, from the stream entry ID) — when *we* saw it, not when the source claims it fired |
| **Summary** | the arrival's message summary |
| **Device** | `EVT_Device` / the record's `source` |
| **Event key** | `EVT_EventKey` / the record's `type` |
| **Key** | the condition it belongs to (`Key` carries the producer message id as a tooltip) |

The pane also has a Window picker (`15m`/`1h`/`6h`/`24h`/`7d`/`30d`/`365d` or **custom
range…**), a Severity filter (sent server-side so a page is filled from the whole
window), a Show page-size picker (50/100/200/500/1000) and a Refresh button. The custom range opens From/To MUI date-time pickers and sends explicit
`sinceMs`/`untilMs` to the gateway. Right-clicking a row opens the inspector
(Information and Journal); there is no selection or bulk action.

No State column and no Count: an arrival has no state, and a per-arrival count
would be a constant 1. No Result column either — see §2.1.

**The rows cannot be acked, closed or deleted** — those act on the CONDITION, and
that lives on the other tabs. The one action offered is the inspector, because
reading the full payload of a specific delivery is the thing this tab is for.

### 5.1 Fetching, and the page size

Re-queried **every time the tab is selected**, not once per connection.

The earlier rule was "first open only", guarded on `loadedAt`, to avoid re-reading a
large page on every tab switch. That was wrong in a way the operator sees: clicking
the tab a second time showed rows from whenever it was first opened, with nothing on
screen saying they were old — on a trail whose entire value is recency. A page is 50
rows now, so refreshing is cheap enough to do unconditionally.

The guard that replaced it is a **request signature** (`tab`, `status`, `range`,
`limit`, `tabNonce`), held in a ref and cleared on leaving the tab. It fetches once
per entry and does not re-fire on its own response — the failure mode without it is a
loop: `loading` goes false, the effect runs, `total` resets to null, and the table
sits beside a "showing 50 of 0" notice forever.

`tabNonce` is there because signature-on-`tab` alone left one gesture dead: clicking
the tab that is **already showing** produced no fetch at all. MUI's `Tab.handleClick`
only calls `onChange` when `!selected`, so the tab state never changed and nothing
re-ran. Measured in the browser: one `history` frame for the first click, none for
the second. The tabs report re-clicks through `onClick` instead and bump a counter,
so every click on this tab re-reads it — which is what an operator pressing History
expects, since the whole value of the trail is recency. All events needed the same
fix; see [frontend.md](frontend.md) §5.5.

**Page size is a separate control from the window.** The window is "how far back",
the page is "how many rows"; conflating them would force an operator who wants more
rows to also change the time range.

| Show | default |
|---|---|
| 50 / 100 / 200 | **50** |

**The tab carries no badge.** Every other tab's badge is a fact about the system
(alerts firing, arrivals received, events in the window); this one's would be the
page size the operator just chose, which tells them nothing they did not type. The
tab opts out via `badge: false`, and `tabBadgeCount('history', …)` throws — so
re-adding a count without re-adding the UI fails loudly instead of silently.

50 rather than the gateway's maximum of 1000: the trail is read by skimming recent
arrivals, and 1000 rows is both a scroll marathon and 1000 hashes out of Valkey per
query. `total` still reports the whole window, so the notice can say
"showing the newest 50 of 812" and point at `Show`.

### 5.2 `op: history`

```json
{"op":"history","range":"24h"}
{"op":"history","range":"1h","key":"<32-hex>","limit":500}
{"op":"history","sinceMs":1762000000000,"untilMs":1762003600000,"limit":500}
```

| Field | Default | Note |
|---|---|---|
| `range` | `24h` | `15m`, `1h`, `6h`, `24h`, `7d`, `30d`, `365d`. Anything else falls back to `24h` rather than erroring |
| `limit` | 1000 | clamped; a full page sets `truncated` |
| `key` | — | one condition's deliveries. A malformed key is **rejected**, not ignored |
| `severity` | — | optional display-severity filter, applied in PostgreSQL before the page limit |

```json
{"op":"history","events":[ … ],"total":128,"range":"24h","truncated":false,"sinceMs":…}
```

`total` is a `ZCOUNT` over the same window. With `key` set, the gateway filters
the fetched page and reports `total` as that page's matching count — `key` is
applied after the bounded read, because the index is scored by arrival time and
`key` is a hash field, so a true server-side prefix walk would read the whole
window. In that mode `total` describes the returned page, not the whole window.

## 6. What it does NOT do

- **no replay** — History is a read model with 365-day default retention, not a backup. Nothing
  is rebuilt from it; there is no copy of the data outside Valkey
  ([persistence-and-durability.md](persistence-and-durability.md) §3.1).
- **no ordering guarantee beyond the timestamp** — `brokerTs` comes from the
  stream entry ID (millisecond part only), so two arrivals in the same millisecond sort by zset member, which is
  arbitrary. They are the same instant; nothing downstream depends on their order.
- **no dedup across distinct entries** — every stream entry gets a row; whether
  the fold counted it is a different question, answered by the condition's `count`.
  A transport redelivery of the same entry rewrites the same row (same entry id),
  so the trail does not claim the fold saw it twice.
- **not part of the resize/selection machinery** — no selection, no bulk actions.
  An audit row is a fact, not a target.
