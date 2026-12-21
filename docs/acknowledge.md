# Acknowledgement

An operator can acknowledge an alert from the UI. This document is the contract, the write path, and the failure behaviour.

## 1. What an ack is, and is not

An ack targets a **record**, addressed by its bare key — the same row the UI shows. It
is **not** a per-event flag: with one record per condition there is no per-event object
to flag, which is exactly why the ack lives as two fields on that hash
([valkey.md](valkey.md) §2).

| An ack means | An ack does not mean |
|---|---|
| "a human has seen this and is dealing with it" | "this is resolved" |
| the episode is claimed by `ackedBy` | the condition has stopped |
| the row stays visible, marked | the row is hidden or deleted |

The ack is cleared automatically when the alert enters a **new episode** (§6). That distinction is the whole safety argument: an ack can never outlive the condition it was about.

## 2. Storage

Two fields on the existing alert hash, so no new keyspace and no new TTL policy:

| Field | Meaning |
|---|---|
| `ackedBy` | operator label, ≤ 128 chars, sanitised |
| `ackedAt` | epoch ms |

`event:<key>` already carries the configured event-retention TTL from the fold (7 days by default). An ack inherits it (it is a field on the same hash), which is correct: the ack is only meaningful while the row exists.

**Never created, only extended.** `ackAlert` refuses if the hash does not exist (`EXISTS` check inside the Lua). An ack written onto a missing hash would create a hash containing only ack fields — a row with no severity, no count and no timestamps, which every client would render as a phantom.

## 3. Protocol

Client → server on the existing WebSocket (no new Route, no new service, no CORS).
The `key` is always the **bare 32-hex record key**, never the legacy
`source:type` form:

```json
{ "op": "ack",    "key": "9f2b8c1e4d7a83be5c61024ffa9d3e07", "by": "gunnar" }
{ "op": "alerts", "keys": ["9f2b8c1e4d7a83be5c61024ffa9d3e07"] }
```

Server → client:

```json
{ "op": "alert",  "key": "9f2b8c1e4d7a83be5c61024ffa9d3e07", "ack": { "by": "gunnar", "at": 1762699200000 } }
{ "op": "alerts", "alerts": [ { "key": "9f2b8c1e4d7a83be5c61024ffa9d3e07", "ack": { "by": "gunnar", "at": 1762699200000 } } ] }
{ "op": "error",  "code": "no_such_alert", "message": "that alert no longer exists" }
```

`op: alerts` returns only the keys that actually have an ack — a key with no ack
is omitted from the reply, and the client treats its absence as un-acked.

Error codes: `bad_op`, `bad_key`, `bad_keys`, `too_many_keys`, `no_such_alert`, `ack_failed`, `alerts_failed`.

### 3.1 Why the client sends its own keys

`op: alerts` takes an explicit key list. There is deliberately no "list all open alerts" frame, because that would be `SCAN event:*` — the unbounded read the design refuses everywhere else ([websocket-server.md](websocket-server.md) §3). The client knows which alerts it is displaying, so it asks about exactly those. Capped at 200 keys per frame.

## 4. The write path

```mermaid
flowchart LR
  B[Browser] -->|op: ack| G[ws-gateway pod]
  G -->|EVAL ackAlert| D[(Valkey master)]
  G -->|PUBLISH fw:ch:alerts| D
  D -->|subscriber| G2[every gateway pod]
  G2 -->|op: alert + ack| B2[every browser]
```

The ack path gained one narrow method: a named `ackAlert(hashKey, by, now, ttl)` that runs a fixed Lua script. It is not a general write escape hatch — the gateway's other writes are explicitly named methods (close, delete, journal, config, storm dismiss), each with its own validation and fixed command shape, and none lets a client send arbitrary commands ([websocket-server.md](websocket-server.md) §5).

Four properties of that Lua, each deliberate:

| Property | Reason |
|---|---|
| `EXISTS` guard | never create an ack-only hash (§2) |
| first-ack-wins (`prevAt > 0` → return `already`) | two operators clicking at once cannot fight, and a second click can never silently re-attribute the ack |
| `HSET` of only `ackedBy` / `ackedAt` | `severity`, `count`, `lastSeen`, `watermark` belong to the fold; touching them from the gateway would race it |
| `PEXPIRE`, never `PEXPIREAT` on a fresh key | extends the existing TTL, never invents one |

READONLY is handled like the worker does: re-resolve the master through Sentinel once, then fail and tell the client. A failed ack must never look like a successful one.

## 5. Propagation

The originator gets an `op: alert` frame with the ack immediately. Every other browser gets it via `fw:ch:alerts`, which all gateway pods already subscribe to — so a click reaches browsers on *other* pods with no pod-to-pod coordination and no sticky sessions ([websocket-server.md](websocket-server.md) §2).

Clients also re-read state in two cases:

| Trigger | Reason |
|---|---|
| reconnect | a client that was disconnected missed frames; the gateway has no per-client replay |
| displayed alert set changes (debounced 400 ms) | a newly-opened alert row needs its ack state |

## 6. Cleared on a new episode — the critical rule

The fold (`event-fold.lua`) is the only writer of alert state, and it clears `ackedBy` / `ackedAt` in two places:

| Path | Why |
|---|---|
| retirement (`CLOSE` / `HARMLESS`) | the episode is over, so the claim on it is over |
| a new episode starts (first occurrence, or a re-fire after retirement) | this is a new decision for a human to make; the fold's `episode_started` branch removes both fields |

Without the second `HDEL` the feature is actively dangerous: an operator acks a flapping link, it stops, it comes back six hours later, and the row reappears still marked *"acked by alice"* with nobody looking at it. That is a silent, plausible-looking lie on the screen — the worst failure mode this feature can have.

The frontend mirrors the same rule: an `op: alert` frame with `applied: 1` means the fold just counted a new occurrence, so the client drops its local ack for that key at that moment rather than waiting for the next debounced re-read. The fold's `HDEL` and the client's delete are the same decision made in two places, so they cannot drift.

## 7. Identity

Today `ackedBy` defaults to `anonymous`: there is no authentication in front of the Route, so any value the client sends is a claim, not a fact.

When SSO lands, the label must come from the authenticated principal (an `oauth-proxy` sidecar, or an auth-enabled Route forwarding a header), **not** from the client frame. The change is confined to `validateAck` in `services/ws-gateway/src/ack.js`: the frame's `by` should then be ignored and the default should become a rejection. Nothing else in the write path needs to change.

Do not trust `by` for any authorisation decision in the meantime. It is an audit trail label, not a security control.

## 8. UI entry point

The action is a **right-click menu item**, not a button in the row. The `Ack` column shows state only.

| Where | Target key |
|---|---|
| Open alerts row | that row's record key |
| All events row | (Close/Delete/Journal/Information only — no Acknowledge item) |

Live events and History rows are read-only; Event Storm rows offer Dismiss and
Information. The inspector's Journal item appears on Open alerts, All events and
History rows, since all three carry a record key.

Both entry points resolve to the same bare key and the same `op: ack` frame, so they
cannot behave differently. The key is carried on every frame and every query reply —
it is a hash of device + summary, so no client derives it
([valkey.md](valkey.md) §2).

Why a menu rather than a button:

- acknowledging is a one-way claim on the episode, so it should not be one stray click away in a dense table
- the menu already opens on every row and already shows the record, so the action sits beside the evidence for it
- it keeps the alert table at 6 fixed columns (Severity, First occurrence, Last occurrence, Count, Summary, Ack) plus any enriched columns the operator enables

An already-acked alert still shows the item, disabled and labelled `Acked by <name>`, so the menu does not change shape between rows.

### 8.1 Close, and bulk actions

The Open alerts menu carries **Acknowledge**, **Close**, **Journal** and
**Information**; the All events menu carries **Close**, **Delete**, **Journal** and
**Information**. Close is an operator-initiated retirement, and it ends in the *same
state a CLEAR event from the source produces* — because it IS an event.

**The gateway injects a real event** into the ingest stream
([event-lifecycle.md](event-lifecycle.md) §8.2); the worker then retires the record
through the ordinary fold. Nothing is written directly.

| What happens | Where |
|---|---|
| an event with `severity: CLOSE` is appended (`XADD fw:stream:ingest ... src operator`) and replicated (`WAIT 1`) | gateway → `fw:stream:ingest` |
| it is validated, compressed, forked into the `hist:` trail, folded | worker |
| the fold sets `state=closed`, `severity=CLOSE`, `closedBy`, `closedAt` | worker |
| `ZREM idx:event:open` | worker |
| `ZADD idx:event:closed` | worker |
| `HDEL ackedBy ackedAt` — an ack belongs to one EPISODE | worker |
| the delivery appears in History | worker |

Every one of those is the fold's own logic, unchanged. That is the point: there is
no separate "operator close" write any more, so there is no second definition of
what closed means.

**Correlation is automatic.** The injected event carries the record's own `key`
when the record was keyed by an identifier policy, and otherwise echoes `source`
and `payload.msg` verbatim so it hashes onto the same condition key. The close
therefore retires exactly the record that was clicked, whatever key rule is in
force.

**The badge says `CLOSED`, not `CLEAR`.** `payload.EVT_Severity` is `CLOSED` for an
operator close, so a human-ended incident is distinguishable from one the
monitoring resolved. Both render green, both are retirements.

**Already-closed alerts.** The injected-event path does not special-case a record
that was already retired: the close event folds idempotently and the row stays
retired. Only the direct-write fallback (`closeAlert`) returns `status: 'already'`
(with the original author and timestamp) and refuses to overwrite it.

**Stream append refused.** The append waits for a replica (`WAIT`). If either step fails, the gateway falls
back to the direct write (`closeAlert`) so an operator can still clear an incident;
that path is logged at `warn` because it is the only case where a close leaves no
event behind ([event-lifecycle.md](event-lifecycle.md) §8.2.3).

The gateway confirms the row immediately with `op: alert` `applied: 3` and
broadcasts the close to other pods; the injected event then travels through the
worker, which fans out its own `op: event` and `op: alert` frames. Clients that
already removed the row ignore the repeat. Query-backed views (All events, History)
are marked stale rather than re-fetched per close in a bulk action.

**Bulk actions.** Rows select with a plain click, `Shift+click` for a range and
`Ctrl/Cmd+click` to toggle; there is deliberately **no selection bar** — right-click
inside the selection opens the menu acting on all selected rows, labelled with the
count (`Acknowledge 3`, `Close 3`, `Delete 3 events`). Three rules:

- Ack and close send **one frame per key**, not a batched op (the client paces them
  at `FRAME_BUDGET_PER_SEC` for very large selections). A batch would need its own
  partial-failure semantics for no gain.
- `Acknowledge` is **disabled** when every selected alert is already acked, and
  the label says how many are actually claimable — a range select can include
  rows another operator already took.
- Selection is filtered to keys **still on the board** before sending, so a bulk
  action never fires at an alert a source closed mid-selection.

Delete is the exception: a multi-row delete is ONE `op: delete` frame carrying
`ids` (up to 1000), so the gateway audits and deletes in batches instead of N
round trips. Right-clicking inside a multi-row selection targets the whole
selection; outside it, targets that row alone. Otherwise the menu would contradict
what the board shows as selected.

## 9. Verification
```bash
# 1. ack an alert with a real client
node -e '
const WebSocket = require("ws");
const ws = new WebSocket("ws://127.0.0.1:30300");
ws.on("open", () => {
  ws.send(JSON.stringify({ op: "ack", key: "<32-hex-key>", by: "probe" }));
});
ws.on("message", (m) => { console.log(m.toString()); process.exit(0); });
'

# 2. the fields are on the alert hash, and nothing else changed
kubectl -n fire-watch exec valkey-0 -- valkey-cli -p 6379 --no-auth-warning \
  HMGET event:<32-hex-key> ackedBy ackedAt severity count lastSeen

# 3. a second ack is a no-op, not a re-attribution
#    expect the ORIGINAL ackedBy/ackedAt, unchanged

# 4. force a new episode (retire it, then publish an occurrence again)
#    expect ackedBy and ackedAt to be ABSENT
kubectl -n fire-watch exec valkey-0 -- valkey-cli -p 6379 --no-auth-warning \
  HGETALL event:<32-hex-key>
```

Acceptance: the row is marked *and still visible*; a reload shows the ack without any local state; a re-fire shows the row un-acked.

## 10. Deleting an event — the one deliberate exception

`op: delete` removes one or more event records **permanently**. It is the only
irreversible action in the system, and it knowingly bends the project's "no data
loss" rule (`AGENTS.md`). That is stated here rather than buried, because the rule
is otherwise absolute and a reader needs to know exactly where the exception is.

The frame carries either one record (`{"op":"delete","id":"<32-hex>"}`) or a
selection (`{"op":"delete","ids":["<32-hex>", …]}`), up to 1000 ids per frame.
A multi-row selection is ONE frame: the gateway reads the records in one pipeline,
writes the audit rows in one `MULTI` per 200, and deletes the records in one
pipeline per 200 — instead of 4N sequential round trips. The reply is
`{"op":"deleted","ids":[…]}` for a batch (`{"op":"deleted","id":…}` for a single
delete, kept for older clients).

### 10.1 What it does, and what it cannot undo

```text
HSET hist:delete-<key>-<ms>             the AUDIT ROW, written first
ZADD idx:history <ms> delete-<key>-<ms>
DEL  event:<key>                        the record
ZREM idx:event:all idx:event:open idx:event:closed idx:source:<device>
                                        its index members
```

For a batch, all audit rows are written before any record is deleted (in chunks of
200). The client coalesces the incoming `deleted` frames into one state update so a
bulk delete of N rows is one React render, not N.

**The audit row comes first, and aborts the delete if it fails.** A delete is the
one operation that never enters the worker pipeline — the record is destroyed, so no
delivery exists for it to fork into `hist:` — which means this is the only place the
trail can record that a human erased something. Losing that row would be worse than
a failed delete, so the order is write-then-delete, not delete-then-log. The row is
built from the record read just above, because afterwards there is no summary,
device or severity left to describe
([history.md](history.md) §3.2).

Both keys must go together. `ZADD` members never expire on their own, so a
leftover index entry is a **dangling id**: backfill reads it, finds no record, and
the event is silently missing from history in a way that looks like corruption
rather than like a deliberate delete.

What it does **not** touch, and why:

| Not touched | Reason |
|---|---|
| Any other record's `count` | There is one record per condition, so deleting the record removes its count with it. The fold owns `count`; a second writer decrementing it would race the fold. |
| `journal:{key}` | Keyed by the record, and a LIST beside it rather than fields on it. The fold owns the hash and rewrites it atomically, so the notes live elsewhere and survive a record delete ([journal.md](journal.md) §2.1). |
| The ingest stream | Nothing to touch: an entry is removed from `fw:stream:ingest` as soon as it has been folded. Only an arrival still in the backlog at delete time would re-create the record when it is processed. |
| The Valkey AOF | Every pod's append log still holds the write that created the record until its next `BGREWRITEAOF`, which now happens at 32 MB of growth rather than on a clock — so the window is bounded by write volume, not time. AOF replay after a crash inside that window can therefore resurrect a just-deleted record ([valkey.md](valkey.md) §4.2). |

So: gone from the board and from history, but present in each Valkey pod's AOF until
that pod's next rewrite. Anyone relying on delete for compliance (GDPR-style erasure)
must know this.

### 10.2 All three verbs address the same object

Ack, close and delete all take the bare record key now. They differ in EFFECT, not in
what they name:

| Verb | Effect |
|---|---|
| ack | two fields on the hash; the row keeps firing, marked as claimed |
| close | `state=closed`, and the key moves from the open index to the closed one |
| delete | the hash and its members in `idx:event:all`, `idx:event:open`, `idx:event:closed` and `idx:source:<device>` are removed |

There is no ambiguity to resolve by naming an event id, because there is no longer a
separate per-delivery object to name ([valkey.md](valkey.md) §2). Delete removes the
record hash plus its members in the global, open, closed and per-device indexes
(`DEL` + `ZREM` in one pipeline per 200 keys).

`op: delete` appears **only on event rows** (All events). Not on Open alerts, Live events, History or Event Storm.

| Row | Close | Delete |
|---|---|---|
| Open alerts | retire the condition | **not offered** |
| All events | retire the condition this row is | remove the record (it disappears from every tab) |
| Live events / History / Event Storm | **not offered** (diagnostic/read-only views) | **not offered** |

**Why an alert row has no Delete.** It was offered there for a while, scoped to
`a.event.id` — the newest record behind the row. It worked, and it was still wrong:

```
before: All events 219
Delete event  ->  deleted live-106
after:  All events 218
on screen: the alert row, its Count, its Summary — all unchanged
```

An alert with Count 113 has 113 records behind it. Removing one changes a list the
operator is not looking at, leaves the row and its count intact, and the fold owns the
count so it cannot even decrement. An action whose effect is invisible and whose scope
is surprising is worse than an action that is not offered.

The verbs are therefore split by what the row *is*: an alert is retired (**Close**) and
a record is removed (**Delete**), and each verb lives on the row type it acts on.

For a multi-row selection of events, Delete's label reports the resolved count
(`Delete 3 events`). The earlier version was gated on `a.event?.id && targets.length
=== 1`, so with 2+ rows selected it stayed ENABLED while every id failed to resolve —
a clickable item that silently did nothing. That is the "right-click Delete does not
work" report.

Close from an event row is offered because the operator is looking at an arrival and
may be concluding the incident from it; forcing a tab switch to Open alerts to act on
the same record key is friction for no reason. Its targets are **deduplicated by
record key**, so a selection of five rows across two conditions offers `Close 2 alerts`,
not `Close 5` — sending the same close five times would be one close reported as five.

**No confirmation dialog.** Delete used to open a `window.confirm()`, on the reasoning
that the only irreversible action should ask first. It was removed: reaching a delete
already takes right-click → menu → a red item naming the record, which is three
deliberate steps, and a native modal on top of that trains an operator to dismiss it
without reading. The red item naming the id *is* the confirmation.

### 10.3 Verification

```bash
# 1. find a record key
kubectl -n fire-watch exec valkey-0 -- valkey-cli -p 6379 --no-auth-warning \
  ZRANGE idx:event:all 0 0

# 2. delete it through the gateway (or right-click → Delete)
#    expect {"op":"deleted","id":"..."} and every client's tail drops the row.
#    For a selection expect {"op":"deleted","ids":[...]}; the broadcast reaches
#    every pod's clients (not only the requesting socket).

# 3. both keys are gone
kubectl -n fire-watch exec valkey-0 -- valkey-cli -p 6379 --no-auth-warning \
  EXISTS event:<32-hex-key>               # 0
kubectl -n fire-watch exec valkey-0 -- valkey-cli -p 6379 --no-auth-warning \
  ZSCORE idx:event:all <32-hex-key>        # (nil)

# 4. deleting again reports the truth instead of claiming success
#    expect {"code":"no_such_event"}
```

Verified against the test cluster: record `1 → 0`, index score `1000 → nil`, second
delete `missing`.
