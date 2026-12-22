# Frontend

React single-page app served as static assets, talking to the WebSocket gateway.

## 0. UI framework

The chrome is **MUI** (`@mui/material` + emotion). The tables are not — they are
custom, because they carry behaviour DataGrid does not provide out of the box:
drag-to-resize columns with per-table persistence, a header that cannot scroll
away, shift/ctrl multi-select, and two stacked tables sharing one scroll offset.
Re-implementing those on DataGrid's API would change how the board behaves, so the
surface around the tables is MUI and the tables stay hand-built.

| Layer | Provided by |
|---|---|
| App bar, status chip, theme/palette controls | MUI `AppBar` / `Toolbar` / `Chip` / `IconButton` |
| View selector | MUI `Tabs` / `Tab` |
| Pane headings and actions | MUI `Stack` / `Typography` / `Button` |
| Filters, window / severity / page-size pickers | MUI `TextField` / `FormControl` / `Select` |
| Messages | MUI `Alert`, `CircularProgress` |
| Tables | custom (`ScrollTable`, `ResizableTh`) |
| Inspector / context menu | custom panel (positioned at the pointer, no MUI `Menu`) |

`buildTheme(mode)` creates one theme per resolved mode, memoised on `darkMode` —
rebuilding it per render would re-render every styled component on every socket
frame, because MUI propagates a new context value on identity change.

The palette is intentionally tight (48px toolbar, 40px tabs, 13px base, dense
inputs). This is an operations board read at a glance during an incident, not a
content site; Material's default sizing fits half the alerts on the same screen.

Two MUI defaults had to be overridden, both for the same reason — a flex column
shrink-wraps:

- `MuiToolbar` needs `width: 100%`, or it collapses to the width of its content
  and sits centred in the AppBar
- `MuiTabs` (with `variant="scrollable"`) shrink-wraps its labels, so it needs
  `width: 100%` too, and the Toolbar above it inherits the same shrink without it

**One separator, then a dark-green band.** The tab strip used to end with a 1px
border and the AppBar with another, 13px apart, with dead background between them.
The band (`--band:#14532d`, 6px, on `MuiTabs.list`) replaces both: it is the single
divider between the tabs and the data, and it is the app's accent rather than a grey
rule, so the boundary reads as part of the design.

The band needs **10px of `padding-bottom` on `MuiTabs.list`** to detach it from the
selected tab. A tab fills the list's content box, so without padding the rounded
green fill of the selected tab sits directly on the band and the two run together as
one thick block. The gap is deliberately wider than the band: at 6px the eye reads the
fill-plus-band as a single striped rule instead of as a fill and a separate separator.

Three MUI v9 details make this fiddly, and all three fail **silently**:

| Mistake | Symptom |
|---|---|
| styling `MuiTabs.flexContainer` | no effect — the slot was renamed to `list` in v9 |
| `<Stack alignItems="center">` as a prop | computed style stays `normal`; use `sx` |
| a plain `header { }` rule in `build.js` | MUI's AppBar **is** a `<header>`, so pre-MUI chrome CSS re-arms against it |

The third one was the actual cause of the double line: `build.js` still carried a
pre-MUI `header { padding-bottom:.75rem; border-bottom:1px solid; gap:1rem }`, which
drew the lower border and the 12px void. The lesson generalises — a component rename
can silently re-arm dead CSS — so the rule is gone and anything the top bar needs
lives in the theme, scoped to the component that owns it.

The CSP already allowed `style-src 'unsafe-inline'`, which is what emotion's
runtime style injection requires, so no CSP change was needed.

**Cost:** the bundle went from 169 KiB to 459 KiB (unminified) because MUI and
emotion are large. That is the price of the framework, accepted deliberately —
but it is the reason MUI stopped at the chrome. Pulling in DataGrid would have
added more on top of an already-heavy bundle, to replace tables whose behaviour
would then need rebuilding.

## 1. Topology

| Item | Value |
|---|---|
| Kind | `Deployment`, 3 replicas |
| Image | `image-registry.openshift-image-registry.svc:5000/fire-watch/frontend:<sha>` (nginx-unprivileged + built assets) |
| Port | 8080 (nginx listening unprivileged; OpenShift-friendly) |
| Exposure | OpenShift `Route`, edge TLS |
| State | none — 100% static, any pod can serve any request |
| Anti-affinity | **required**, `kubernetes.io/hostname` |
| PDB | `minAvailable: 2` |

## 2. Why a separate Route

The frontend is served over HTTPS by a Route; the gateway is a separate Route with WebSocket support. Keeping them apart means:

- the gateway's 1h route timeout does not apply to asset requests
- a gateway roll-out never invalidates a cached JS bundle
- each can be scaled and rolled back independently

## 3. Runtime configuration

The bundle is built once and configured at runtime, because build-time env vars would force a rebuild per environment:

```text
/usr/share/nginx/html/config.json   (mounted from ConfigMap frontend-config)
{
  "wsUrl": "wss://ws.fire-watch.example.com",
  "apiUrl": "",
  "backfillDefaultMinutes": 15,
  "resolveWsHostFromPage": false,
  "resyncSeconds": 60
}
```

| Field | Used by | Meaning |
|---|---|---|
| `wsUrl` | `resolveWsUrl()` | gateway WebSocket URL; empty sets the status to `misconfigured` |
| `apiUrl` | — | reserved; nothing reads it today |
| `backfillDefaultMinutes` | first `subscribe` | how far back to replay when the client has no `lastTs` yet (default in code: 15) |
| `resolveWsHostFromPage` | `resolveWsUrl()` | when true, substitute `location.hostname` into the URL (keeps the port) |
| `resyncSeconds` | resync timer | interval for `{"op":"resync"}`; the manifest sets `60`, and the code's fallback when the field is absent is `300`; `0` disables the timer (reconnect and tab-visibility resyncs still fire) |

`resyncSeconds` bounds how long a missed `close` frame can leave a stale row on
screen (see [websocket-server.md](websocket-server.md) §3.3).

nginx serves `config.json` and `index.html` with `Cache-Control: no-store`. The
built bundle and stylesheet are fingerprinted as `app.<12-hex>.js` and
`app.<12-hex>.css` and only those hashed names get `immutable, max-age=31536000`;
`app.css` was previously unhashed and could be served stale forever. The build
(`build.js`) rewrites both `index.html` references, and the frontend workflow
asserts a `dist/app.*.css` exists before building the image. The same build emits
`dist/favicon.svg` — the header flame mark — and links it from `index.html`.

## 4. WebSocket client requirements

| Requirement | Detail |
|---|---|
| Reconnect | jittered exponential backoff, 0.5s → 30s cap, infinite retries |
| Resume | on reconnect, send `subscribe` with `since` = last received event arrival timestamp (`brokerTs`) minus 5s overlap |
| Resync | send `resync` every `resyncSeconds`, on every reconnect, and when the tab becomes visible. A snapshot **replaces** the alert map, including when it is empty — merging would keep rows that have already retired ([websocket-server.md](websocket-server.md) §3.3) |
| De-duplication (transport) | live tail: `insertEvent` drops an entry with the same `id` AND `brokerTs`; All events: `insertAllEvent` drops a row with the same record `key` (`key ?? id`); alert frames: the client folds each `(key, deliveryId)` arrival once |
| De-duplication (occurrence) | one `count` per arrival: the client pairs the `op: event` and `op: alert` frames for the same `deliveryId` so it does not fold twice; when the frame carries `row.count` that server count is authoritative ([event-lifecycle.md](event-lifecycle.md) §5.4) |
| Ordering | sort by `brokerTs` (stream entry timestamp), not receive order and not producer `ts` — cross-worker delivery can invert ([event-lifecycle.md](event-lifecycle.md) §2) |
| `applied` code | **must** be honoured: `0` dropped (duplicate or stale) / `1` applied / `3` closed. `2` is a retired alias for `1`. Treating `0` as an applied event double-counts redeliveries ([event-lifecycle.md](event-lifecycle.md) §9) |
| Alert state | render from `op: alert` frames and, on connect, from the `op: snapshot` frame; never derive "is it open" or the count from the event list ([websocket-server.md](websocket-server.md) §§3.1–3.2) |
| Initial load | `op: snapshot` **replaces** the alert map, it is not merged: it is the complete open set, so an omitted row is genuinely closed. Merging would resurrect rows retired while the socket was down |
| `msgc` decoding | field may be gzip + base64. Decode with the native `DecompressionStream`; on failure render `[undecodable payload]` and keep the rest of the alert usable ([payload-and-compression.md](payload-and-compression.md) §5) |
| `msg` decoding | always plain — leave it alone (it is below the compression threshold by design) |
| Field naming | the wire says `msg` / `msgc`; the UI says **Summary** / **MsgCompleteString**. Renamed once, at the ingest boundary, by `toViewEvent()` in `src/lib.js` (§4.1) |
| `EVT_*` enrichment | `toViewEvent()` maps `payload.EVT_*` onto `device`, `agent`, `agentOwner`, `eventKey`, `environment`, `identifier`, `details`, `url` (§4.2b) |
| Severity display | `FATAL` > `CRITICAL` > `WARNING` > `HARMLESS` > `CLOSE`; `HARMLESS` / `CLOSE` are retirement events and are green, not grey, because "resolved" is a success state |
| Row colouring | opt-in, persisted; whole row tinted by severity with a 3px left bar. Off by default — at 1 000 events/min a fully tinted table is harder to scan |
| Severity colours | built-in tokens overridden by the shared `configuration.severity_colors` palette (`severityPaletteVars`); badge/row colour follows the DISPLAYED label (§5.1) |
| Theme | `auto` (follow `prefers-color-scheme`) / `light` / `dark`, persisted in `localStorage`; `auto` is stored as the *absence* of the key so a later OS change still applies |
| Buffering | render at most `N` rows (`EVENT_LIMIT` = 500) in the live table; older windows come from backfill. All events is capped at `ALL_EVENTS_LIMIT` = 1000 |
| Live tail | its own **tab**, not a drawer under the alert table. See §5.5 for why the drawer was replaced |
| Acknowledgement | an `Ack` column showing state, and the **action is a right-click menu item** on the row. State arrives on `op: alert` frames carrying `ack`, is re-read on reconnect and when the displayed key set changes, and is dropped locally on `applied: 1` because the fold clears it there ([acknowledge.md](acknowledge.md) §6) |
| Backpressure | none client-side; the gateway's per-connection outbound queue (`FW_MAX_OUTBOUND_QUEUE`) closes a slow consumer with `slow_consumer` instead of buffering |
| Visibility | the socket is not closed on tab hide; returning to a visible tab sends `resync` immediately (§5.5) |

### 4.1 Wire names vs. UI names

The message contract, the ingest stream and Valkey all use `payload.msg` and `payload.msgc` ([payload-and-compression.md](payload-and-compression.md) §1). Those names do not belong on a screen: `msgc` decodes to nothing useful to an operator, and calling the field "Message" collides with the event as a whole.

| Wire | UI | Where |
|---|---|---|
| `payload.msg` | **Summary** | live-events column header |
| `payload.msgc` | **MsgCompleteString** | live-events disclosure button |
| `count` | **Count** | alert and live tables |

The rename is a single pure function, `toViewEvent()` in `src/lib.js`, applied once in the ingest path. Components never read the wire names. That matters because:

- the vocabulary cannot drift field-by-field across rows
- the mapping is unit-testable without a DOM
- the original fields are preserved on the view event, so any caller still reading `evt.payload.msg` keeps working
- a missing payload yields `''`, never `undefined`, so a row can never render the literal text "undefined"

**The details fold reveals `msgc` and nothing else.** Two bugs lived here, and both were
visible as "there is a details link on every row":

1. The fold fell back to `JSON.stringify(evt.wire, null, 2)`. `toViewEvent` always sets
   `wire`, so the fallback was always truthy — measured **211 of 211** rows had a link —
   and what it opened was a raw debug dump of the record. The right-click menu's
   Information submenu already renders the same fields as a table, so the fallback was
   a second, unreadable way to see them. The link now appears only when the producer
   sent long-form text.
2. `toViewEvent` maps a compressed field with `asText`, and `String({__gz:…})` is
   `"[object Object]"`. The live path passes payloads through `decodePayload` first;
   the **query** paths (`allEvents`, `closed`) did not, so `msgc` reached the mapper
   still compressed and the fold rendered that string. Those paths now decode too, and
   `asPayloadText` yields `''` for anything that is not already text, so a missed
   decode hides the fold instead of showing garbage.

The general rule: **any path that maps a stored record must decode it first.** There
are three of them and they must stay in step — live frames, `op: allEvents`, and
`op: closed`.

### 4.2 Occurrence fields on the view event

The worker **does not annotate arbitrary payload keys**; the `EVT_*` contract has
no `CIF` / `AlarmIDKey` / `SupportGroupName` family, and no such columns exist in
the tables. What a row shows comes from the fold's record and the canonical
payload:

| View field | Source | Notes |
|---|---|---|
| `firstOccurrence` | record `firstSeen` (via `evt.firstOccurrence`) | falls back to a producer-side `FirstOccurrence` in payload, then the event's `brokerTs` |
| `lastOccurrence` | record `lastSeen` (via `evt.lastOccurrence` / `evt.lastSeen`) | falls back to `brokerTs` |
| `count` / `alertCount` | the fold's `count` on the record | one rollup per condition; not a per-delivery field |
| `alertState`, `alertClosedAt`, `alertClosedBy` | record `state` / `closedAt` / `closedBy` | rendered as the State chip |
| `device`, `agent`, `agentOwner`, `eventKey`, `environment`, `identifier`, `details`, `url` | `payload.EVT_*` (or wire aliases) | the configurable enriched columns (§4.2b) |
| `wire` | untouched wire record | what the inspector flattens |

**Fallback rule.** A bare event with no record fields is its own first *and* last
occurrence with `count: 1`; that is the honest answer for a single delivery.

### 4.2b The optional enriched columns

The picker offers ten keys. Two are `locked` (Severity is a badge, Summary is the
row's text — the table draws them itself and they cannot be hidden); the other
eight are generic cells, each one tick away and remembered per browser.

| Key | View field | Source | Default |
|---|---|---|---|
| `EVT_EventKey` | `eventKey` | `payload.EVT_EventKey` | **on** |
| `EVT_Device` | `device` | `payload.EVT_Device` | off |
| `EVT_Agent` | `agent` | `payload.EVT_Agent` | off |
| `EVT_AgentOwner` | `agentOwner` | `payload.EVT_AgentOwner` | off |
| `EVT_Environment` | `environment` | `payload.EVT_Environment` | off |
| `EVT_Identifier` | `identifier` | `payload.EVT_Identifier` | off |
| `EVT_Details` | `details` | `payload.msgc` — the **same** decode as `msgCompleteString` | off |
| `EVT_URL` | `url` | `payload.EVT_URL` | off |

**The renderable list and the offered list must not drift.** `COLUMN_DEFAULTS` is
what the picker lists; `ENRICHED_FIELDS` is what the table can render, and
`configuredColumns` walks the second one. For a while Identifier, Details and URL
were in the picker but not in `ENRICHED_FIELDS` — the checkbox worked, the header
appeared, and no cell was ever emitted, because there was nothing to emit. A
`lib.test.js` test now asserts both directions: every non-locked offered key has
a view field, and every view field is offered.

Details is not a separate field, only a second name for the decoded body. It
reads `payload.msgc` through the same `asPayloadText` the summary path uses, so
the compressed form can never render as `[object Object]`.

**Details and URL are clamped.** Both have no natural length bound — Details is
the whole body — so as ordinary `nowrap` cells either would set the width of the
entire table. `isClampedColumn()` routes them through a `.clipped` cell
(`max-width: 24rem`, ellipsis) with the full value in the `title` attribute. The
inspector remains the place to read the whole thing.

**Every column carries a width, and every column is draggable.** These columns
used to be emitted as a bare `<col />`, on the theory that the header label would
supply the width. It does not: the tables are `table-layout: fixed`, and the six
fixed columns already total 932px, so a widthless column is allotted **zero**.
The column existed, the checkbox in **Choose columns** flipped, the header `<th>`
was in the DOM — and nothing was visible. That is what "I can not see Identifier"
was, twice over: first the field was missing from `ENRICHED_FIELDS`, then it was
present but 0px wide.

Widths live in `ENRICHED_DEFAULT_W`, keyed by **view field** (`identifier`,
`details`, …) not by wire key and not by index. `useColumnWidths` accepts either a
positional array (the fixed columns, whose order never changes) or a by-name
object (these, whose visible set changes as they are hidden) — an index would put
a saved width on whichever column happened to land at that position.

**Order matters in `App`.** The width hooks index into `enrichedColNames`, which
is derived from `eventColumns`. Declaring them above `eventColumns` is a
temporal-dead-zone error at render: the board fails with `Cannot access 'x'
before initialization`, and no test here catches it because none of them evaluate
the component. A test asserts declaration order.

### 4.3 Column order

Every table leads with severity/identity, then time, then volume where it applies,
then the human-readable summary, then the configured enriched columns. Keeping the
tables in the same order means an operator's eye lands in the same place after
switching views.

| Open alerts | Live events (Reporting) | All events |
|---|---|---|
| Severity | Severity | Severity |
| First occurrence | State | State |
| Last occurrence | First occurrence | First occurrence |
| **Count** | Last occurrence | Last occurrence |
| Summary | Summary | **Count** |
| Ack | *(enriched columns)* | Summary |

`ALERT_COLS`, `EVENT_COLS` and `ALL_EVENT_COLS` are the fixed prefixes; the
configurable enriched columns (§4.2b) are appended after them.

Two more tables have their own fixed columns:

| History | Event Storm |
|---|---|
| Severity | Device |
| Received | Event key |
| Summary | Summary |
| Device | Configured (`limit / windowMs`) |
| Event key | Peak |
| Key | Shed |
| | Last breach |
| | Action (Dismiss) |

**The alert table has no Key column.** It used to be last, on the reasoning that a
stable identifier is read once rather than scanned — but that argued for moving it,
not for keeping it. The value is an opaque 32-hex hash of the condition: an address,
not information. Every action that needs it (close, ack, journal) holds it on the
row, and the **inspector** still shows it as its first field. History shows device, event key and the condition key (`Key`) as separate columns; Event Storm shows device and event key as separate columns.

`lib.test.js` asserts that the header list, the row's `<td>` count and the width
array stay in step, because a half-edit here shifts every cell under the wrong
heading.

With the fixed columns plus several enriched columns the tables are horizontally
tight, so:

- **no cell ever wraps.** A wrapped value corrupts the value — `EVT_AGENT-\n7730` is
  unreadable, and a timestamp split across two lines is worse than a scrollbar.
  Cells are `white-space: nowrap` with `text-overflow: ellipsis`; the container
  scrolls horizontally. The full text of any record is available from the
  right-click **Information** panel (§5.9).
- headers may still wrap, because a wrapped header costs a line while a wrapped
  value corrupts the value
- the tables are `table-layout: fixed` inside a `.tablewrap` with `overflow-x:
  auto`, so `min-width: 100%` keeps them filling the pane until the columns exceed
  it

#### A header that never scrolls away

Both tables pin their header. The mechanism is **two stacked tables** — one for
the header, one for the body — inside a flex column, where only the body is a
scroll container.

`position: sticky` on the `th` does not work here, for two independent reasons:

1. A no-wrap table needs `overflow-x: auto` on its wrapper, and setting
   `overflow-x` makes an element a scroll container in **both** axes. The sticky
   header then sticks to that box, which never scrolls vertically, so the header
   scrolled away with the rows exactly as before.
2. Even with that resolved, sticky is bounded by its containing block: when the
   table ends, the header goes with it.

Splitting the tables makes the behaviour structural rather than dependent on
scroll ancestry — the header cannot scroll because it is not inside a scroller.

Both tables share one `<colgroup>` and are `table-layout: fixed`, so the columns
line up. The body's horizontal scroll offset is mirrored onto the header, or a
sideways scroll would shear the header off its columns.

The height chain matters as much as the split: `#root` → `main` → `section` →
`.tablewrap` are all flex columns with `min-height: 0`. Without the `section`
rule the wrapper keeps its content height, `.tbody` has nothing to scroll, and the
whole section overflows instead — which is what pushed the header out of view to
begin with. Measured after the fix, with both bodies scrolled: the alert header
stayed at y=150 and the live header at y=305.

#### Time format

Every timestamp is rendered as **`YYYY-MM-DD HH:MM:SS`, 24-hour, local time**
(`formatClock` in `src/lib.js`). Hand-rolled, not `toLocale*`:

- locale-dependent output means two operators can see different strings for the
  same alert, and the format can change under them after an OS locale change
- the previous 12-hour clock lost the AM/PM distinction off the edge of a narrow
  column, so 01:05 and 13:05 looked identical
- the date was missing entirely, so yesterday's events were indistinguishable
  from today's

Local time, because an operator correlates against the clock in front of them; the
inspector shows the raw ISO and epoch values for anyone who needs UTC.

#### Resizable columns

Each header cell carries a 7px drag handle on its right edge (`role="separator"`).
Dragging sets a width for that column only; widths are persisted per table in
`localStorage`: `fw:colw:alerts`, `fw:colw:events`, `fw:colw:all`, `fw:colw:history`, `fw:colw:storm`, plus `fw:colw:alerts-enriched`, `fw:colw:events-enriched` and `fw:colw:all-enriched` for the configurable columns (keyed by view field).

**Widths are keyed by column LABEL, never by index.** They used to be keyed by
position, which is silently wrong the moment a column is added or removed: deleting
the "Msg count" column shifted every index past it, so an operator's saved widths
came back applied one column to the left. Nothing errored — the table just returned
with the wrong columns wide. A name-keyed entry for a column that no longer exists is
simply ignored, and a new column starts at its default.

A stored layout in the old index-keyed shape is migrated once on load, so an
existing layout is not thrown away on upgrade.

**There is no "reset columns" button.** It only existed to recover from that
bug. With names as keys there is nothing to recover from, and a control that exists
to undo a data-corruption bug is a poor use of a header.

Three deliberate choices:

- **`<colgroup>` with per-column widths, not flexbox.** The no-wrap rule means
  columns are fixed-width boxes; there is no meaningful "flex" when the content
  cannot reflow.
- **A minimum of 48px.** Without a floor a drag can collapse a column to nothing,
  and at zero width there is no handle left to drag it back.
- **Listeners on `document`, not the handle.** The pointer leaves a 7px handle
  almost immediately; a handle-local listener would stop tracking mid-drag.
  `body.resizing` keeps the `col-resize` cursor and suppresses text selection for
  the duration, or the drag selects the whole table.

All fixed columns and the configured enriched columns are resizable, each with its own default width (`ALERT_DEFAULT_W`, `EVENT_DEFAULT_W`, `ALL_EVENT_DEFAULT_W`, `HISTORY_DEFAULT_W`, `STORM_DEFAULT_W`, `ENRICHED_DEFAULT_W`). A widthless column in a `table-layout: fixed` table is allotted zero, so every column must carry one.

#### Making the two tables the same width

Every table must line up, and a few
pixels of offset is immediately visible as misaligned columns.

Note that resizable columns (§4.3) change this on purpose: once an operator drags
a column, the two tables are *no longer* the same width, because the widths are
per-table state. What stays true is that both containers occupy the full pane, so
the misalignment comes only from content and never from a layout bug.

Three things are needed for the containers to match, and the first two were each
wrong at some point:

1. **No `max-width` cap.** `main` used to be limited to 1200px, which wasted most
   of a wide monitor and forced the ten-column live table to wrap. It now fills
   the viewport.
2. **`width: 100%` on `main`.** In a flex column, removing `max-width` is not
   enough: the item shrink-to-fits its content and ended up narrower than its
   container. `#root` states `align-items: stretch` explicitly for the same reason.
3. **`scrollbar-gutter: stable` on the pane bodies.** Each tab's `.panelbody` owns
   the scroll, and reserving the gutter keeps the columns from shifting by the
   scrollbar width when a table crosses the threshold that needs one.

Measured after the fix (table widths, px):

| Viewport | Alert table | Live table | Delta |
|---|---|---|---|
| 1024 | 964 | 999 | −35 |
| 1152 | 1092 | 1092 | **0** |
| 1280 | 1220 | 1220 | **0** |
| 1536 | 1476 | 1476 | **0** |

Below ~1100px the ten-column live table cannot shrink past its nowrap minimum, so
it overflows (and scrolls) while the alert table still fits. That is the intended
trade-off: keeping identifiers unbroken matters more than matching widths on a
narrow window.

## 5. UI preferences

Everything here is client-side only (`localStorage`) — none of it is sent to the
gateway and none of it affects `applied` handling. Global configuration (column
names, severity colours, ingest schema) lives in Valkey instead
([configuration.md](configuration.md)).

| Preference | Values | Default | Storage |
|---|---|---|---|
| Theme | `auto`, `light`, `dark` | `auto` | `localStorage['fw:theme']` (absent = auto) |
| Colour rows | on, off | off | `localStorage['fw:rowColor']` |
| Operator name | free text (≤64) | empty | `localStorage['fw:operator']` — signs journal notes and acks |
| Selected tab | `alerts`, `events`, `all`, `storm`, `history` | `alerts` | `localStorage['fw:tab']` |
| Hidden columns | JSON array of `EVT_*` keys | `defaultHidden()` | `localStorage['fw:hiddenColumns']` |
| Nav rail expanded | `1` / `0` | expanded (`1`) | `localStorage['fw:nav']` |

Column widths are persisted separately per table (`fw:colw:<table>` — §4.3), keyed
by column name.

The selected tab is persisted because it is a **workspace preference, not
transient UI state**: an operator working All events should not be reset to Alerts
on every reload. An unknown stored value — including a `closed` left behind by the
removed tab — falls back to `alerts` rather than throwing or rendering an empty
page.

`localStorage` access is wrapped in `try/catch`: Safari private mode throws on
read, and a lost preference must never break the render.

The hidden-column set is the **complement** (`normaliseHidden` drops locked keys,
non-strings and duplicates); `defaultHidden()` hides every unlocked key that is not
marked `defaultOn`, which is all of them except `EVT_EventKey`. **Reset to
defaults** in the column picker restores it.

Both toggles are **icon buttons**, not checkboxes:

| Control | Icon | On-state |
|---|---|---|
| Theme | crescent (dark) / sun (light) — the icon shows the mode you would switch *to* | blue pill |
| Colour rows | palette | amber pill |

Implementation notes:

- real `<button>` with `aria-pressed`, not a styled `<input type=checkbox>` — dressing up a native checkbox means faking its box, and a fake box loses the keyboard and screen-reader behaviour the native control had
- inline SVG, not an icon font or emoji: no extra request, no font-loading flash, inherits `currentColor` so the theme handles it, and an emoji renders in the OS emoji font on one platform and as tofu on another
- the on-state is driven by `[aria-pressed="true"]` rather than a separate class, so the visual state and the announced state cannot disagree
- the two on-states are different hues (blue / amber). Two identical blue pills told you *that* both were on but not *which* was which
- the theme icon shows the destination mode, and its `aria-label` says `Switch to dark mode` / `Switch to light mode` — it never announces what is currently on, because `aria-pressed` already does

Theme is applied as `html[data-theme="<value>"]`, or no attribute at all for `auto`. The CSS keys off the attribute *and* `prefers-color-scheme`, so:

- no attribute + dark OS → dark
- no attribute + light OS → light
- attribute beats the OS, in both directions

### 5.1 Severity colours

Every severity is a token pair, so both themes stay legible. These are the
**built-in defaults** (`SEVERITY_COLOR_DEFAULTS` in `lib.js` and
`services/ws-gateway/src/severityColors.js`, mirrored as CSS tokens in
`build.js`); an operator can override any of the five from **Configuration →
Severity colours**, which stores the shared palette in PostgreSQL
`configuration.severity_colors` and emits CSS custom properties (`--sev-<key>-bg/fg`,
`--row-<key>`, `--row-<key>-fg`, `--bar-<key>`). The badge foreground is derived
by luminance contrast, and the row tint by blending the colour over the theme
background.

| Severity | Default badge | Row tint | Meaning |
|---|---|---|---|
| `FATAL` | **black**, white text | black | unrecoverable |
| `CRITICAL` | red, white text | red | service affecting |
| `WARNING` | amber, dark text | amber | degraded |
| `HARMLESS` | **green**, white text | green | informational retirement |
| `CLOSE` | **green**, white text | green | resolution |

`FATAL` is black in both themes — it is the one severity that must read as "this is not a colour, this is an outage". Because a black badge on a black row would lose its outline, the badge carries a 1px `rgba(255,255,255,.45)` inset ring, and the row's left bar is red rather than a darker black.

`HARMLESS` and `CLOSE` are green because resolution is a success state, not an absence of state. They are still ranked last in the alert table so an open `WARNING` never sorts below a resolved `CRITICAL`.

#### The badge shows the PRODUCER's severity, not the internal one

These five are **internal** values — the ingress maps a producer's eight-value
scale onto them ([event-schema.md](event-schema.md) §3). A producer never sends
`CLOSE` or `HARMLESS`; it sends `CLEAR` and `INFORMATION`. Rendering the mapped
value therefore showed operators a severity that does not exist in their own
vocabulary.

So the badge splits its two jobs:

| | Source | Why |
|---|---|---|
| **Colour** | the severity being DISPLAYED (`colourSeverity`) | colour is the primary signal, so it must agree with the word next to it |
| **Text** | `payload.EVT_Severity` | what the producer actually reported |

`toViewEvent` puts the producer value on `displaySeverity`, falling back to the
internal one for a record that carries no `EVT_*` payload (a legacy or internal
producer). A `CLEAR` therefore renders as a green **CLEAR** badge on a dimmed
retirement row: `CLEAR` maps onto the retirement colour, so nothing about the
retirement behaviour changes.

**The colour is NOT taken from the stored `severity` blindly.** That was the bug:
`colourSeverity(stored, displayed)` maps the displayed label back onto a colour
class, because the two sources can disagree on a CLOSED row.

An operator close sets `severity: CLOSE` on the record and **leaves `payload`
alone**, so the badge said **WARNING** in **green** — a colour belonging to a
different severity than the word beside it, on the one table where an operator is
reading the badge to decide how bad the incident was. The same happened to a
re-read row carrying an older event whose payload was still `MAJOR`.

The mapping mirrors `SEVERITY_MAP` in `services/http-ingress/src/normalise.js`:

| displayed | colour |
|---|---|
| `FATAL` | `FATAL` (black) |
| `CRITICAL`, `MAJOR` | `CRITICAL` |
| `WARNING`, `MINOR`, `INDETERMINATE` | `WARNING` |
| `INFORMATION` | `HARMLESS` |
| `CLEAR`, `HARMLESS`, `CLOSE` | `CLOSE` (green) |

An unrecognised label (a producer inventing its own value, an empty label, a
legacy record) falls back to the stored severity, which is what the colour classes
were defined for. Genuine retirements are unaffected: `CLEAR` and `HARMLESS` both
land on green.

Deliberately **not** renamed in the data: `severity` on the wire, in the fold and
in the alert hash stays internal. Only the label an operator reads is translated —
renaming the stored value would break every comparison in `event-fold.lua` and
`SEVERITY_RANK`.

#### A retirement row is dimmed, but NOT its severity badge

`tr.retirement td { opacity:.55 }` marks an ended episode, and it deliberately does
not apply to the first cell (`tr.retirement td:first-child { opacity:1 }`).

Opacity is multiplicative and cannot be undone by a child, so the badge has to be
exempted at the cell. Dimming it was the wrong trade: at 55 % an amber `WARNING`
reads as grey/unknown, which is the one thing the badge exists to prevent. The row
is still visibly retired through its timestamps, summary and key — the cells where
nobody is reading colour.

Column 1 is Severity in every table that has one (`ALERT_COLS`, `EVENT_COLS`,
`ALL_EVENT_COLS`, `HISTORY_COLS` all begin with it), so this is one rule in
`build.js` rather than a class sprinkled across the row components. The Event Storm
table is the exception: its first column is Device and its rows are not severity
tinted.

### 5.2 Whole-row colouring

Off by default. When on, every cell of a row gets the severity tint and the first cell gets a 3px inset bar of the same hue. The bar is not decoration — it keeps the severity readable when the table is scrolled horizontally and for anyone who cannot separate the tints.

Two deliberate interactions with the always-on styles:

- retirement rows lose their `opacity:.55`, because dimming would undo the tint that is the point of the mode
- `.dim` cells switch to `color:inherit; opacity:.7`, because the grey type colour has no contrast against a tinted background

Colour is never the only signal: the `sev` badge still carries the severity as text on every row.

### 5.3 Eventless frames — and the blank page they caused

A **content duplicate** is absorbed by the worker: the copy is not stored as a
second record, only the rollup moves; the gateway fans out an `op: alert` frame with
**no event attached** (carrying `row` when the record is open)
([event-lifecycle.md](event-lifecycle.md) §5.4). The client still has to update that
row's count — `count` is owned by the fold.

The first version of `applyAlert` handled that by falling back to `undefined` for
`severity` when the row was new. That produced a row with no severity, and the
Badge rendered it with:

```js
<span className={`sev sev-${severity.toLowerCase()}`}>{severity}</span>
```

`severity` was `undefined`, so this threw **during render**. React unmounts the
whole tree when a render throws, so the page went completely blank — the app
looked crashed, and a browser refresh was the only way back. Firing
`send-same-event.mjs` was enough to trigger it, because every repeat after the
first is a content duplicate.

Two independent fixes, because either alone would leave the other latent:

1. `applyAlert` will not create a row from a frame with **no event and no `row`**
   when the key has never been seen. When the gateway attaches `row` (the normal
   path now) the row is built from it; otherwise the next `resync` supplies the real
   row. Ignoring it cannot make the server's state wrong, only this client briefly
   stale.
2. `Badge` tolerates a missing severity and renders an `unknown` badge instead of
   throwing. A single malformed frame must never be able to blank the page, so no
   render path is allowed to assume a field is present.

An eventless frame for a row that **does** already exist still increments the
count and moves `lastSeen`, and never downgrades a known severity. Three tests in
`lib.test.js` pin all of this, including one that walks a frame sequence and
asserts every resulting row is renderable.

**Count is the server's, not the client's.** When a frame carries `row` (see
[websocket-server.md](websocket-server.md) §3.2), `row.count` is used verbatim —
it already includes the occurrence that caused the frame. Adding one on top
double-counted, so a CLEAR followed by a re-send showed `Count 2` for a brand-new
episode. The client only increments its own copy when no row is supplied, which is
the case against an older gateway.

### 5.4 Error boundaries: a bad row must not blank the board

Fixing the one `toLowerCase` call was not enough, for a structural reason: **a
throw during render unmounts the entire React tree.** Any malformed field,
anywhere, took the whole page black — which reads as a crashed app and is only
recoverable with a refresh. In a monitoring UI that is the worst possible failure,
because it happens precisely during an incident.

So there are now boundaries at two levels:

| Boundary | Contains |
|---|---|
| around `<App>` | a failure in the shell (header, config) |
| around each table | a failure in one pane's rows |

A broken row therefore costs **one pane**, and the boundary renders a fault panel
naming what failed. The intent is that a pane never goes silently empty: an empty
table reads as "nothing is happening", which is the most dangerous message to send
by accident, so the panel says explicitly that the rest of the board is still live.

Deliberately no automatic retry on catch — re-rendering the same bad data would
loop. The panel waits for the next state change or a reload.

This was verified by forcing a render throw in the alert table and confirming the
header, the other pane and the socket all stayed functional.

### 5.5 Four tabs: Open alerts, All events, Event Storm, History

The drawer is gone. It was a primary view with an accessory bolted underneath: it
could only be expanded or invisible, it competed with the alert table for vertical
space, and at `max-height:38vh` it either hid during an incident or ate a third of
the screen.

Four peer tabs replace it, because "what is firing", "what happened in this
window", "which device/key is storming" and "what did we receive per delivery" are
parallel questions rather than a hierarchy:

| Tab | Answers | Source |
|---|---|---|
| **Open alerts** | what is firing right now | `op: snapshot` on connect + `op: alert` live |
| **All events** | what happened in the last N, searchable | `op: allEvents`, a windowed query |
| **Event Storm** | which `(device, eventKey)` breached ingress storm limits | `op: stormEvents` → `storm:rec:*`, badge pushed by `op: stormSummary` |
| **History** | every individual delivery | `op: history`, a windowed query over `idx:history` ([history.md](history.md)) |

The Closed tab was removed (it was a fourth tab before Event Storm and History
were added): everything it showed is already answerable from All events, which
lists every stored record including the retirements (`severity: CLOSE`), carries a
**State** column joined from the fold, and can be narrowed with the severity
filter — so a separate 7-day closure window was a second view of the same records
with its own filters, its own badge and its own staleness rules to keep honest.
Fewer surfaces, one source of truth.

The server side stayed: `idx:event:closed` is still maintained by the fold and
`op: closed` still answers, because the index is what makes "what is closed" a
bounded read rather than a SCAN (`docs/websocket-server.md` §3.5).

A **left navigation rail** sits beside all of this, holding **Console** (the tabs
above), a **Reporting** submenu with **Report** (aggregated report over the PostgreSQL
history database, with the same preset/custom date picker as the History tab) and
**Live events** (the raw arrival feed, §5.6) and a **Configuration** submenu with the seven configuration pages: **Data to columns**, **Ingest schema**,
**Severity colours**, **Event retention**, **History retention**, **Journal** and **Event Storm**. The submenu is collapsed by default; on the expanded rail it drops down inline under its parent, and on a collapsed rail it opens as a fly-out beside the icon. The rail is collapsible and the choice is remembered;
collapsed it keeps its icons and `aria-label`s so it stays usable rather than
becoming a mystery strip. Configuration pages are NOT tabs: they are a different
kind of screen, and putting "Data to columns" beside "Open alerts" would imply it is
another way of looking at events ([configuration.md](configuration.md)).

Live events was previously a Console tab; it moved under Reporting so the diagnostic
tail sits beside the other reporting view rather than in the working board's tab
strip. Clicking any Console tab returns to the board from a Reporting or
Configuration page.

The events tables render their enrichment columns from the **global**
`data-to-columns` configuration plus the operator's local hidden list rather than a
fixed list: a rename applies to every user at once, while hiding a column is per
browser ([configuration.md](configuration.md) §§6, 10.1).

Badges come from `tabBadgeCount(tabId, counts)` in `lib.js`, which switches
explicitly per tab and **throws on an unknown id**. A tab opts out with
`badge: false` in `TABS` — **History** does, because its count would be the page
size the operator just picked (50/100/200) rather than a fact about the system. It used to be a ternary chain
ending in the Closed count, so adding the All events tab silently gave it another
tab's number — a count beside an empty table, which reads as a broken query rather
than a wrong badge. A new tab must now decide what its badge counts.

**All events vs Live events** is the distinction worth stating, because they look
alike: the live tail is an in-memory buffer of **arrivals since this page loaded**,
which dies on reload and holds at most 500 rows. All events reads **storage**, so it
survives a reload, reaches the full 7-day retention, and can be asked for a specific
window. Search is over the fetched page (bounded, so it stays instant); the window
is applied server-side, so a 1-hour query is cheaper than a 7-day one.

**All events lists CONDITIONS, not arrivals, and its badge therefore stands still
under a repeat.** `op: allEvents` reads `idx:event:all`, whose members are record
keys — the worker `ZADD`s the same condition again rather than adding a second
member ([valkey.md](valkey.md) §2). So three repeats of one alarm leave the badge
and the table exactly where they were, while Live events climbs by three and the
row's Count goes up. Measured on the cluster to settle it: 3 repeats of one
condition + 1 new one → `idx:event:all` = 2, `idx:history` = +4.

This is why the two badges legitimately diverge, and why **History** is the tab that
counts arrivals. It is also a trap for anyone testing locally: the dev harness used
to answer `op: allEvents` from its per-arrival log, so a frozen All events badge
could never be reproduced there — the harness grew while production would not. The
harness now folds by record key, and its live generator emits a new condition per
tick rather than cycling 12 fixed ones.

**The State column answers "is this incident open now".** The record is the condition
(`event:<key>`), and the fold maintains its `state` on that same hash. `_row()` reads
it as `alertState` / `alertClosedAt` / `alertClosedBy` on every snapshot, query and
`op: alert` row. A row that arrived live without a query (an `op: event` frame)
carries no state of its own, so the render path falls back to the client's own
`alerts` map: present there means `open`, absent means `closed`.

Three states, and `unknown` is deliberately **not** rendered as closed:

| Chip | Meaning |
|---|---|
| `open` (filled, error colour) | the alert this event belongs to is still firing |
| `closed` (outlined, success colour) | retired; the tooltip says when |
| `unknown` (dimmed) | no alert hash — expired, or the event never opened one |

Colouring `unknown` as `closed` would claim an incident ended when we simply do not
know, which is the same mistake the connection chip's `unknown` state exists to avoid.

A row can read `CLEAR` for severity and `open` for state, and that is correct: the chip
reports the alert's **current** state, not its state when the event happened. A CLEAR
from last Tuesday belongs to an incident that may have re-fired since, and "is it open
now" is the question an operator scanning a log is actually asking.

The chip stays live. An `op: alert` frame with `applied: 3` flips every All events row
for that key to `closed` immediately, and `1`/`2` flips them back to `open` — otherwise
the column would be a snapshot from whenever the tab was queried, and closing an alert
from Open alerts would leave its All events rows claiming `open`.

**Two filters on one row, severity first.** The severity picker leads because it is
the coarse cut an operator makes before typing anything — "only the criticals in the
last 24 hours". Its options are derived from the loaded rows (`eventSeverities`) so a
two-event window does not offer eight severities that match nothing, and the option
labels are the **displayed** ones, because those are the names on the badges.

That last point is the whole rule of the filter: **it matches the label the badge
renders**, `displaySeverity` falling back to the internal name. Matching the stored
`severity` as well looked helpful and was actively wrong — `MAJOR` maps down to
internal `CRITICAL` on ingest, so selecting `CRITICAL` returned rows badged `MAJOR`.
An operator who picks a value and gets rows showing a different one concludes the
filter is broken. One label, one meaning.

The mock had a matching defect: `mkEvent` derived `payload.EVT_Severity` from its
index and then let `overrides.severity` replace the stored severity, so the live
stream emitted `severity:'CRITICAL'` with `EVT_Severity:'MINOR'` — a badge that
contradicted its own row. That made the filter look broken in the harness while it
was correct in production. A fixture that contradicts itself hides the bug it exists
to exercise, which is why the producer value is now derived from the final severity.

**The tab is a query that stays live.** A query alone was a still photograph of a
live board: it answered once, on first open, and the list and its badge then sat at
whatever the count was at that instant. An operator watching the tab saw nothing
move. So a stored record that arrives while the tab is loaded is appended through
`insertAllEvent`, which de-duplicates on the **record key** (`key ?? id`) — unlike
the live tail's `insertEvent`, which keeps one row per arrival and de-duplicates on
`id` + `brokerTs`.

The asymmetry is the whole point, and it follows from the two questions:

| List | Question | A repeat of the same condition |
|---|---|---|
| Live events | what *arrived* | a distinct arrival — include it |
| All events | what is *stored* | same record key — update/ignore, not a second row |

Storage is one record per CONDITION at `event:<key>`, so a second row for the same
key would be a row the tab's own query could never return. `insertAllEvent` therefore
ignores an arrival whose `key` the list already holds, and a frame with `applied: 0`
(a redelivery the fold dropped) never touches the alert map.

The query reply is still authoritative for its window, but it is **merged** rather
than assigned: it only covers up to `untilMs`, so replacing the list wholesale
discarded anything that landed during the round trip and the list visibly went
backwards a moment after the operator saw it move.

**The list and its badge grow before the tab is ever opened.** The append used to be
gated on `loadedAt`, reasoning that a list of "events since page load" is a partial
answer and the authoritative query would overwrite it anyway. But `loadedAt` stays
`null` until the tab is opened, so the badge sat at **0** and the pane said "No events
in this window" while every other view was visibly busy — measured: Open alerts 4→5
and Live events 76→79 with All events frozen at 0.

A badge reading zero while the system is producing events is simply wrong. A partial
count that becomes exact on first open is not.

**The badge counts the WINDOW, not the page.** `op: allEvents` replies with a separate
`total` — one `ZCOUNT` on the same range — and the badge reads that. Counting the
fetched rows was the same bug in a different guise: the list is capped at
`ALL_EVENTS_LIMIT`, so a full window would have shown the cap, and a refresh on
another tab showed **0** because nothing had been fetched yet. `total` is `null` until
a query answers, because "we have not asked" is not "there are none"; the badge falls
back to the row count only during that first in-flight query.

**The window is fetched once on CONNECT, not on first open.** One bounded query per
connection is a fair price for a badge that is never wrong. `total` is the server's
`ZCOUNT` for the window; a live arrival increments `windowAdded` once a query has
answered, and a delete decrements it, so the badge (`total + windowAdded`) cannot
drift from the list. Changing the range clears `loadedAt`/`windowAdded` and re-queries.

**No heading and no count chip in a pane header.** The tab strip sits directly above
and already names the pane, and its badge already carries the count. A heading
restating the selected tab is the one control on screen that tells the operator
nothing, and on a live tab the two counts could disagree for a frame — two numbers
side by side, one of them stale, is worse than one.

This applies to the data panes. **Open alerts** lost its whole header row, because
after the heading and chip were removed there was nothing left in it — an empty 40px
band of vertical space above the data. **Live events** (a Reporting page, not a tab) carries a
heading and the `N of last 500` chip, which carries the buffer LIMIT, the difference
between "all of it" and "the newest slice", which matters when reading a tail. **All events** keeps a row for its own controls, and **Event Storm** has a description plus a `Refresh` button; **History** has its own window / custom date-time range / severity / page-size / refresh row.

**The refresh button belongs next to the control it re-runs**, not pushed to the far
right. On All events that is the window picker and the severity filter: the button
re-reads the window those narrow, so they are one group. A status caption stays at
the right edge — it is a status line, not a control, and separating it from the
buttons is what makes the grouping read correctly.

It is **labelled `Refresh`, not an icon**. A bare glyph beside four equally-quiet
controls did not answer "does this pane re-read itself?", which is a question an
operator had to press it to find out.

It is also **docked immediately after the search field**, not pushed to the pane's
right edge. Two changes were needed: dropping `marginLeft: auto` on the button, and
making the search field stop GROWING (`flex: 0 1 <basis>` rather than `1 1 <basis>`).
A growing field consumes all the slack and drags whatever follows it to the far
edge, which is how the button ended up a screen away from the box it re-reads. Query-backed tabs also re-read on **every tab
entry** ([history.md](history.md) §5.1) — a pane whose content silently ages is
worse than an empty one, because it reads as current.

**A click on the ALREADY-SELECTED tab also re-reads it**, and that took a workaround.
MUI will not report it: `Tab.handleClick` only calls `onChange` when `!selected`, so
`setTab` never runs, the effect's signature is unchanged, and no query is sent.
Measured in the browser on All events: **one `allEvents` frame for the first click,
none for the second** — the pane kept its rows while looking freshly opened, which is
the exact failure the entry-refresh rule exists to prevent. `Tab` *does* always call
the `onClick` prop, so the tabs report re-clicks there and a `tabNonce` counter is
bumped; the query effects key on it. All events, Event Storm and History re-read on
every entry and on re-click — the live tabs stream their own updates.

**One interaction, one query.** The window picker used to call `loadAllEvents`
directly while the tab effect also fired on `allEvents.range`, so a single range
change sent **two identical frames** — measured on the pre-fix build as well, so it
predates the re-click fix. The picker now only sets state (`setAllEventsRange`) and
the effect is the single fetcher, which is how History already worked. Verified:
each tab click adds exactly one frame, a range change adds one, the Refresh button
adds one.

**Two chips joined by a line: connection → database.** They are separate because
they fail separately — the socket can be perfectly healthy while the gateway's reads
fail, which is a stale board behind a green chip. The line between them shows the
COMBINED state (`linkState` in `lib.js`), so "everything is fine" is one glance rather
than two readings:

| Line | Meaning |
|---|---|
| green, pulsing | socket connected **and** database readable |
| red, static | either side has definitely failed |
| grey, static | not known yet — nothing attempted, or no health report received |

Three states, not two, because "not told yet" is neither healthy nor broken.
Rendering unknown as red would cry wolf on every page load; rendering it green would
be a lie. A **dropped socket is red, not grey**: we know the path is down, and dressing
a definite failure up as uncertainty helps nobody.

The pulse runs **only** when green. A slow pulse reads as "this path is live"; pulsing
a failure would add motion at the moment an operator needs to concentrate. It is
disabled entirely under `prefers-reduced-motion`, since it carries no information the
colour and the chips do not already carry.

The connection chip is a MUI `Chip` labelled with the socket state, which has five
values:

| Value | Colour | Meaning |
|---|---|---|
| `idle` | amber outline | before the first connect attempt |
| `connecting` | amber outline | first attempt in flight |
| `connected` | green filled | subscribed; snapshot delivered, live frames flowing |
| `reconnecting` | amber outline | dropped, backoff retry in progress |
| `misconfigured` | red outline | `wsUrl` empty — will never connect |

It was `open` until recently, which read as the **Open alerts** tab directly
underneath it; the value was renamed rather than relabelled, so no comparison is left
referring to a state name that no longer exists.

The chip reports the SOCKET, not the cluster: it can read `connected` while Valkey
is down and the board is stale.

The tab bar is a real `role=tablist` with `aria-selected` and Arrow key
navigation. The active tab is marked by **both** a colour change and a filled
background, because colour alone fails for anyone who cannot separate the two hues.
MUI's `TabIndicator` is **disabled** (`display: none`) rather than kept alongside it:
a 2px underline drawn directly under a rounded fill reads as a rendering seam, and it
is two signals for one state.

The fill's alpha is deliberately low (`.12` light, `.18` dark). A solid primary block
would compete with the severity colours in the table below, which are the actual
signal being scanned; the selected tab only has to be unmistakable, not loud. Hover
gets its own faint tint, and `&.Mui-selected:hover` is set explicitly — otherwise
hovering the current tab washes it toward the unselected hover colour and it looks
like it is being deselected.

MUI marks the selected tab with `.Mui-selected` on the Tab root and applies the label
colour through `.MuiTab-root.Mui-selected`, so the fill lives on `MuiTab.root` rather
than on the `label` node. Styling the label instead centred the background on the
text, not on the clickable area.

The selected tab is persisted (`localStorage['fw:tab']`) so a reload lands where the
operator left off, and an unknown stored value falls back to `alerts` rather than
rendering an empty page.

### 5.6 Live events page (Reporting → Live events)

**What it is for.** It is the raw ARRIVAL feed — one row per delivery, in arrival
order — and it is a diagnostic view, not the working surface. The alert table
answers "what is firing"; the tail answers "what did we actually receive, and
when", which is what you need when the two disagree. Concretely:

- prove the pipeline is alive when no alert changed (producers send `CLEAR` or
  `HARMLESS` continuously, which retire rather than open)
- see an event that was **absorbed** as a duplicate — it moved the alert's Count
  and Last occurrence but created no alert row of its own, so the tail is the only
  place its arrival is visible
- see events that never reached the alert fold at all (`applied: 0`)
- inspect the full record, including fields the tables do not show

**Count is on All events, not on the tail.** It is the **alert's** occurrence rollup —
how many times the condition has been reported — fetched in the same `HMGET` that
carries `state`, so it costs nothing extra. It is NOT a per-event number: the `EVT_*`
schema has no `Count` field and the ingress never adds one, so anything per-event would
render a constant 1. A cell with no alert hash renders `—`, not `0`, because an expired
alert is unknown rather than zero.

**A live arrival must fill Count from the client's own alert map.** Only
`op: allEvents` replies are enriched with `alertCount`; an `op: event` frame carries no
alert state. So a row that arrived live showed `—` for Count while a row for the SAME
alert, fetched by a query, showed the real number — the same alert reading `3` or `—`
depending on how its row got on screen. The render path now falls back to the `alerts`
map the client already maintains from the fold's frames, with server-supplied values
still winning where present (`docs/frontend.md` §5.5).

The two tables therefore have **different column lists** despite sharing a row
component:

| | Columns |
|---|---|
| Live events | Severity · State · First · Last · Summary · enrichment |
| All events | Severity · State · First · Last · **Count** · Summary · enrichment |

The tail is one row per DELIVERY, so an alert's rollup repeated on every row of it would
invite exactly the misreading "three rows, one number, which is which". All events is a
window over stored events, where "how often did this fire" is a real thing to scan.

The old `Count` column this replaces was labelled "Msg count" and read the producer's
own payload field — which does not exist, so it rendered a constant **1**. The dev
harness fabricated `Count: (i % 5) + 1`, which made the dead field look meaningful and
hid the problem for as long as it existed; it now emits no `Count`, so the mock has the
same shape production does.

**The tail is NOT seeded from the alert snapshot.** It used to be: on connect the
gateway sends a `snapshot` of open alerts carrying each one's newest record, and the
client pushed those into the tail so the pane was not empty. The result was exactly
one row of unexplained age after every refresh — the alert's `lastId` record, which
can be hours old, sitting in a feed that otherwise means "arrivals since you
connected". An operator cannot tell whether that row just arrived or was left over,
and there was no way to distinguish it because it carried no marker.

So the tail shows **arrivals only**, and history on connect comes from the real
backfill instead: `subscribe` replays the events in the window since `since`
(15 minutes by default) from the global index. A refresh therefore shows a genuine
time range, and the newest row is a real arrival rather than whatever the fold
happened to leave as `lastId`.

**The Live events page is read-only for row actions.** It has selection disabled and
no right-click menu — every action on a row belongs to the alert or stored record
and lives on Open alerts / All events (§5.8.1, §5.9). It renders its own heading, the `N of last 500`
chip and a Pause/Resume button (§5.8); no Count column.

### 5.7 The Closed tab, and why it was removed

A tab listed what retired in the last 7 days (`op: closed`, newest closure first,
its own filter row, its own `stale` chip and its own badge). It has been removed as
redundant: **All events already lists the same records.** Every retirement is a
stored event with `severity: CLOSE`, All events carries the fold-joined **State**
column, and its severity filter narrows to exactly those rows — so the second tab
was another view of one source of truth, with a second set of filter rules, badge
semantics and staleness states to keep correct. Its slot in the tab bar is now
taken by **Event Storm** and **History** (four tabs in total).

What that tab needed, and where each need now lives:

| Need | Now |
|---|---|
| see a retirement | All events, `severity: CLOSE` (the badge reads `CLEAR` — the producer's own label) |
| know whether a record's alert is still firing | the **State** column on Live events and All events |
| when it closed | the record's `lastOccurrence`, plus `alertClosedAt` in the inspector |
| filter to closures | the All events severity select |

**The server side is unchanged and still supported.** `idx:event:closed` is
maintained inside `event-fold.lua` in the same atomic step as `idx:event:open`, so
a record can never be in both or neither, and `op: closed` still answers with the
retired rows ([websocket-server.md](websocket-server.md) §3.5). Keeping the index
is what makes "what is closed" a bounded `ZRANGEBYSCORE` rather than a `SCAN`, and
`scripts/verify-close.sh` asserts the index movement directly.

Removed with the tab: `CLOSED_COLS`, `ClosedRow`, the `closedState` reducer, the
`closed`/`closedCount` frame handlers, `loadClosed`, `loadClosedCount`, the
`countOnly` branch of `op: closed`, `readClosedCount`, `filterClosedAlerts`,
`closedSeverities` and the `.closedfilters` CSS. `tabBadgeCount` lost its `closed`
branch.

### 5.8 Pause

The `❚❚ Pause` button freezes the **render**, not the socket. The socket keeps draining into the buffer, so resuming shows everything that arrived while paused instead of silently skipping a window.

- a snapshot is taken on the transition into pause, so the frozen list is exactly what was on screen and does not creep forward
- the button is `aria-pressed` and changes to `▶ Resume` plus a `paused` marker, so a paused view is never mistaken for a quiet stream
- the count in the handle shows the frozen length while paused; on resume it jumps to the true length, which is itself evidence that nothing was dropped

### 5.8.1 Row selection

Both the **Open alerts** and **All events** tables support multi-select, through one
shared hook (`useRowSelection`) rather than two copies. The convention is the
file-manager one:

| Gesture | Effect |
|---|---|
| plain click | select only this row, and move the anchor |
| shift+click | select the range from the anchor to this row |
| ctrl/cmd+click | toggle this row, leaving the rest alone |
| Escape | clear the selection |

The **anchor** is what makes shift-click predictable. Without it, shift-click would
range from whatever was selected last — which, after a shift-range, is the far end of
that range rather than where the operator started.

Two properties worth knowing:

- **Shift ranges resolve against the rendered row order**, not the selection, so
  "everything between these two on screen" is literally what gets selected.
- **Only rows still on screen count.** The selection is filtered against the current
  row keys on every render, so a bulk action cannot fire at a row that has been
  retired, deleted, or filtered out from under the operator.

Right-click respects the selection: inside a multi-row selection the menu acts on
**all** of it and says so (`Delete 3 events`), and outside it the menu targets that
one row. That is the same rule the alert table uses, and it exists because a menu that
silently acts on less than the screen shows as selected is worse than no menu.

The two selections are **independent**. Selecting alerts and selecting events are
different intents, and a single set spanning two id spaces would make every consumer
filter a mixed collection.

**The Live events page has neither.** No selection, no right-click, no row actions. It
is a diagnostic tail — rows scroll past at stream rate, so a menu opened on one would
usually describe a record that is no longer under the pointer. Every action a live row
could offer is an action on the ALERT or on the stored RECORD, and both are one click
away in Open alerts and All events, where the row is the thing being acted on. Three
action surfaces for one row was three places to keep in step for no gain; the row now
carries no `aria-selected` and no handler at all.

### 5.9 Record inspector

Right-clicking a row in **Open alerts**, **All events**, **History** or
**Event Storm** opens a panel at the pointer. The first level lists the actions
for that row plus **Journal (n)** (when the row carries a record key) and the
intrinsic **Information** row; Information opens the second level:

```text
level 1                          level 2
┌──────────────────────┐         ┌──────────────────────┐
│ Acknowledge / Close  │  ──────▶│ ← record key         │
│ Delete (All events)  │         │ every field, flat    │
│ Journal (n)          │         └──────────────────────┘
│ Information          │
└──────────────────────┘
```

The split exists because the previous panel showed actions and the whole field
dump together: a routine acknowledge sat next to ~40 lines of JSON. Actions are
now one click and the detail is opt-in, and there is room to add actions later
without the menu becoming a wall of text. History rows offer only Journal and
Information; Event Storm rows offer **Dismiss breach** (danger styled) and
Information.

`Information` lists **every key/value pair of that record** — including `payload`
keys the table does not show.

| Detail | Behaviour |
|---|---|
| Actions | the panel renders the row's actions, then `Journal (n)` when the row has a record key, then its intrinsic `Information` row; the back link returns to the action list |
| Source record | the untouched wire record (`evt.wire`), not the view event. Otherwise every field would appear twice, once as `payload.EVT_Agent` and once as the derived `agent` |
| Nesting | objects and arrays are flattened to dotted / indexed paths (`payload.nested.depth`, `tags[0]`) rather than stringified — the point is to see inside `payload`, not `[object Object]` |
| Redundant id | `id` is dropped when it equals `key` (they are the same record address); it is kept when no `key` exists (`dropRedundantId`) |
| Timestamps | rendered as `YYYY-MM-DD HH:MM:SS (raw)` — the same clock the tables use, with the original value kept in parentheses. Matched by FIELD NAME (`brokerTs`, `closedAt`, `firstSeen`, `lastSeen`, `ts`, `firstOccurrence`, …), not by sniffing values, because a bare number is ambiguous: a count of `1794319171950` and a timestamp of the same value are indistinguishable, and guessing would rewrite a legitimate number. Epoch ms, epoch seconds and ISO strings are all accepted; an unparseable value falls back to the raw string rather than printing `Invalid Date` |
| Absent vs. null | `undefined` keys are omitted (an absent field is noise); `null` is shown, because absence and explicit null are different facts. `0` and `false` are values and are shown |
| Still-compressed fields | labelled `[gzip, N base64 chars]` rather than dumping base64 |
| Cycles | detected with a `WeakSet` and reported as `[circular]`; a malformed payload must never blow the stack on a right-click |
| Size | `620px` wide, `max-height:min(560px, 100vh-1rem)`, from the stylesheet only; measured from the element (`offsetWidth/offsetHeight`) before clamping, because the Information view is taller than the action list |
| No horizontal scroll | `table-layout:fixed` with a 34% key column and `overflow-wrap:anywhere` on values. Without it the table sized to its longest cell and the panel grew a sideways scrollbar |
| Positioning | clamped to the viewport **using the element's measured size** (`offsetWidth/offsetHeight` after layout), re-run when the view toggles because the Information table is a different height from the action list. The size is deliberately not duplicated in JS — the two copies disagreed when the panel grew, and the stale clamp pushed it off the bottom of the screen |
| Information is intrinsic | the panel always renders its own **Information** row, and caller-supplied actions are filtered for that label. A row that added one anyway produced TWO identical entries, and because the injected one was not wired to `setView('info')` it did nothing when clicked — that exact bug shipped |
| Dismissal | Escape, click outside, or the ✕ button. The ✕ is present in both levels; the back link returns to the action list |

**Why Information exists instead of wrapping cells.** Cells never wrap (see §4.3),
so a long value is necessarily clipped at a narrow width. The record is therefore
read here, in a panel that can be as tall as it needs, rather than by reflowing the
row and pushing every other column out of alignment.

### 5.10 Acknowledge is a menu action, not a button

The `Ack` column shows *state*; the *action* lives in the right-click menu. Rationale:

- acknowledging is destructive-ish and one-way for the episode, so it should not sit one stray click away in a dense table row
- the menu already opens on every row and already shows the record, so the action sits next to the evidence for it
- it keeps the alert table at 6 fixed columns instead of 7, which matters at 1 000 events/min

It is offered on **Open alerts only**. The All events menu offers Close, Delete,
Journal and Information — an event row is a stored record, and ack is an
episode-level claim on the open alert, so the claim lives where the alert row is.
The key arrives on the frame rather than being derived in the browser: it is a
32-hex record key, and a second implementation of the hash would drift from the
server ([valkey.md](valkey.md) §2).

When the alert is already acked the menu item is present but disabled and reads `Acked by <name>`, with the timestamp in its tooltip. A disabled item is used rather than removing it, so the menu does not change shape between rows.

An acked row is marked with a left bar and an `acked · <name>` tag. It is deliberately **not** dimmed, struck through or hidden: *acked* is not *resolved*, and a struck-through key on a black FATAL row reads as closed while the condition is still firing.

The alert table resolves the inspector record from the **latest applied event** for that key, so right-clicking an alert shows the enriched fields of the occurrence that put the row there.

## 6. nginx configuration notes

The server block is the `frontend-nginx-conf` ConfigMap in
`k8s/base/42-frontend.yaml` (the image also carries the same block in
`services/frontend/nginx.conf`):

```nginx
server {
  listen 8080;                     # unprivileged; never 80 under the restricted SCC
  root /usr/share/nginx/html;
  index index.html;

  location = /config.json { add_header Cache-Control "no-store" always; try_files $uri =404; }
  location = /index.html  { add_header Cache-Control "no-store" always; }

  # quoted: an unquoted {12} is read as a block opener by nginx
  location ~* "\.[0-9a-f]{12}\.(js|css)$" {
    add_header Cache-Control "immutable, max-age=31536000" always;
  }

  location /        { try_files $uri $uri/ /index.html; }
  location = /healthz { access_log off; add_header Content-Type text/plain; return 200 "ok\n"; }
}
```

Never `listen 80` in the image: OpenShift runs with an arbitrary UID and cannot bind < 1024 without a capability grant that the SCC will refuse.

The cache rule is deliberately narrowed to **fingerprinted** filenames. `app.js`
and `app.css` are unhashed in source and rewritten to `app.<12-hex>.js` /
`app.<12-hex>.css` by `build.js`; an earlier blanket rule served `app.css`
immutable forever, so a stylesheet change never reached a browser that had already
loaded it.

## 7. Probes

| Probe | Path | Notes |
|---|---|---|
| startup | `GET /healthz` | 12 × 5 s — bounds the liveness delay while nginx binds |
| readiness | `GET /healthz` — static 200 | |
| liveness | `GET /healthz` | 30 s, after a 10 s delay |

The probes are intentionally trivial: the frontend has no dependencies, and a dependency-aware probe would restart pods during a gateway outage, which is exactly when the UI must stay up to show the reconnect state.

## 8. CSP and security headers

```nginx
add_header Content-Security-Policy "default-src 'self'; connect-src 'self' ws: wss:; img-src 'self' data:; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'" always;
add_header X-Content-Type-Options "nosniff" always;
add_header Referrer-Policy "no-referrer" always;
```

The manifest sets `connect-src 'self' ws: wss:` because the gateway origin is
supplied at runtime in `config.json` (and may be a NodePort/`resolveWsHostFromPage`
host). A deployment that pins one `wsUrl` can narrow `connect-src` to that origin;
whatever is configured must allow the WebSocket scheme, or the browser silently
blocks the socket.

The CSP has one constraint for theming: `data-theme` is an attribute, not inline style, so it needs no `script-src` or `style-src` relaxation. `style-src 'unsafe-inline'` is already present and is required by React's inline styles, not by the theme.

## 9. Sizing

| Aspect | Value |
|---|---|
| Requests | 20m CPU, 64Mi RAM |
| Limits | 200m CPU, 128Mi RAM |
| HPA | none — static serving is cheap; 3 replicas is the H/A requirement |

## 10. Verification checklist

```bash
kubectl -n fire-watch get route frontend -o jsonpath='{.spec.host}{"\n"}'
curl -sI "https://$(kubectl -n fire-watch get route frontend -o jsonpath='{.spec.host}')/" | head -20
curl -s  "https://$(kubectl -n fire-watch get route frontend -o jsonpath='{.spec.host}')/config.json"

# delete a pod; the app must keep loading from the other two
kubectl -n fire-watch delete pod -l app.kubernetes.io/name=frontend --field-selector status.phase=Running
```

Theme and row-colour preferences survive a pod replacement: they are in `localStorage`, not on the server. Only a user clearing site data loses them.


## Event Storm tab

A board tab listing the breaching `(device, eventKey)` pairs recorded by the
http-ingress storm protection ([http-ingress.md](http-ingress.md) §5.1). Columns:
**Device**, **Event key**, **Summary** (the event summary recorded at breach time),
**Configured** (`limit / windowMs` recorded at breach time), **Peak**, **Shed**,
**Last breach**, **Action** (`Dismiss` button). Backed
by `op: stormEvents` → Valkey `storm:rec:*` (written only on a shed,
`configuration.storm.record_ttl_ms` TTL, default 1 h). Has its own tab badge (number of
breaching pairs) and a `Refresh` button; fetched when the tab is selected, on every
entry and on re-click.

The badge and the row list are pushed by the gateway (`op: stormSummary`, polled
every `FW_STORM_PROBE_MS`, carrying the bounded breach snapshot as well as the count,
plus `hello.stormCount`/`hello.stormLatest`), so an open Event Storm tab updates
without a refresh or re-entering the tab. While any breach record exists, the
**Event Storm** tab label is red and blinks (`.storm-alert`); dismissing all
breaches stops it immediately, and an undismissed breach stops it when its record
TTL expires (default 1 h). This is the "smoking gun" for whether a storm is still
ongoing: `Last breach` is the newest shed for that pair, `Shed` accumulates the
shed events and `Peak` is the highest counter observed.

Each row has a **Dismiss** button (also in the right-click menu, danger styled)
sending `op: dismissStorm` with `{hash}`; the gateway deletes `storm:rec:<hash>`
and the `storm:<hash>` window counter, replies `op: stormDismissed` and broadcasts
it so other open boards remove the row too. The tab is not included in the
selection/ack/close/delete machinery; Event Storm is not affected by the Open
alerts / All events selections.
