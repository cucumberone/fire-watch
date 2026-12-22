/**
 * Build with esbuild — no bundler config to keep correct, no framework CLI.
 *
 * Produces:
 *   dist/index.html      shell (no-store, so a deploy is picked up immediately)
 *   dist/app.[hash].js   the bundle (immutable cache)
 *   dist/app.[hash].css
 *
 * config.json is NOT built here: it is mounted from a ConfigMap at runtime so
 * one image works in every environment (docs/frontend.md §3).
 */
import { build, context } from 'esbuild';
import { mkdir, writeFile, rm } from 'node:fs/promises';
import { createHash } from 'node:crypto';

const watch = process.argv.includes('--watch');

const html = `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Fire Watch</title>
<link rel="icon" type="image/svg+xml" href="/favicon.svg" />
<link rel="stylesheet" href="/app.css" />
</head>
<body>
<div id="root"></div>
<script type="module" src="/app.js"></script>
</body>
</html>
`;

/* The header flame mark, as a favicon. Kept in the build so the browser tab and
   the AppBar always show the same icon; no PNG/ICO conversion is needed because
   every current browser supports SVG favicons. */
const favicon = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24">
  <defs>
    <linearGradient id="fwFlameGrad" x1="0" y1="0" x2="0" y2="1">
      <stop offset="0" stop-color="#fff08a"/>
      <stop offset=".45" stop-color="#ff8a1f"/>
      <stop offset="1" stop-color="#d62216"/>
    </linearGradient>
  </defs>
  <path fill="url(#fwFlameGrad)" d="M12.2 1.4c1.6 2.5 1.7 4.5.5 6.4 1.2-.5 2-1.5 2.5-2.7 1.9 2.2 3.3 4.7 3.4 7.9.1 4.4-2.7 7.6-6.6 7.6s-6.6-2.9-6.6-7.4c0-2.8 1.3-4.8 3.1-6.8.5 1.2 1.1 2.1 1.9 2.9C9.8 7.4 10.2 4.2 12.2 1.4z"/>
  <path fill="#ff6a1a" opacity=".95" d="M6.3 9.7c-1.3 1.5-2 3-2 4.9 0 2.6 1.4 4.4 3.4 5.2-2.9-.2-5.1-2.5-5.1-5.7 0-1.6.6-3 1.7-4.2.6.5 1.3.7 2 .8z"/>
  <path fill="#ff6a1a" opacity=".95" d="M17.8 9.6c1.4 1.5 2.1 3 2.1 4.9 0 2.6-1.4 4.4-3.4 5.2 2.9-.2 5.1-2.5 5.1-5.7 0-1.6-.6-3-1.7-4.2-.6.5-1.3.7-2 .8z"/>
  <path fill="#fff8cc" d="M12.1 11.4c1 1.6 1.6 2.7 1.6 3.9 0 1.7-.8 2.7-1.6 2.7-.9 0-1.6-1-1.6-2.7 0-1.2.6-2.3 1.6-3.9z"/>
  <circle cx="5.2" cy="5.5" r=".9" fill="#ffb02e" opacity=".9"/>
  <circle cx="18.8" cy="4.6" r=".7" fill="#ff8a1f" opacity=".85"/>
  <circle cx="16.9" cy="2.3" r=".55" fill="#ffd452" opacity=".8"/>
</svg>
`;

const css = `
/* Theme tokens. The absence of html[data-theme] means "follow the OS", so a
   later system change still takes effect; the toggle writes an explicit value.
   Colour is never the only signal: every severity also carries a text badge. */
:root {
  color-scheme: light;
  --fg:#1a1a1a; --dim:#6b7280; --line:#e3e3e3; --bg:#fff;
  --accent:#2563eb; --notice:#b45309; --error:#dc2626;
  --sev-fatal-bg:#000;       --sev-fatal-fg:#fff;
  --sev-critical-bg:#dc2626; --sev-critical-fg:#fff;
  --sev-warning-bg:#f59e0b;  --sev-warning-fg:#1a1a1a;
  --sev-harmless-bg:#16a34a; --sev-harmless-fg:#fff;
  --sev-close-bg:#15803d;    --sev-close-fg:#fff;
  /* DELETED is an ACTION, not a condition severity, so it does not reuse the green
     of a retirement: erasing an incident is not the same statement as resolving it.
     Muted slate rather than a loud red — it is a fact in an audit trail, not an
     alarm, and a red badge would read as "this is firing". */
  --sev-deleted-bg:#4b5563;  --sev-deleted-fg:#fff;
  --row-fatal:#000;          --row-fatal-fg:#f5f5f5;
  --row-critical:#fdeaea;    --row-critical-fg:#7f1d1d;
  --row-warning:#fdf3dc;     --row-warning-fg:#5c3d05;
  --row-harmless:#e3f6e8;    --row-harmless-fg:#14532d;
  --row-close:#d9f2e1;       --row-close-fg:#14532d;
  --row-unknown:#f4f4f5;     --row-unknown-fg:#3f3f46;
  --bar-fatal:#dc2626;       --bar-critical:#dc2626; --bar-warning:#f59e0b;
  --bar-harmless:#16a34a;    --bar-close:#15803d;
  --pre-bg:rgba(127,127,127,.12);
  /* The band separating the tab strip from the panes. One value for both themes:
     it is an ACCENT, not a surface, so it must not fade into the dark background
     or shout on the light one. Dark enough to read as a rule, green enough to read
     as ours. */
  --band:#14532d;
}
@media (prefers-color-scheme: dark) {
  :root:not([data-theme="light"]) {
    color-scheme: dark;
    --fg:#e8e8e8; --dim:#9ca3af; --line:#333; --bg:#141414;
    --accent:#60a5fa; --notice:#fbbf24; --error:#f87171;
    --sev-fatal-bg:#000;       --sev-fatal-fg:#fff;
    --sev-critical-bg:#dc2626; --sev-critical-fg:#fff;
    --sev-warning-bg:#f59e0b;  --sev-warning-fg:#1a1a1a;
    --sev-harmless-bg:#16a34a; --sev-harmless-fg:#fff;
    --sev-close-bg:#15803d;    --sev-close-fg:#fff;
  /* DELETED is an ACTION, not a condition severity, so it does not reuse the green
     of a retirement: erasing an incident is not the same statement as resolving it.
     Muted slate rather than a loud red — it is a fact in an audit trail, not an
     alarm, and a red badge would read as "this is firing". */
  --sev-deleted-bg:#4b5563;  --sev-deleted-fg:#fff;
    --row-fatal:#000;          --row-fatal-fg:#f5f5f5;
    --row-critical:#381414;    --row-critical-fg:#fecaca;
    --row-warning:#33280c;     --row-warning-fg:#fde68a;
    --row-harmless:#12301e;    --row-harmless-fg:#bbf7d0;
    --row-close:#0f2b1b;       --row-close-fg:#bbf7d0;
    --row-unknown:#27272a;     --row-unknown-fg:#d4d4d8;
    --bar-fatal:#dc2626;       --bar-critical:#dc2626; --bar-warning:#f59e0b;
    --bar-harmless:#16a34a;    --bar-close:#15803d;
    --pre-bg:rgba(127,127,127,.18);
    --band:#14532d;
  }
}
:root[data-theme="dark"] {
  color-scheme: dark;
  --fg:#e8e8e8; --dim:#9ca3af; --line:#333; --bg:#141414;
  --accent:#60a5fa; --notice:#fbbf24; --error:#f87171;
  --sev-fatal-bg:#000;       --sev-fatal-fg:#fff;
  --sev-critical-bg:#dc2626; --sev-critical-fg:#fff;
  --sev-warning-bg:#f59e0b;  --sev-warning-fg:#1a1a1a;
  --sev-harmless-bg:#16a34a; --sev-harmless-fg:#fff;
  --sev-close-bg:#15803d;    --sev-close-fg:#fff;
  /* DELETED is an ACTION, not a condition severity, so it does not reuse the green
     of a retirement: erasing an incident is not the same statement as resolving it.
     Muted slate rather than a loud red — it is a fact in an audit trail, not an
     alarm, and a red badge would read as "this is firing". */
  --sev-deleted-bg:#4b5563;  --sev-deleted-fg:#fff;
  --row-fatal:#000;          --row-fatal-fg:#f5f5f5;
  --row-critical:#381414;    --row-critical-fg:#fecaca;
  --row-warning:#33280c;     --row-warning-fg:#fde68a;
  --row-harmless:#12301e;    --row-harmless-fg:#bbf7d0;
  --row-close:#0f2b1b;       --row-close-fg:#bbf7d0;
  --row-unknown:#27272a;     --row-unknown-fg:#d4d4d8;
  --bar-fatal:#dc2626;       --bar-critical:#dc2626; --bar-warning:#f59e0b;
  --bar-harmless:#16a34a;    --bar-close:#15803d;
  --pre-bg:rgba(127,127,127,.18);
  --band:#14532d;
}
* { box-sizing: border-box; }
body { margin:0; font-family: system-ui, -apple-system, "Segoe UI", sans-serif;
       background:var(--bg); color:var(--fg); }
/* The drawer is in the flow, so no bottom padding is needed to clear it. */
h1 { font-size:1.25rem; margin:0; }
h2 { font-size:1rem; margin:2rem 0 .5rem; font-weight:600; }
/* NO header RULE HERE. There used to be one — pre-MUI chrome, from when the
   top bar was hand-rolled. MUI's AppBar renders an actual <header> element, so that
   rule kept applying and its padding-bottom/border-bottom/gap drew a SECOND
   separator 13px below the tab strip's own border, with a 12px void between them.
   The symptom looked like a styling bug in the AppBar; the cause was dead CSS that
   a component rename silently re-armed. Anything the top bar needs now lives in
   the MUI theme, where it is scoped to the component that owns it. */
.controls { margin-left:auto; display:flex; gap:.6rem; align-items:center; font-size:.8rem; }
/* Icon toggles. A real <button> with aria-pressed, not a styled checkbox:
   the native control cannot be dressed up without faking its box, and a fake
   box would lose the keyboard and screen-reader behaviour it had. */
.togglegroup { display:inline-flex; gap:.25rem; padding:.15rem;
               border:1px solid var(--line); border-radius:999px; }
.iconbtn { display:inline-flex; align-items:center; justify-content:center;
           width:1.9rem; height:1.9rem; padding:0; border:0; border-radius:999px;
           background:transparent; color:var(--dim); cursor:pointer;
           transition: background .15s ease, color .15s ease, opacity .15s ease; }
.iconbtn:hover { background:var(--pre-bg); color:var(--fg); }
.iconbtn:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }
/* aria-pressed is the source of truth for the visual on-state, so the two can
   never disagree. Each toggle gets its own hue: two identical blue pills gave
   no clue which control was which at a glance, only that both were on. */
.iconbtn { opacity:.75; }
.iconbtn:hover { opacity:1; }
.iconbtn[aria-pressed="true"] { opacity:1; background:var(--accent); color:#fff; }
.iconbtn-theme[aria-pressed="true"] { background:var(--accent); }
.iconbtn-rows[aria-pressed="true"] { background:var(--sev-warning-bg); color:var(--sev-warning-fg); }
.icon { width:1.05rem; height:1.05rem; display:block; }
table { width:100%; border-collapse:collapse; font-size:.85rem; }
th { text-align:left; font-weight:600; color:var(--dim); border-bottom:1px solid var(--line);
     padding:.4rem .5rem; position:relative; background:var(--bg); }

/* NO CELL EVER WRAPS.
   A wrapped value corrupts the value: "CIF-\n7730" is unreadable, and a time
   split across two lines is worse than a scrollbar. The trade-off is accepted
   deliberately — a narrow viewport scrolls horizontally, and the full text of
   any record is available from the right-click Information panel rather than by
   reflowing it in place. */
td { padding:.4rem .5rem; border-bottom:1px solid var(--line); vertical-align:top;
     white-space:nowrap; overflow:hidden; text-overflow:ellipsis; }
/* The expanded detail row is the ONE cell that must not be clipped: the global
   td rule above sets overflow:hidden so values ellipsize instead of wrapping,
   which would cut the disclosure block off at the column width. */
td.detailcell { overflow:visible; white-space:normal; padding:0 .5rem .6rem; }
td.detailcell pre.detail { margin:0; max-width:none; }
/* Headers may still wrap: a wrapped header costs one line, a wrapped value
   corrupts the value. */
th { white-space:normal; }

/* A table whose header stays put while its BODY scrolls.

   This is deliberately NOT position:sticky on the th.

   Sticky failed here, twice over:
   1. .tablewrap needs overflow-x:auto so a no-wrap table can scroll sideways,
      and an element with overflow-x set becomes a scroll container in BOTH
      axes. The sticky header then sticks to that box, which never scrolls
      vertically, so it travelled with the content anyway.
   2. Even with that fixed, sticky is bounded by its containing block: the
      table ends and the header goes with it.

   Splitting header and body into two stacked flex children makes the behaviour
   structural instead of dependent on scroll ancestry: the header is a normal
   block that never scrolls, and only .tbody is a scroll container. */
.tablewrap { display:flex; flex-direction:column; min-height:0; flex:1 1 auto;
             overflow:hidden; }
.thead { overflow:hidden; flex:0 0 auto; }
.tbody { overflow:auto; min-height:0; flex:1 1 auto; scrollbar-gutter:stable; }

/* The chain that gives .tbody a bounded height: main is a flex column, each
   section is a flex column that can shrink, and .tablewrap takes what is left.
   Without the section rules the table wrapper kept its natural (content) height,
   so .tbody had nothing to scroll and the whole section overflowed instead —
   which is what pushed the header out of view before. */
/* Both tables are table-layout:fixed with the same colgroup, so the header and
   body columns line up exactly. */
.tablewrap > div > table { table-layout:fixed; min-width:100%; border-collapse:separate;
                     border-spacing:0; }
/* The header row must not scroll horizontally with the body, so the header and
   body are separate scrollers sharing one horizontal offset — see the
   scroll-sync note below. */
/* The header table does not scroll, so nothing needs to be sticky here. Leaving
   position:sticky on the th made it a containing block whose height:100% children
   sized against the table, not the cell. */
.tablewrap thead { position:static; }
.tablewrap thead th { position:relative; }

/* Column resize handle. A real element, not a pseudo-element, because it needs
   its own hit area and cursor. Sits over the right edge of the header cell so
   the pointer target is 7px wide however narrow the column is.

   The th must be position:relative for the absolutely-positioned handle to be
   bounded by the CELL. It used to be position:sticky, which also establishes a
   containing block — but with height:100% the handle sized against the table
   rather than the header cell and measured 722px tall, so it covered the whole
   body and no longer sat on the column edge. It is static now because the
   header table does not scroll, so sticky bought nothing anyway.

   The handle is drawn INSIDE the cell edge rather than half outside it. With
   right:-3px it extended into the neighbouring th, and because a later sibling
   paints on top, the next header intercepted every pointer event aimed at the
   handle — the drag was unclickable. Keeping it in-bounds means there is no
   overlap to lose. */
.th-wrap { position:relative; }
.colresize { position:absolute; top:0; bottom:0; right:0; width:7px;
             cursor:col-resize; user-select:none; z-index:3; }
.colresize::after { content:''; position:absolute; top:20%; bottom:20%; left:3px;
                    width:1px; background:var(--line); }
.colresize:hover::after, body.resizing .colresize::after { background:var(--accent); width:2px; }
/* While dragging, the cursor must stay col-resize even over cells, and text
   selection must be suppressed or the drag selects the whole table. */
body.resizing { cursor:col-resize; user-select:none; }
body.resizing * { cursor:col-resize !important; }
.colreset { margin-left:.75rem; font-size:.75rem; font-weight:400; }
/* main scrolls, so a sticky header sits over the row that was scrolled to the
   top. Without this, scrolling a row into view (keyboard focus, anchor jump)
   lands it underneath the header where it cannot be clicked. */
tbody tr { scroll-margin-top: 2.2rem; }
/* A retirement row is dimmed as a whole — "this episode is over" is worth showing
   at a glance — but NOT its severity badge.

   Opacity is multiplicative and cannot be undone by a child, so the badge's own
   cell has to stay at 1. Dimming it was the wrong trade: the five severity colours
   are the primary signal in this table, and a 55%-opacity amber WARNING badge on a
   grey row reads as "unknown/grey" rather than "this was a warning that has now
   cleared". The dimming still marks the row through the timestamp, summary and key
   cells, which is where the operator is not reading colour.

   Column 1 is Severity in EVERY table (ALERT_COLS, EVENT_COLS, ALL_EVENT_COLS
   all begin with it), so this is one rule rather than a class sprinkled over
   three row components. */
tr.retirement td { opacity:.55; }
tr.retirement td:first-child { opacity:1; }
/* Fire Watch header mark: a gradient flame with side licks and drifting sparks.
   The outer flame stays still; the inner core flickers and the licks sway, so it
   reads as fire rather than a static icon. Motion is off under reduced-motion. */
.fw-flame { display:block; overflow:visible; flex:0 0 auto;
            filter:drop-shadow(0 0 5px rgba(255,115,45,.65)); }
.fw-flame-inner { transform-origin:50% 85%; }
.fw-flame-lick { transform-origin:50% 100%; }
@media (prefers-reduced-motion: no-preference) {
  .fw-flame-inner { animation:fw-flicker .85s ease-in-out infinite alternate; }
  .fw-flame-lick { animation:fw-lick 1.4s ease-in-out infinite alternate; }
}
@keyframes fw-flicker {
  from { transform:scaleY(.93) scaleX(.97); opacity:.85; }
  to   { transform:scaleY(1.07) scaleX(1.03); opacity:1; }
}
@keyframes fw-lick {
  from { transform:rotate(-3deg) scaleY(.9); opacity:.8; }
  to   { transform:rotate(3deg) scaleY(1.08); opacity:1; }
}

/* Left navigation rail.

   A fixed-width column in the flex row below the header, NOT an overlay: the board
   must reflow next to it rather than being covered by it, because a nav that hides
   the thing you are reading is a dialog, not navigation.

   Collapsed it keeps its icons and shrinks to 44px, which is still a comfortable
   pointer target (Apple's floor is 44pt). The width transition is skipped under
   prefers-reduced-motion. */
.navrail { flex:0 0 auto; width:196px; display:flex; flex-direction:column; gap:.15rem;
           padding:.5rem .4rem; border-right:1px solid var(--line);
           background:var(--pre-bg); overflow:hidden; }
.navrail.collapsed { width:52px; }
@media (prefers-reduced-motion: no-preference) {
  .navrail { transition:width .16s ease; }
}
.navitem { display:flex; align-items:center; gap:.5rem; width:100%; padding:.4rem .5rem;
           font:inherit; font-size:.8rem; line-height:1; text-align:left; color:var(--fg);
           background:none; border:0; border-radius:.25rem; cursor:pointer;
           white-space:nowrap; }
.navitem > svg { flex:0 0 18px; display:block; }
.navitem > span { line-height:1; }
.navitem.icononly { justify-content:center; padding:.4rem 0; }
.navitem.nested { padding-left:1.75rem; }
.navitem:hover { background:var(--line); }
.navitem.on { background:var(--accent); color:#fff; }
.navitem.on svg { stroke:#fff; }
.navitem:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }
.navparent .navcaret { margin-left:auto; font-size:.7rem; color:var(--dim); }
.navparent.on .navcaret { color:#fff; }
.navsubitems { display:none; flex-direction:column; gap:.15rem; }
.navsubitems.open { display:flex; }
/* Collapsed rail: the submenu drops out to the right of the icon on hover or
   keyboard focus, regardless of the saved open state — there is no room inline.
   The rail must not clip it, so overflow is released in that state. */
.navrail.collapsed { overflow:visible; }
.navsub.collapsed { position:relative; }
.navrail.collapsed .navsubitems { display:none; position:absolute; left:100%; top:0;
                                   min-width:180px; padding:.25rem;
                                   background:var(--bg); border:1px solid var(--line);
                                   border-radius:.25rem; box-shadow:0 2px 8px rgba(0,0,0,.15); }
.navrail.collapsed .navsubitems .navitem.nested { padding-left:.5rem; }
.navrail.collapsed .navsub:hover .navsubitems,
.navrail.collapsed .navsub:focus-within .navsubitems { display:flex; }
.navtoggle { align-self:flex-end; font:inherit; font-size:.8rem; line-height:1;
             padding:.25rem .45rem; color:var(--dim); background:none; border:0;
             cursor:pointer; border-radius:.25rem; }
.navtoggle:hover { background:var(--line); color:var(--fg); }
.navtoggle:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }

/* The data-to-columns form.

   A plain table, not a grid of MUI controls: the three columns are strictly aligned
   and an operator is reading ACROSS a row ("this key is called that, and is
   visible"), which is what a table is for. */
.cfgtbl { border-collapse:collapse; width:100%; max-width:900px; }
.cfgtbl th { text-align:left; font-size:.72rem; text-transform:uppercase;
             letter-spacing:.05em; color:var(--dim); padding:.35rem .6rem;
             border-bottom:1px solid var(--line); }
.cfgtbl td { padding:.28rem .6rem; border-bottom:1px solid var(--line); vertical-align:middle; }
.cfgtbl tr.locked td { opacity:.6; }
.cfgtbl td.mono { font-size:.76rem; }

.mono { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size:.8rem; }
.nowrap { white-space:nowrap; }
/* Details is a whole body and a URL is unbounded: as nowrap cells they would set
   the width of the table. Clamp instead, full value in the title attribute. */
.clipped { max-width:24rem; overflow:hidden; text-overflow:ellipsis; white-space:nowrap; }
.dim { color:var(--dim); }
.num { text-align:right; font-variant-numeric: tabular-nums; }
.sev { display:inline-block; padding:.1rem .4rem; border-radius:.25rem; font-size:.7rem;
       font-weight:700; letter-spacing:.03em; }
.sev-fatal    { background:var(--sev-fatal-bg);    color:var(--sev-fatal-fg);
                /* FATAL is black, and a black badge on a black Fatal row would
                   lose its outline in colour-rows mode. */
                box-shadow: inset 0 0 0 1px rgba(255,255,255,.45); }
.sev-critical { background:var(--sev-critical-bg); color:var(--sev-critical-fg); }
.sev-warning  { background:var(--sev-warning-bg);  color:var(--sev-warning-fg); }
.sev-harmless { background:var(--sev-harmless-bg); color:var(--sev-harmless-fg); }
.sev-close    { background:var(--sev-close-bg);    color:var(--sev-close-fg); }
.sev-deleted  { background:var(--sev-deleted-bg);  color:var(--sev-deleted-fg); }
/* A row whose severity was never learned: it was incremented by a content
   duplicate that carried no event, so there is nothing to colour it by.
   Without this rule the badge would be unstyled rather than obviously unknown. */
.sev-unknown  { background:var(--row-unknown);     color:var(--row-unknown-fg); }
/* The connection chip is a MUI Chip now, so the .status* rules that used to style
   it are gone. Keeping dead rules is how a later change "fixes" a class that no
   longer exists. */
/* The line between the connection chip and the database chip.

   A 2px rule with a dot at each end, so it reads as a link rather than a divider.
   Its colour is the COMBINED health of the two chips — green only when both are
   healthy, amber when either is not yet known, red when either has failed. */
.healthlink { position:relative; display:inline-block; width:40px; height:3px;
              border-radius:2px; background:var(--dim); flex:0 0 auto;
              /* centred on the chips' vertical mid-line — as a flex item it defaults
                 to stretch/top, which pinned the rule to the top edge of the chips. */
              align-self:center; margin:0 .5rem; }
.healthlink::before, .healthlink::after { content:''; position:absolute; top:50%;
              width:7px; height:7px; border-radius:50%; background:inherit;
              transform:translateY(-50%); }
.healthlink::before { left:0; }
.healthlink::after  { right:0; }
.healthlink-ok   { background:#16a34a; }
.healthlink-bad  { background:#dc2626; }
.healthlink-unknown { background:var(--dim); }

/* Event Storm tab text: red and blinking while a breach is active (not dismissed,
   last breach less than 10 minutes ago). Respects prefers-reduced-motion by keeping
   the red colour and dropping the blink. */
.storm-alert { color:var(--error) !important; font-weight:700; }
@media (prefers-reduced-motion: no-preference) {
  .storm-alert { animation:storm-blink 1s steps(2, start) infinite; }
}
@keyframes storm-blink {
  0%, 100% { opacity:1; }
  50%      { opacity:.25; }
}

/* Pulse only when everything is healthy.

   A slow, low-contrast pulse reads as "this path is live". Pulsing a FAILURE would
   trade the operator's attention for decoration at exactly the moment they need to
   concentrate, so red and amber are deliberately static.

   Motion is disabled outright under prefers-reduced-motion: an indefinite animation
   is one of the most common triggers for vestibular discomfort, and this one carries
   no information that the colour and the chips do not already carry. */
@media (prefers-reduced-motion: no-preference) {
  .healthlink-ok { animation:healthlink-pulse 2.4s ease-in-out infinite; }
}
@keyframes healthlink-pulse {
  0%, 100% { opacity:1; }
  50%      { opacity:.35; }
}
.notice { font-size:.8rem; color:var(--notice); }
.error { color:var(--error); }
.link { background:none; border:0; color:var(--accent); cursor:pointer; font-size:.75rem;
        text-decoration:underline; margin-left:.5rem; padding:0; }
pre.detail { margin:.25rem 0 0; padding:.6rem; background:var(--pre-bg);
             border-radius:.25rem; font-size:.75rem; overflow-x:auto; white-space:pre-wrap; }

/* Whole-row colouring, opt-in. The 3px left bar keeps the severity visible when
   the row is scrolled horizontally and for anyone who cannot separate the
   tints. Dimming retirement rows is suppressed here: the green tint already
   says "retired", and dimming would undo the point of the mode. */
.color-rows tr.row-fatal    td { background:var(--row-fatal);    color:var(--row-fatal-fg); }
.color-rows tr.row-critical td { background:var(--row-critical); color:var(--row-critical-fg); }
.color-rows tr.row-warning  td { background:var(--row-warning);  color:var(--row-warning-fg); }
.color-rows tr.row-harmless td { background:var(--row-harmless); color:var(--row-harmless-fg); }
.color-rows tr.row-close    td { background:var(--row-close);    color:var(--row-close-fg); }
.color-rows tr.row-unknown  td { background:var(--row-unknown);  color:var(--row-unknown-fg); }
/* FATAL is pure black in both themes, so its bar is red rather than a darker
   shade of black, which would be invisible. */
.color-rows tr.row-fatal    td:first-child { box-shadow: inset 3px 0 0 var(--bar-fatal); }
.color-rows tr.row-critical td:first-child { box-shadow: inset 3px 0 0 var(--bar-critical); }
.color-rows tr.row-warning  td:first-child { box-shadow: inset 3px 0 0 var(--bar-warning); }
.color-rows tr.row-harmless td:first-child { box-shadow: inset 3px 0 0 var(--bar-harmless); }
.color-rows tr.row-close    td:first-child { box-shadow: inset 3px 0 0 var(--bar-close); }
.color-rows tr.retirement td { opacity:1; }
.color-rows td .dim { color:inherit; opacity:.7; }

/* Live-events drawer: a real bottom bar, never an overlay.
   position:sticky with bottom:0 looked like it worked, but sticky LIFTS the
   element out of its natural position to keep it visible — so as soon as main
   was taller than the viewport the drawer floated up over the alert table and
   clipped the row underneath it. Padding on main cannot compensate, because the
   drawer was never in that space to begin with.

   Instead the page is a fixed-height shell: #root is a flex column locked to
   the viewport, main takes the remaining space and scrolls internally, and the
   drawer sits after it as a normal flex item. The drawer therefore consumes
   layout height, so it cannot cover main at any scroll position, at any window
   size. */
html, body, #root { height:100%; }
/* align-items:stretch is the default, but it is stated here because the whole
   two-table layout depends on it: main and the drawer are siblings in this flex
   column and must have the same width. Without it a shrink-to-fit main ended up
   narrower than the drawer and the two tables stopped lining up. */
#root { display:flex; flex-direction:column; align-items:stretch; overflow:hidden; }
/* Shell layout now comes from the MUI Box in app.jsx, so the old main block
   is gone. It set overflow:hidden on a fixed-height column, which is what
   produced the stray horizontal scrollbar once the content moved into panes. */
/* ---------------------------------------------------------------- tab bar

   Replaces the old bottom drawer. The drawer competed with the alert table for
   vertical space and could only be "open" or "invisible"; three peers can all
   exist without any of them being hidden. The bar is a real tablist (role=tab,
   aria-selected, arrow keys), so it is usable without a mouse. */
.tabbar { display:flex; gap:.25rem; padding:0 1.5rem; flex:0 0 auto;
          border-bottom:1px solid var(--line); }
.tab { font:inherit; font-size:.82rem; font-weight:600; cursor:pointer;
       background:none; border:0; border-bottom:2px solid transparent;
       color:var(--dim); padding:.5rem .7rem; margin-bottom:-1px; }
.tab:hover { color:var(--fg); }
.tab:focus-visible { outline:2px solid var(--accent); outline-offset:-2px; }
/* The active tab is marked by BOTH a colour change and an underline. Colour alone
   fails for anyone who cannot separate the two hues, and an underline alone is
   easy to miss on a dense screen. */
.tab-active { color:var(--fg); border-bottom-color:var(--accent); }
.tab .dim { font-weight:400; }

/* The pane body. Replaces .drawer-body: it takes the remaining height and owns
   the scroll, so a table can be as tall as the viewport allows. */
.panelbody { flex:1 1 auto; min-height:0; overflow:hidden; padding:0 1.5rem .5rem;
             display:flex; flex-direction:column; scrollbar-gutter:stable; }

/* Actions that belong to the pane heading (reset columns, pause, refresh) rather
   than to a row. Kept in the h2 so they never shift the table down the page. */
.h2actions { display:inline-flex; align-items:center; gap:.6rem; margin-left:auto; }

/* The live table is inside .tablewrap now, so the old per-column caps are gone:
   widths are user-controlled and nothing wraps (see the table rules above). */

/* Selection. A left bar plus a tint, matching the ack treatment so the two
   states read as the same kind of marker rather than competing highlights.
   Deliberately NOT a heavier background than the severity colours: on a
   colour-rowed board a solid selection fill would hide the severity, which is
   the one thing the row exists to communicate. */
tr.row-selected td { background:var(--pre-bg); }
tr.row-selected td:first-child { box-shadow: inset 3px 0 0 var(--accent); }
.color-rows tr.row-selected td { background:rgba(127,127,127,.25); }
/* Rows are a selection surface, not a document.
   Without this, shift-click also runs the browser's text-selection gesture and
   paints the cell text with the native highlight — which on a dark board looks
   exactly like the row text has been selected for copying, and competes with the
   selection colour so it is unclear what is selected.
   Text stays copyable from the right-click Information panel, which is where a
   cell's full value is read anyway. */
.tbody { user-select:none; -webkit-user-select:none; }
tbody tr { cursor:default; }

/* Acknowledgement. Acked rows stay visible — silencing an alert is not the
   same as resolving it, and hiding it would let real trouble disappear. The row
   is marked, not removed, so an operator can still see and act on it. */
.ackcell { text-align:right; white-space:nowrap; }
.ack { font:inherit; font-size:.72rem; cursor:pointer; padding:.2rem .6rem;
       border-radius:.25rem; border:1px solid var(--line);
       background:var(--bg); color:var(--fg); white-space:nowrap; }
.ack:hover { background:var(--pre-bg); border-color:var(--accent); color:var(--accent); }
.ack:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }
.acked-tag { display:inline-block; font-size:.7rem; font-weight:600;
             padding:.15rem .5rem; border-radius:999px;
             background:var(--row-unknown); color:var(--row-unknown-fg);
             max-width:11rem; overflow:hidden; text-overflow:ellipsis;
             vertical-align:middle; }
/* A left bar and a tag mark the acked row. Deliberately NO dimming and NO
   strikethrough: "acked" is not "resolved", and a struck-through key on a black
   FATAL row reads as closed while the condition is still firing. The row keeps
   full contrast so it still reads as an active problem. */
tr.acked td:first-child { box-shadow: inset 3px 0 0 var(--dim); }
/* Pause lives in the pane heading now, so it only needs its own styling. */
.pause { flex:0 0 auto; font:inherit; font-size:.75rem; cursor:pointer;
         padding:.25rem .7rem; border-radius:.25rem; white-space:nowrap;
         border:1px solid var(--line); background:var(--bg); color:var(--fg); }
.pause:hover { background:var(--pre-bg); }
.pause-on { background:var(--sev-warning-bg); color:var(--sev-warning-fg);
            border-color:transparent; font-weight:600; }
.hint { font-size:.72rem; margin:-.25rem 0 .5rem; }

/* Right-click record inspector. Fixed, so it is never clipped by a table's
   scroll container; the click coordinates are clamped in JS to keep it on
   screen. */
.inspector { position:fixed; z-index:50; width:620px; max-width:calc(100vw - 1rem);
             max-height:min(560px, calc(100vh - 1rem)); overflow:auto;
             background:var(--bg); color:var(--fg);
             border:1px solid var(--line); border-radius:.375rem;
             box-shadow:0 .5rem 1.5rem rgba(0,0,0,.28); font-size:.78rem; }
.inspector-head { display:flex; align-items:center; justify-content:space-between;
                  gap:.5rem; position:sticky; top:0; background:var(--bg);
                  padding:.45rem .6rem; border-bottom:1px solid var(--line);
                  font-weight:600; }
.inspector-head .link { margin-left:auto; text-decoration:none; font-size:.85rem; }
/* The back link replaces the title in the Information view, so it must NOT be
   pushed to the right with the close button. */
.inspector-head .inspector-back { margin-left:0; margin-right:auto;
                                  text-decoration:none; font-size:.85rem;
                                  overflow:hidden; text-overflow:ellipsis; }
/* table-layout:fixed plus a percentage split keeps a long value (a gzipped
   detail body, a full URL) INSIDE the panel. Without it the table sized to its
   longest cell and the panel grew a horizontal scrollbar — the value the
   operator opened the panel to read was the one forcing them to scroll. */
.inspector-table { width:100%; border-collapse:collapse; table-layout:fixed; }
.inspector-table th { text-align:left; font-weight:600; color:var(--dim);
                      padding:.25rem .6rem; width:34%; vertical-align:top;
                      border-bottom:1px solid var(--line); background:transparent;
                      position:static; word-break:break-word; }
.inspector-table td { padding:.25rem .6rem; border-bottom:1px solid var(--line);
                      word-break:break-word; overflow-wrap:anywhere; }
.inspector-table tr:last-child th, .inspector-table tr:last-child td { border-bottom:0; }
/* Action row. Deliberately at the top of the menu: it is what the operator
   right-clicked for, and burying it under 20 field rows would be hostile. */
.inspector-actions { display:flex; flex-direction:column; gap:.25rem;
                     padding:.4rem .6rem; border-bottom:1px solid var(--line); }
.inspector-action { font:inherit; font-size:.78rem; text-align:left; cursor:pointer;
                    padding:.3rem .5rem; border-radius:.25rem;
                    border:1px solid var(--line); background:var(--bg); color:var(--fg); }
.inspector-action:hover:not(:disabled) { background:var(--pre-bg);
                                         border-color:var(--accent); color:var(--accent); }
.inspector-action:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }
.inspector-action:disabled { cursor:default; opacity:.7; color:var(--dim); }
/* Destructive actions. Red text and a red border, because a permanent delete
   sitting one row under Acknowledge must not look like it belongs to the same
   class of action. The colour is the only warning the item gets: the confirmation
   is the three deliberate steps it takes to reach it (right-click, menu, a red item
   naming the id), not a dialog — a native modal trains an operator to dismiss it
   without reading. */
.inspector-danger { color:#ef4444; border-color:rgba(239,68,68,.5); }
.inspector-danger:hover:not(:disabled) { background:rgba(239,68,68,.12);
                                         border-color:#ef4444; color:#ef4444; }
.inspector-hint { position:sticky; bottom:0; background:var(--bg);
                  padding:.25rem .6rem; border-top:1px solid var(--line);
                  font-size:.68rem; color:var(--dim); }

/* ------------------------------------------------------------- operator journal
   A note is arbitrary human text, so the layout has to survive long words, pasted
   multi-line logs and 1024 characters without horizontal escape. white-space
   pre-wrap preserves the operator line breaks; overflow-wrap anywhere breaks a
   pasted hash with no spaces instead of pushing the panel sideways. */
.journal { display:flex; flex-direction:column; gap:.5rem; padding:.5rem .6rem;
           min-height:0; overflow-y:auto; }
.journal-compose { display:flex; flex-direction:column; gap:.35rem;
                   padding-bottom:.5rem; border-bottom:1px solid var(--line); }
/* One-time "who are you" prompt, shown only while no name is stored. */
.journal-signature { display:flex; align-items:center; gap:.4rem; flex-wrap:wrap;
                     font-size:.72rem; color:var(--dim);
                     padding:.35rem .4rem; border-radius:.25rem;
                     border:1px dashed var(--notice); background:transparent; }
.journal-name { font:inherit; font-size:.75rem; padding:.2rem .35rem;
                border-radius:.25rem; border:1px solid var(--line);
                background:var(--bg); color:var(--fg); width:11rem; }
.journal-name:focus-visible { outline:2px solid var(--accent); outline-offset:1px; }
.journal-input { font:inherit; font-size:.78rem; line-height:1.45; resize:vertical;
                 padding:.4rem .5rem; border-radius:.25rem;
                 border:1px solid var(--line); background:var(--bg); color:var(--fg);
                 min-height:3.6rem; max-height:9rem; }
.journal-input:focus-visible { outline:2px solid var(--accent); outline-offset:1px;
                               border-color:var(--accent); }
.journal-compose-actions { display:flex; align-items:center; gap:.5rem; }
.journal-counter { margin-left:auto; font-size:.68rem; color:var(--dim);
                   font-variant-numeric:tabular-nums; }
/* Near the cap, so the limit is noticed before the text is truncated rather than
   after. Amber, not red: reaching 1000 of 1024 characters is not an error. */
.journal-counter-warn { color:var(--notice); font-weight:600; }
.journal-save { flex:0 0 auto; }
.journal-list { list-style:none; margin:0; padding:0; display:flex;
                flex-direction:column; gap:.45rem; }
.journal-entry { padding:.4rem .5rem; border-radius:.25rem;
                 border:1px solid var(--line); background:var(--pre-bg); }
/* An entry that has been sent but not yet echoed back. Dimmed rather than hidden:
   the operator must see their own text immediately, and must be able to tell that
   it is not confirmed yet. */
.journal-pending { opacity:.65; border-style:dashed; }
.journal-meta { display:flex; gap:.5rem; align-items:baseline; font-size:.68rem;
                color:var(--dim); margin-bottom:.2rem; }
.journal-meta strong { color:var(--fg); font-size:.72rem; }
.journal-saving { margin-left:auto; font-style:italic; }
.journal-text { font-size:.78rem; line-height:1.45; white-space:pre-wrap;
                overflow-wrap:anywhere; }
/* A render error inside one pane. Deliberately looks like a fault report rather
   than an empty table: an empty pane would read as "nothing is happening", which
   during an incident is the most dangerous possible message. */
.pane-error { margin:.5rem 0; padding:.6rem .8rem; border-radius:.3rem;
              border:1px solid rgba(239,68,68,.5);
              background:rgba(239,68,68,.1); font-size:.8rem; line-height:1.5; }
.pane-error strong { color:#ef4444; }
`;

async function main() {
  await rm('dist', { recursive: true, force: true });
  await mkdir('dist', { recursive: true });

  const result = await build({
    entryPoints: ['src/app.jsx'],
    bundle: true,
    minify: !watch,
    sourcemap: watch,
    format: 'esm',
    target: ['es2020'],
    outfile: 'dist/app.js',
    jsx: 'automatic',
    loader: { '.js': 'jsx' },
    define: { 'process.env.NODE_ENV': watch ? '"development"' : '"production"' },
    logLevel: 'info',
    metafile: true,
  });

  // Fingerprint the bundle so assets can be cached immutably while index.html
  // stays no-store. Without this a deploy can serve a stale bundle next to a
  // fresh shell.
  const { readFile } = await import('node:fs/promises');
  const js = await readFile('dist/app.js');
  const hash = createHash('sha256').update(js).digest('hex').slice(0, 12);
  await writeFile(`dist/app.${hash}.js`, js);
  await rm('dist/app.js');
  // Fingerprint the stylesheet too. It was served as `/app.css` with
  // `Cache-Control: immutable` under the old nginx rule, so a CSS change never
  // reached a browser that had already loaded it. A hashed name makes the
  // immutable cache safe.
  const cssText = css.trim() + '\n';
  const cssHash = createHash('sha256').update(cssText).digest('hex').slice(0, 12);
  await writeFile(`dist/app.${cssHash}.css`, cssText);
  await writeFile('dist/favicon.svg', favicon);
  await writeFile(
    'dist/index.html',
    html
      .replace('/app.js', `/app.${hash}.js`)
      .replace('/app.css', `/app.${cssHash}.css`),
  );

  if (Object.keys(result.metafile?.outputs || {}).length === 0) {
    throw new Error('esbuild produced no output');
  }
  console.log(`built dist/index.html + dist/app.${hash}.js`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
