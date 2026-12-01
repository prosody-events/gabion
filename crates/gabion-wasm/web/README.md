# Gabion · a distributed rate limiter — the visualizer's frontend

The browser app: an explorable explanation of how gabion rate-limits, and of
the two-tier zone gossip that spreads its counts, driven by the **real** gossip
+ CRDT core compiled to WebAssembly (see
[`../README.md`](../README.md)). Svelte 5 + Vite + TypeScript. It shows one
deterministic simulated run on one machine, not a measured estimate; measured
results, with credible intervals, are in the gossip study (`docs/study/`), which
the page links to from its header.

The page has a one-row header (the title, the lede that states the cluster and
its limit, the one-run statement and the "How to read this" toggle), a
workspace of three panes (the control rail, the stage, and the detail pane) and
a transport bar. It opens on Rate limiting, paused, with node 0 selected.

From 1100 px the three panes sit side by side and only the rail and the detail
pane scroll. Below 1100 px the page scrolls and nothing inside it does: the
rail folds into a disclosure across the top whose summary names the scenario
("Scenario: Rate limiting · controls"), over the stage and the detail pane side
by side from 640 px, and one column below. The tablet's and the phone's stage
is square. Below 640 px the transport is one sticky row of Play, Step and Send
at the foot of the viewport, and Speed moves into the Controls disclosure.

"How to read this" opens the glossary: what each word and mark means, in two
groups ("Reading the page" and "When something goes wrong"), then how the
controls work, with the keys. From 640 px it takes the detail pane's place, so
the stage never moves; below, it opens in the page's flow under the header.

Type is a four-step scale of tokens, none below 12 px: caption-sm 12/16 (ticks,
the key, names on the stage, hints), caption 14/20 (narration, buttons, chart
titles and captions), body 16/24 (the serif goal, the header, the pane title)
and heading 20/28 (the stage heading), with the in-disc count at 14 px (12 px
below 640 px). Every line is a multiple of 4 px (`app.css` rounds each
element's own leading), serif prose keeps a 34em measure, 45 to 75 characters a
line, and a number joins its unit with a narrow no-break space ("10 s").

## Tiering view

**Stage.** Each zone is a ring of nodes, and the rings sit evenly on one larger
circle around an empty centre, zone a at the top and then clockwise
(`src/lib/stage/layout.ts`). With `w` and `h` the stage's size, `m` the margin a
node needs outside its centre (the largest disc, the gap to its label and the
width of a label, measured) and `Z` the zone count, the rings sit at distance
`R = (min(w, h)/2 − m) / (1 + K_Z·sin(π/Z))` from the centre and their nodes at
`r_z = R·K_Z·sin(π/Z)` from the ring's centre, with `K_Z = 0.75`; with one zone
`R = 0` and `r_z = min(w, h)/2 − m`. A node's angle in its ring depends only on
its rank by id within the zone, so order never depends on a value. A disc's
radius, one for every ring, is the least of `R_MAX`, the room on the fullest
ring (`2π·r_z / (S_D·n_z)`), `BEAM_CLEARANCE·r_z − CROSS_WIDTH/2`, and what the
nearest node of another ring leaves: that distance less `NEIGHBOUR_GAP`, a
selection outline's reach and a ring's, halved, so a selected node's outline
never touches a facing ring. A stage too small for `R_MAX` is laid out again
with the margin its own discs need. The
third term is what keeps a cross-zone beam clear of a third ring's discs: the
curves come within 0.386·`r_z` of a third ring at six zones, so a disc and half
a stroke must fit in 0.35·`r_z`.
Everything is in CSS pixels of the stage box, so labels are screen-size at every
width and nothing is letterboxed.

**Beams.** Every packet is a line from sender to receiver along `beamPath`
(the one function that gives a line its route): inside a zone a straight
segment, across zones a quadratic curve bent through the stage's empty centre.
Position carries the tier and two data strokes repeat it: thin `--chart-muted`
inside a zone, thicker `--color-fg` across zones. A data line ends in an
arrowhead just outside the receiver's ring, 6 px and muted inside a zone, 9 px
in the foreground colour across zones. A control packet (header-only acks and
probes, gap reports, sweep requests) is a 1 px muted line ending in a dot. A
lost packet is the line to half its route ending in a stop bar, never a head,
so it cannot read as delivered; where half way meets a label or a disc (a
gateway's packet across its ring passes the zone title), the bar moves along
the route to clear them. Dashed strokes are not used.

A line is drawn the instant its packet is sent, which in the engine's virtual
time is also the instant it is delivered, so it appears in the frame its
receiver's count changes (rule 29). It is drawn at full ink (`BEAM_ALPHA`),
then fades to nothing over `FADE_MS`, one second of simulated time read from
the applied snapshot, so Pause freezes it and Speed stretches it. Overlapping
waves draw together; Play never waits for a packet. With a node selected, the
lines that are not its own (and not relays sent by its gateways) are drawn at
a quarter of their ink (`FADED_ALPHA`). Full ink passes the contrast rule;
`FADED_ALPHA` and the age fade are the exemptions the contrast audit names.
The renderer keeps every line in a pool of `BEAM_CAPACITY` slots, each owning
one `Graphics` built at construction: a line's geometry is drawn once, when
its packet is shown, and a frame only sets each live line's opacity, so a
frame allocates nothing of its own. When the pool is full the line sent first,
the most faded, yields its slot. A relayout re-routes every live line between
its nodes' new places, so a paused moment survives a resize. Each line packs
its flags (`layout.ts`): `CROSS` 1, `CONTROL` 2, `RELAY` 4 and `DROPPED` 8.

**Nodes.** Each node is a vessel inside a ring (`renderer.ts`, `glyphs.ts`).
The disc's inside, `--color-panel` with no outline, fills from the bottom to the
node's own windowed count over 1.25 limits (`VESSEL_SCALE`, `lib/limit.ts`), in
`--color-level`, one stratum per non-empty window bucket, oldest lowest, where
the inside is at least `STRATA_MIN_INNER` px and a request's stratum at least
`STRATUM_MIN`; the part over the brim is `--color-bad`. The brim, 1.5 px of ink
at 0.8 of the inside, is the limit; it thickens into a red cap while the
engine's `brim` decision is `Rejected`. A limit more than `LIMIT_ON_SCALE`
Sends away is off the scale: no fill, brim or cap, and the key says so. A
Send's rejected requests drop a red band into the vessel's headroom, the hits
that would have overflowed, clipped to the disc, rebounding and fading over 600 ms (at
rest and hatched under reduced motion). The ring is the share of the cluster's
windowed hits the node has heard: a closed neutral ring while its `lag` is
`CaughtUp`, an amber arc over a thin amber track while it is behind, held a
twelfth short of closing (`ARC_NOTCH`), sweeping up to its new share in the
frame its line appears. The selected node wears a 1.5 px outline, which sweeps closed
toward its heartbeat while it holds hits it has not sent; a hovered disc, or a
control that names a node, previews it dashed. The selected node's gateways
wear a port: a diamond outside the ring facing the zone each relays into,
hollow while suspected; their relays leave from it. Every drawn value goes into
the canvas's `glyphs` table first and is drawn from there.

**Labels.** Zone titles sit at the ring centres and each node's name, "node 4"
("node 4 · silenced", "node 4 · can't reach zone b" where a cut names it),
above the disc in the upper half of its ring and below it otherwise, 7 px
outside the ring, flipped or nudged when it would come within 12 px of another
name or touch a node's marks. The stage paints, back to front, the ring
guides, the lines, the labels with their halo and the nodes: a line lasts up
to a second, so it runs under a name, whose halo knocks a small gap in it,
rather than hiding it. The renderer publishes the
stage centre (`data-centre`), the rings (`data-rings`), the stroke width
(`data-cross-width`), the marks drawn (`data-marks`) and every label's box
(`data-label-boxes`) on its canvas, and every chart publishes its label boxes
the same way, which is how the audit checks canvas text.

**Why a node grid over the canvas.** The PixiJS canvas is opaque to assistive
tech and to test tooling. `NodeGrid` lays every node over its disc as a
focusable cell of a `role="grid"` (one row per zone, a roving tabindex) holding
the node's count, centred in its disc (all counts shown or all hidden, as they
fit), and a Send's decision beside it ("+25 admitted", "25 rejected"), named by
a sentence ("Select node 7, zone b, sees 412 of 430, 18 behind"; only the
focused cell carries the live sentence, and a node that
lacks a change adds how long, at least). Left and Right
move within a zone, Up and Down to the same rank in the adjacent zone, Home and
End to the zone's ends, Enter or Space selects and Escape returns the selection
to the scenario's node. The cells
take no pointer events: the stage's hit test (`nodeAt`, the nearest disc within
its radius or a 24 px target) picks the node, so a mouse, a touch and a test all
reach the same code. Hover, focus and tap show one tooltip ("select node 7 ·
zone b · sees 412 of 430 (18 behind) · not caught up (≥ 1.5 s)"), and "Show as
table" lists the same rows as a table; both are in (zone, id) order, never
re-sorted. Every printed number is a `[data-field]` element, which is the DOM
source the functional tests read.

**Charts**, under the selected node's title, in one fixed order, each shown
where the scenario lists it (`charts` in `lib/presets.ts`), drawn on 2D
canvases that share one frame: a 40 px gutter for ticks and zone names, a
76 px margin for direct labels, ticks only at 0 and the midpoint.

- **R1, the window by bucket** (Rate limiting, Sustained overload, Zone
  partition; only while the limit is on the vessels' scale): one column per
  live bucket of the selected node's window, oldest at the left, each bucket's
  hits floating on the older buckets', so the top at "now" is the node's
  `window_total`, on the vessel's 1.25 × limit scale with the limit at 0.8.
  A dashed outline shows where the cluster counted more in a bucket than the
  node heard; a refused Send stands on the current bucket as a hollow red
  slashed block, labelled.
- **R2, requests**: admitted above the axis, rejected below as a hollow red
  slashed block. Without a feed it draws one bar per Send in order, the
  node's id under each (`lib/requests.ts`); with a feed, requests per 100 ms
  slot on the shared time axis, merged into seconds past 50 bars. Its caption
  reads the engine's session counters.
- **L, who is behind**: one 5 px row per node in (zone, id) order, zone names
  in the gutter, an amber run in every slot the node's `lag` was not
  `CaughtUp`.
- **S, the share of data bytes that crossed a zone** over the window ending at
  each slot, over two dashed predictions: with zones, `(Z−1)/(N−1)`, and with
  no zone, the mean of `(N − n_z)/(N − 1)` over the nodes.

The time charts (R2 with a feed, L and S) share one domain, the last rule
window of virtual time, read from `lib/charts/history.ts`: preallocated rings
of 100 slots that open as virtual time crosses each slot's start, never per
frame. One x axis sits under the last time chart. A readout line under the
stack names the item under the pointer, or under a focused chart's arrow keys
(one bucket, request or slot per arrow, a second with Shift); each chart is a
`role="slider"` with a sentence for its label, refreshed once a second; and
"Show the charts as tables" lists the selected node's window by bucket and the
Sends.

**Detail pane.** One column that never swaps: the selected node's title (with
"Esc returns to node N" while another node is selected), the scenario's charts,
**Gossip targets** and its identity, and
"Remove node N" at the foot. Gossip targets opens with the route sentence
("node 0 sends to its own zone directly, to zone b through node 4, and to zone
c through node 8") and is one table: the node's own zone, its zone peers, one
row per remote zone naming the gateway its runtime chose (with the changes not
yet acknowledged and how long an answer has been owed), the failover, gap
report, retransmission and sweep counters, and the error budget. Every figure
is the runtime's own admin row; the page chooses nothing.

**Controls** (one model: time, traffic, network, membership, configuration).
The transport holds Play/Pause, Step, Send and Speed (Speed sits in the
Controls disclosure below 640 px). Send sends a burst of
Requests per Send to the selected node: one-hit requests it decides in order,
admitting each while its window has room and rejecting the rest, its label
saying so ("Send 25 requests to node 0", "Send 25 requests" below 640 px,
`lib/controls.ts`). A command
that creates something to spread (an admitted Send, Heal, Add) pressed while
paused plays until no node that waiting can reach is behind and one heartbeat
period has passed since the last wave, so the acknowledgements have been
sent, or 16 periods, then pauses itself; the readout says "playing until every
node has it" while it does. In Propagation the Send also stops before each
wave, which the engine holds until Step draws it with its counts. A Send
rejected whole runs no time; pressed while playing, a command leaves time
alone. Play never runs silently: when time runs and nothing is coming (no
feed, no hits held for a heartbeat, no node a wave can still reach), the
narration says so at once and quotes the next action's control, with the
window's edge counted down when hits will leave it; a preset whose seed leaves
the selected node holding hits shows its heartbeat sweep and says when they
leave.
Step goes to the next event (the next wave of packets that carry hits, the
next instant hits leave the window, or one heartbeat period when neither is
coming) and is never disabled for playing. The rail has the scenarios in four
groups (the current one marked by a rule, never filled, and inert), Requests
per Send (checked when committed: Enter or leaving the field), Restart, a "Tune the
cluster" disclosure (edits stage, counted on its summary, until Rebuild;
"Back to the scenario's settings" restages the scenario's own), then two more
disclosures, closed at first so the desktop rail fits without scrolling:
Network (the list of cuts, each with its own Reconnect; Cut zone X off; Heal k
cuts), which opens itself whenever a cut is listed, and Cluster, whose Add adds
a node to every zone or to the zone picked, and keeps the pick. The rail's group
labels are letterspaced small caps. Each cut is drawn where it happens: a cut zone's ring dashed, a silenced
node's outline dashed and its disc hatched, a node its zone cannot hear barred
on the side facing its zone. The detail pane offers the selected node's
gateway faults (Silence node N, Cut node N off from zone X) behind one closed
disclosure. Before a story's end no fault and no Heal is rendered: the caption
offers the story's own fault and the heading its repair, and no two buttons
share a name. A scenario button,
Restart and Rebuild build the new run before they tear the old one down, and
Undo brings the old run back exactly until the next command or 30 s. A disabled
control says why beside it. The workspace stays mounted across a rebuild, so an
open disclosure and keyboard focus survive it. The transport says how long the
last heartbeat period took to watch at the chosen speed.

**Presets** (`presets.ts`): Rate limiting, Propagation and Sustained overload;
Zone partition, Packet loss, Gateway failure and Gateway cut; Steady state and
No zone configured; Sandbox. Each declares its config, the node it selects,
Requests per Send, its charts, its story and the scenario its story hands over to.
Rate limiting (limit 100, the default) and Zone partition (limit 100, zone c cut
at load) put the limit on the scale. Gateway failure and Gateway cut open
healthy: after the reader's first Send has run, the caption offers the fault
on node 0's gateway into zone b (Silence node N, or Cut node N off from zone
b), whose press breaks it and brings node 0 its next Send in one command; the
run then plays, with nothing filled and a meter on node 0's wait against
`suspect_after_ms`, through the detection and the failover to the ending.
Every preset opens on a warmed, settled cluster: the page steps whole heartbeat periods until every node has a gateway
into every other zone and a period passes with no packet, then seeds it.
Propagation settles its seed before the first paint. Only the presets whose
subject is traffic have a feed (Steady state, No zone configured, Sustained
overload), plus Gateway cut's trickle of 2 hits/s at node 0 from its fault
on, which keeps node 0 sending data its cut gateway must answer with "cannot
relay".

**The next action** (`lib/next.ts`). In every state the page decides one next
action from the run alone: press a transport control, press a button in the
caption's action line (Select node N, Use 25 requests), press the heading's repair,
go to the next scenario at a story's end, finish typing Requests per Send, wait, or
watch. Its control is the only filled one on the page (`data-primary`); the
action line names it by the label the control renders; a wait fills nothing and
shows a meter of its progress; the goal above the line explains the act and
never commands. Each story moves through acts in `observe`, the one place a
run's act changes. Three skip links lead the Tab order: "Skip to the next
step" focuses the filled control or the line, "Skip to the cluster" the
stage's keyboard grid and "Skip to the time controls" Play. The stage is a
section labelled by its heading, and the outline runs H1 (the title), H2 (the
rail's groups, the stage heading, the pane's node title, the glossary) and H3
(the chart and inspector sections).

**The heading and the narration.** The heading (`lib/heading.ts`) states the
cluster: how many nodes see how many hits of the limit, the gap, the selected
node's reopening countdown while it refuses, the over-admission while the truth
passes the limit, the names of the cuts that strand nodes and the one repair
that undoes them. Each form has a template id (`data-template`). The narration
(`lib/narration.ts`), the page's one live region, states the last event and its
reason: a decision, a run's end, a refusal with the nodes whose hits fill the
window, an expiry, a wave on Step, a gateway change, a fresh start.

`window.sim` is the live engine, the handle the audit and the console use
(`sim.snapshot(inspect, watch)`); R1's canvas publishes its columns
(`data-columns`) and L's its rows and marked slots (`data-rows`,
`data-marked`); the stage canvas carries `beams`, the renderer's line pool (`len`,
`redraws`, `sent`, `alpha`, and the `push` and `removeAt` the audit wraps to
see each line arrive and leave), `beamGfx`, the one Graphics per line slot,
and `glyphs`, the `GlyphTable` of every node mark as drawn (vessel heights,
strata, cap, ring role and arc, port centres, the refusal's band, the
selection and the preview); and the stage pane publishes `data-clock` (what
time does: `paused`, `playing`, `capped`, `settled`, `per-wave` or
`before-wave`) and `data-playing`.

## Messages

The detail pane's second view, **Details · Messages**, is a network inspector:
every message the cluster sent since the run's first paint, one row each, in
send order. The engine keeps them in a bounded capture
(`src/capture.rs`): fixed columns for the newest 32,768 messages, their raw
86-byte headers and a 2 MiB arena for bodies, all allocated when the `Sim` is
built, plus markers (a node's decision, a gateway switch, a join, a removal, a
heal) and a filtered view the page reads a window of rows from, through one
preallocated `f64` buffer (`Sim.message_rows`). The capture counts By type and
filters (scope, direction, tier, types, lost only), so the page tallies
nothing. Selecting a message decodes it then, with the library's own
`read_header` and `decode`, and links it to what it answers or caused (its
ack, its gap report, its repeat, its probe answer), found by bounded scans of
the same pair's kept messages.

Plain acks, an ack that carries nothing else and arrived, are left out of
the list by default (`Filter::plain_acks_hidden`), so a Send's data is not
pushed out of the eight rows by its acknowledgements. The capture still counts
them By type and in the head, and the status line says how many are hidden
and shows them in one press. A pair lists them, since its ladder draws each
round trip, and so does asking for acks by type.

Each message has one role, read once from its header (`MessageRole::of`), and
riders for its other signals; the stage draws the role's mark: data an
arrowhead, an answer a dot, an ask (probe, sweep request) a ring, a gap report
a square. The frame (`lib/frame.ts`) mirrors `write_header` field by field
and the body entry by entry: each dictionary's length and ids, then one field
per cell in each column. The diagram draws header and body on one 16-byte
scale, a group per body section; `tests/messages.spec.ts` checks every byte of
a real packet belongs to exactly one field and each field, header and cell
alike, reads the engine's decoded value.

The frame reads like a packet inspector's three linked panes: the cells table,
the field boxes and the hex. Pointing at a box or a byte previews its field on
the field line; clicking selects it, which marks its bytes in the hex, opened
and scrolled to them, until it is clicked again. A slot and the dictionary id
it names light each other (dashed), and a cells-table row lights its cell's
bytes and the two ids it names.

Nothing moves under the pointer. The field line is three one-line rows,
whatever it reads, so crossing the boxes never shifts them; the hex scrolls
within itself; the pair button turns into its own way back in place; where a
node's two button groups wrap, every scope keeps their two lines; and the list
stops following the newest while the pointer is on it, counting what arrives
as newer in a note over its foot until the pointer leaves. In a pane narrower
than 300 px, where the selected message's words wrap, the list shows five rows
instead of eight and the status keeps two lines; both follow the pane's width,
never what is selected.

## Fonts

Source Sans 3 (the interface, counts and numerals), Source Serif 4 (the goal
and the glossary) and Source Code Pro (hex ids), self-hosted from the
google/fonts registry at one pinned commit (`FONTS_COMMIT` in the Makefile).
`make fonts` downloads the three variable faces and their `OFL.txt`, instances
them to the weights the page uses (400 and 600; Source Serif 4's optical size
8 to 20), subsets them to the characters the pages print, and writes the
woff2 files and licences to `src/fonts/` and, byte-identical (a hygiene check),
to `docs/study/dashboard/fonts/`. It needs the network and fonttools, so it is
not part of `make test`; its outputs are committed. `font-display: block` holds
text until a face loads; the canvas and the charts wait for the faces
(`fontsReady`, `lib/theme.ts`), failing open after `FONT_GATE_MS`.

## Layout

- `src/App.svelte` — orchestrates the session: builds and warms the `Sim`,
  runs the play loop, owns transport state and the selection, and runs every
  engine call through one queue, showing each batch's lines with its
  snapshot. The stage takes state as props (the speed) and the packets as
  commands (`show`, `reset`, `reject`) in the queue's order.
- `src/tokens.css` — the design tokens, the one source of design values. Each
  colour holds its light and dark value in `light-dark()`: the OS preference
  picks one and `<html data-theme="light|dark">` overrides it, which sets the
  browser floor at Chrome 123, Safari 17.5 and Firefox 120. The study dashboard
  keeps a byte-identical copy. `src/app.css` holds only the base element rules.
- `src/lib/theme.ts` — `readTheme` resolves the colours and the canvas type
  PixiJS and the charts need as numbers, painting each colour and reading the
  pixel back; `watchTheme` reports an OS scheme or `data-theme` change;
  `cssColor` formats a colour for a 2D canvas.
- `src/lib/format.ts` — the one place a number or zone name becomes text.
- `src/lib/sim/` — the wasm boundary. `types.ts` hand-mirrors the serde shapes
  (the generated `.d.ts` types every payload as `any`); `sim.ts` is the typed
  wrapper that converts JS numbers to the `bigint`s wasm-bindgen wants for u64
  arguments, asserts the numeric boundary contract at runtime, and keeps the
  list of cuts (`lib/cuts.ts`) by what each means, applying them to a node
  that joins.
- `src/lib/run.svelte.ts` — `Run`, one run of one scenario: its engine and what
  the page keeps about it, which Undo swaps back whole.
- `src/lib/next.ts`, `heading.ts`, `narration.ts`, `controls.ts`, `limit.ts`,
  `glyphs.ts`, `requests.ts` — the next action, the heading, the narration's
  sentences, the transport's labels, the limit's scale, the one glyph geometry
  and the ring of the reader's Sends.
- `src/lib/stage/` — `layout.ts` is the geometry (`stageLayout`, `beamPath`,
  `pointOn`, `reachT`, `nodeAt`); `renderer.ts` is the framework-agnostic
  `StageRenderer` that owns the PixiJS canvas, the line pool, the labels and
  the glyphs.
- `src/lib/charts/` — `history.ts` holds the time charts' slot rings and the
  windowed share; `draw.ts` draws R1, R2, L and S in one frame, every label
  through one halo-and-record helper; `readout.ts` words the readout line.
- `src/lib/components/` — `Stage` (the renderer and the key), `NodeGrid`
  (grid, counts, decisions, tooltip, table), `StageCaption` (goal and action
  line), `StageHeading`, `Charts`, `NodeInspector` with `GossipTargets`,
  `ControlRail`, `TransportBar`, `Speed`, `Glossary`, `RoleGlyph` and `Icon`
  (the drawn marks), `Sentence` and `InfoTip`.
- `src/lib/presets.ts` — the scenario presets: a config, the node
  it selects, Requests per Send, its charts, its story and the scenario it hands
  over to, an optional feed and an `async seed(sim, config)` that
  fires the opening commands against a fresh, warmed cluster (`warm`) and
  reports the hits they leave held for the selected node's heartbeat. A feed
  injects ⌊rate·T⌋ hits by virtual time T since the build was handed to the
  reader.
- `src/wasm/` — generated by `pnpm run build:wasm`; never edited or committed.
- `tests/screenshot.spec.ts` — the functional smoke.
- `tests/audit.spec.ts` — the automated design audit (see "Design rules").
- `tests/motion.spec.ts` — the packets in motion (see "Tests").
- `tests/story.spec.ts` — each story walked by its next actions;
  `tests/next.spec.ts` and `tests/next-actions.ts` — the next-action table.
- `tests/drive.ts` — Step, a heartbeat period of Steps, Steps until a
  condition, a selection and a Send that returns once its run has ended,
  shared by the specs; `tests/sourcemap.ts` maps a bundle position
  to its source through the hidden source maps the build writes.

## Develop

```sh
pnpm install
pnpm run dev        # builds the wasm (debug) and starts Vite with HMR
```

`pnpm run build` rebuilds the wasm in release, type-checks with `svelte-check`,
and runs the production Vite build — this is what `make wasm-check` runs.

## Running the browser tests

```sh
pnpm exec playwright install chromium   # one-time
pnpm run build
pnpm run screenshot                      # writes screenshots/ring-{initial,gossip,converged}.png
pnpm run audit                           # eleven projects; writes audit-shots/
```

See "Tests" below for what each suite checks.

## Design rules

The audit checklist for this page and, through `docs/study/README.md`, for the
study dashboard. A rule that assumes the study's data model says "N/A" and why.

1. Bayesian wording only: the UI prints no statistics; run-specific timings say "in this run" (A8).
2. Relative time only: virtual time is elapsed seconds, never a wall-clock time (A8).
3. Fixed order, never re-sorted: zones by index, nodes by (zone, stable id), a fixed preset list (A5).
4. Tufte-grade: data-ink, direct labels, no chartjunk, no legends (visual audit). Zone ring guides repeat what position and the ring title say, so they are exempt from the 3:1 graphics rule.
5. Light and dark from tokens, and the phone works (A1, A7, visual audit).
6. Screenshot-audited and Playwright-tested (CI).
7. No literal numbers in markup: preset blurbs come from config and every printed number is a `data-field` element (A9).
8. Every estimate followed by its interval: N/A, the UI shows exact values of one deterministic run.
9. One notation per context, fixed significant figures, singular units (A2).
10. Honest scale, axes fitted to the data (visual audit).
11. Zero gets its own treatment, never symlog (visual audit).
12. Censored values marked "≥": a node that lacks a change reads "not caught up (≥ t)" in its tooltip, and the stage heading gives the largest t, from one heartbeat period up, where t is the time since the oldest missing change's cell was last updated at its origin (the engine's `lag`, `Behind` or `Stranded`, with its `missing_for_ms`). That update is no earlier than the change itself, so t never overstates how long the node has been behind (A4).
13. Tie band: N/A, the UI makes no comparisons.
14. The lede and the stage heading state the cluster; specific empty states (A4, A18).
15. The reference is drawn first, muted and labelled (visual audit).
16. One encoding everywhere (visual audit).
17. Shape carries meaning and colour only repeats it (visual audit).
18. Seed ticks: N/A, one run, no seeds.
19. Paint order and halos; labels stay off the series (A3, visual audit).
20. Colour tokens only, the four type tokens, named geometry constants, measured labels (grep gates).
21. Page order, titles, notes, axis units, a prose measure of 45 to 75 characters (`--measure`, 34em) on a 4 px leading grid (A12, visual audit).
22. Breakpoints that keep everything usable: 1100 px and 640 px, audited at 1440, 1280, 1100, 768 and 400 px (A1, A3).
23. A "Show as table" fallback and a method section (A4).
24. Scorecard rules: N/A, no scorecard.
25. Detail-pane rules: fitted axes, no duplicated sentences (visual audit).
26. One rAF-coalesced draw, a debounced ResizeObserver, focus kept across a rebuild (A6).
27. Accessibility: a focusable roving-tabindex grid, sentence labels, tooltips on hover, focus and tap, targets of at least 24 px, contrast (A3, A6, A7).
28. Automated checks carried over (CI).
29. Cause and effect in one frame: every packet is drawn as a line the instant it is sent, the instant the engine delivers it, so each count changes in the frame its line appears, never before; Play never waits for a packet, and overlapping waves draw together; a line fades over one simulated second. A command first runs past gabion's emit floor. In Propagation a Send stops before each wave, which the engine holds until Step draws it with its counts. Step stops at the next wave, which it draws at once, or at the next instant hits leave the window (motion suite).
30. One next action: in every state exactly one control is filled, the caption's action line quotes its label, a wait fills nothing and shows its progress, and the goal never commands (A49, A54, A56; story suite); Play is never silent (A61).

The grep gates, which `make hygiene` runs: no colour literal outside
`tokens.css`, every `font-size` a `var(--font-size-*)` token and no
`--font-size-title` (the title is set at body size; the study dashboard keeps
its own), no token a component names that
`tokens.css` does not define (so no pre-token name such as `--ink` survives),
and no `new Graphics` in `renderer.ts` outside its constructor and
`#createNode`.

Automated checks, run on every preset after a walk by Step:

- A1: no page or console errors, no failed requests, no page-level horizontal overflow.
- A2: no "NaN", "undefined", "null", "Infinity", "[object" or "e+" in page text; no number and unit joined by an ASCII space ("10 s" takes U+202F), no spaced percent sign, and no hyphen-minus before a number.
- A3: no two visible text boxes, DOM or canvas, overlap by 1 px or more, also in a converged state; no text is below the smallest type token (`--font-size-caption-sm`) or 12 px and none is clipped by an `overflow: hidden` ancestor; no glyph that carries meaning is set from a font; the stage names every node; tooltips stay inside the stage; and for every zone count the stage's rings (grown by the largest disc) and labels lie inside it, no two nodes of different rings touch, and no cross-zone `beamPath` comes within a disc and half a stroke of a third ring, and every line bends through the centre exactly when its nodes' zones differ and wears its packet's kind, tier and fate (a dot for an acknowledgement or a sweep request, a relay marked as one), one line per packet.
- A4: data correctness, recomputed independently from the engine snapshot in the test's own code: the lede's counts, each node's behind-by and gateway-for count, the heading (A18: its form, truth, gap, countdown and censored "not caught up (≥ t)"), R1's total and columns for the selected node, R2's session counters, L's (zone, id) rows, both of S's predictions (with unequal zones) and, for the selected node, its Gossip targets.
- A5: fixed order across the grid, table, the charts (R1, R2, L, S, as the scenario lists them) and Gossip-targets rows; the key lists exactly the marks drawn.
- A42: every node mark against the layout and the snapshot: each port on its circle facing its zone and clear of its disc, every ring and count; the selection clear of facing rings; each name a node's name, no larger than the counts, inside the canvas and clear of every mark; the fill's top and brim on the vessel's scale, the cap with the brim decision, the ring's role with the lag.
- A6: interaction: the zone stepper and Rebuild, each network action and heal, keyboard navigation with focus kept across a rebuild, a tooltip on hover, focus and tap, and the study link's form (`study/` joins the site only in the Pages build, so its href is checked, not followed).
- A7: contrast from computed styles, text at 4.5:1 and graphics at 3:1 on the surface they sit on, translucent marks composited over it first, in both themes, with targets of at least 24 px.
- A8: the wording scan (rule 1) and the clock-time scan (rule 2).
- A9: a digit scan outside `[data-field]` elements (rule 7).

The story, motion and page checks the test titles name:

- A10: every visible text is set in the three self-hosted faces, loaded before the first render, and every request stays on the page's own origin.
- A12: every line of text on a multiple of 4 px, and the serif prose (the goal, the glossary) at most 75 characters a line.
- A13: cause and effect in one frame in every preset: no count rises in a frame before a line into it appears or its own request is admitted.
- A16: counts equal `window_total`, fit their disc, and keep 4.5:1 on the fill and on the empty inside.
- A17: a Send's feedback in the frame of the press, and its run, which ends one heartbeat period after its last wave.
- A18: the stage heading in all its forms, with template ids, the countdown, the over-admission clause, the hops and repairs only.
- A19: one live region, no claim said twice across the heading, the narration and the decision text, and at most two narration lines.
- A20: the vocabulary: no visible text or accessible name says tick, round, converged, informed, lagging, Σ, RTO, relay floor, click any disc, aggregate, origin, burst or server (the glossary's node entry aside), and no button but Send says "send"; the title "Gabion rate limiter" and "rate limit" in the first viewport.
- A21: keyboard: Space, → and Escape act only from the page itself.
- A22: reachability and space: the one-row header from 1100 px; from 1100 px the rail fits without scrolling in every preset with its disclosures closed, the outline never skips a level and the three skip links lead the Tab order; below 1100 px nothing scrolls inside the page; the tablet's discs keep a radius of at least 10.9 px; and the phone's transport is one row of at most 56 px with Play and Send in the viewport at every 200 px of scroll.
- A26: the glossary opens in the detail pane from 640 px without moving or covering the stage, keeps its group order, uses the page's words, and lists the keys.
- A40: the Rate limiting walkthrough on the stage, state by state.
- A46: the one time model: a rejected Send runs no time, a paused Send runs until settled or its cap, and the readout says while a run bounds it.
- A48: Zone partition over-admits on local views, and the heading says so.
- A49: one next action per state: one filled control when the line says Next, none in a Wait or a Watch, never disabled, quoted verbatim by the line, in view with it.
- A50: a disabled control says why beside it.
- A51: affordance: actions are buttons, the ink fill only on the next action, the disc preview of every control that names a node.
- A52: the skip link focuses the next action, which the action line describes, and nothing focusable sits in the live region.
- A54: a wait shows a meter on the action line that never falls.
- A55: Propagation's Send stops before each wave, one that flushes at once included, and Step draws wave 1 alone, then the relays, then reaches the window's edge.
- A56: a goal never begins a clause with a control's verb or quotes a control's label.
- A57: the sliding-window act paces itself: Send is the next action again only in a new bucket.
- A59: typing in Requests per Send never moves the next action; a committed invalid value does.
- A60: a Send is a burst of one-hit requests: 250 at limit 100 admits 100 and rejects 150, and the verdict states the split.
- A61: Play is never silent: in every preset at load and after each story's settled state, by 300 ms of simulated time a stage mark changes, or the narration says nothing is coming and quotes the next control's label.

`tests/audit.spec.ts` automates them, in ten projects, and checks each preset a second time with `data-theme` forcing the other theme. It saves a full-page PNG per project, preset and theme to `audit-shots/`. `tests/motion.spec.ts` checks rule 29 with motion on and saves Propagation's two waves, just drawn by Step, as `propagation-wave1.png` and `propagation-wave2.png`, and a paused fade as `lines-paused.png`.

The visual audit reads those PNGs for: alignment, spacing rhythm, type
hierarchy, nothing clipped, a dark theme as considered as the light one, and a
fully usable phone layout.

## Tests

`pnpm run screenshot` is the functional smoke (one project at 1440 px in the
light theme): it boots the real core on a settled cluster, spreads a Send to
every node and watches the hits leave the window, sends from the transport to
the selection, selects, adds and removes nodes (and checks a joiner is cut as
its zone), drives every control and checks the detail pane, reading
numbers from the node table, and checks that every data packet Sustained
overload sends, by its feed's submits or by its steps, is drawn, one line each.

`pnpm run audit` runs four suites. `tests/next.spec.ts` checks every row of
the next-action table, every goal against the clause rule and the heading's
forms, with no page. `tests/story.spec.ts` walks Rate limiting state by state
in every audit project and the motion project, pressing only the filled
control, and checks in each state that one control is filled and the line
quotes it, that a wait shows a meter that never falls, that the goal never
commands and that one live region speaks, with the heading's templates and the
refusal's sentence; Propagation's Send stopping before each wave that Step
draws; Zone partition's 200 admitted against 100; Requests per Send checked on
commit; a Send of 250 at limit 100; Play never silent; the skip link and keys; buttons and boundaries and the dashed preview
of every control that names a node; the title; the one-column pane; and a
story's hand-over and Undo. The design audit is ten projects (widths
1440, 1280, 1100, 768 and 400, each in light and dark, with motion reduced).
Its main test walks every preset a few heartbeat periods by Step at 4×, runs A1
to A9, checks the stage tooltips, and recomputes A4 and A5 from the engine's
snapshot, then repeats the page checks with `data-theme` forcing the other
theme. Further tests check S on its prediction in Steady state and with unequal
zones, and the charts with one node (at the widest and the narrowest stage);
one frame for every chart, L's marks in Zone partition and the readout by
keyboard; the share window and the request rings by arithmetic; the stage geometry
for every zone count (at the widest and the narrowest stage, with facing discs
of neighbouring rings kept apart); that the lines a Step draws are its packets,
one each with its packet's kind, tier and fate, over packets of every kind (a
node added to the live cluster brings the join sweep); that a paused stage's
labels are not rebuilt per snapshot; that every preset opens warmed and settled
(each seeded node's first wave reaches one gateway per other zone, and
Propagation opens with its seed everywhere and no line); that runs go quiet
after agreement; that both gateway presets fail over within the rule window;
that the transport bar keeps its height and its readouts their place when the
heartbeat reading appears, and is one row from 1100 px up; the node glyph
through a Rate limiting walk (levels, strata, caps, the rings in every frame
of a Send's run, counts and their contrast, and the refusal's band inside its disc,
above its brim and clear of its count); the faces (every visible text in the
three families, every request to the page itself) and the stage drawing though
a face fails to load; the key against the marks drawn; and the interactions,
with touch.

The motion suite (one project, 1440 px, light, motion on) checks rule 29: in
every preset, played at 4× after a Send, no node's count rises in a frame in
which no data line into it appeared and it admitted no request of its own, and
while Propagation's run stands before a wave the counts shown are the
engine's (also for Gateway cut at limit 100 and a one-second heartbeat, whose
trickle flushes at once); back-to-back Sends each flush at once, past the emit
floor; Step draws Propagation's two waves one at a time, each with its counts,
and then reaches the window's edge; Play runs at the chosen speed in every
scenario, printing the most lines each puts on the stage; a line lives the
fade over the speed, at 1× and at a fifth, and Pause freezes the lines, their
opacities, the pool and the pixels, each drawn at its ink times what is left
of its fade, under the labels; the heartbeat readout; a ring sweeping up in
the frame its line appears; the allocations of the stage's per-frame
functions and of the path that draws a packet's line, every one tracked by
the heap profiler in a browser that only interprets and mapped to its source
through the hidden source maps: after warm stretches, a stretch of 300 played
frames of Packet loss (node 0's gateways' relays drawn), Rate limiting
(vessels redrawn, rings sweeping, refusals played) and Propagation (the
heartbeat sweep), in which they allocate nothing but boxed doubles, the
engine's own. The checks of Play's pace, of a line's life, of the heartbeat
readout, of the back-to-back Sends and of the allocations run the page on
Playwright's fake clock, so they hold on any machine.

Full-page PNGs land in `audit-shots/`, which is gitignored; CI uploads it as a
workflow artifact. All of it downloads a browser, so, like the node
`smoke.cjs`, it is an on-demand and CI run, not part of `make wasm-check`.
On the machine that wrote this, `pnpm run audit` takes three to five minutes
with Playwright's default workers, depending on what else is running.

## Why no `vite-plugin-wasm`

The app needs no `vite-plugin-wasm`: the wasm package is built with
`wasm-pack --target web` (see `build:wasm` in `package.json`), whose glue loads
the module via `new URL('…_bg.wasm', import.meta.url)`, which Vite resolves and
emits natively: one fewer dependency and no top-level-await shim. `--target web` also keeps its output isolated in
`src/wasm/`, leaving the node-target `../pkg/` (used by `smoke.cjs`) untouched.

## Numeric boundary

`u128` ids (rule, key, node id, fingerprint) cross as `"0x…"` hex strings;
`u64` counts and timestamps cross as JS numbers (serde-wasm-bindgen's default,
exact below 2^53 — far above the visualizer's volumes). `sim.ts` asserts this
once at runtime and `types.ts` documents it; if a scenario could exceed 2^53,
flip the serializer to bigints and widen the types together.
