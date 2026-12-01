<script lang="ts">
  import { tick } from 'svelte';
  import { fmtCount, unit } from '../format';
  import {
    CELL_COLUMNS,
    FLAG_BITS,
    FRAME_ROWS,
    HEADER_FIELDS,
    HEADER_LEN,
    KIND_WORDS,
    bodyFields,
    cellFields,
    fieldAt,
    linked,
    readLe,
    type Field,
    type Section,
  } from '../frame';
  import { ROLE_WORD, fmtInstant, shortId, type MessageDetail } from '../messages';

  // The frame as gabion encodes it: a byte bar to scale when there is a body,
  // the field line, the header in rows that break at field boundaries (each
  // box as wide as its bytes, on one scale), the flag bits by name, the body
  // on the same scale, section by section, and the bytes as hex. Pointing at a
  // box or a byte previews its field; clicking one selects it, which keeps its
  // bytes marked in the hex and opens it there. A slot and the dictionary
  // entry it names light each other, and a cell's row lights its bytes.
  let {
    detail,
    name,
    zoneName,
    rule,
    cell,
    onCell,
  }: {
    detail: MessageDetail;
    /** A node's name, by stable id. */
    name: (id: number) => string;
    /** The sender's zone, by name. */
    zoneName: string | undefined;
    /** The run's one rule, which every rule id in a frame names. */
    rule: { limit: number; windowMs: number };
    /** The cell whose row the pointer is on in the cells table, or null. */
    cell: number | null;
    /** The cell of the field previewed or selected here, or null. */
    onCell: (cell: number | null) => void;
  } = $props();

  const bytes = $derived(detail.bytes);
  const body = $derived(bodyFields(bytes, detail.header.cells));
  const fields = $derived([...HEADER_FIELDS, ...body]);
  const byId = (id: string): Field => HEADER_FIELDS.find((f) => f.id === id)!;
  const bodyLen = $derived(detail.wire_len - HEADER_LEN);

  /** The field under the pointer or the focus; null at rest. */
  let hovered = $state.raw<Field | null>(null);
  /** The field clicked; it stays until clicked again or another is. */
  let selected = $state.raw<Field | null>(null);
  /** The field the field line reads: the one previewed, else the selected. */
  const active = $derived(hovered ?? selected);
  let hexOpen = $state(false);
  let dump = $state<HTMLElement>();

  // A new message has new fields: nothing of the last one stays chosen.
  $effect(() => {
    void detail.seq;
    hovered = null;
    selected = null;
  });

  const cellOf = (f: Field | null): number | null =>
    f?.index !== undefined && CELL_COLUMNS.some((c) => c.section === f.section) ? f.index : null;
  $effect(() => onCell(cellOf(active)));

  /** The fields lit beside the active one: what it links to, or the cell's. */
  const lit = $derived(
    new Set(
      active !== null
        ? cellOf(active) !== null
          ? cellFields(fields, bytes, cellOf(active)!)
          : linked(fields, bytes, active)
        : cell !== null
          ? cellFields(fields, bytes, cell)
          : [],
    ),
  );

  /** Select `f`, or clear it when it is the selected one. The hex opens on
   *  its first byte by scrolling the dump alone, so nothing the pointer is on
   *  moves. */
  async function choose(f: Field): Promise<void> {
    selected = selected === f ? null : f;
    if (selected === null) return;
    hexOpen = true;
    await tick();
    const line = dump?.querySelector<HTMLElement>(`.byte[data-at="${f.at}"]`)?.parentElement;
    if (dump === undefined || line == null) return;
    if (line.offsetTop < dump.scrollTop || line.offsetTop + line.offsetHeight > dump.scrollTop + dump.clientHeight) {
      dump.scrollTop = line.offsetTop - dump.clientHeight / 3;
    }
  }

  const hex = (at: number, len: number): string =>
    bytes
      .slice(at, at + len)
      .map((b) => b.toString(16).padStart(2, '0'))
      .join(' ');

  /** A 16-byte id as the cells table prints it. */
  const id = (f: Field): string => readLe(bytes, f.at, 16).toString(16).padStart(32, '0');
  const num = (f: Field): number => Number(readLe(bytes, f.at, f.len));

  /** A field's value as the box prints it. */
  function valueOf(f: Field): string {
    const h = detail.header;
    switch (f.section) {
      case 'rule-count':
      case 'node-count':
      case 'rule-slot':
      case 'node-slot':
      case 'node-start':
        return String(num(f));
      case 'rule':
      case 'key':
        return shortId(id(f));
      case 'node': {
        const v = readLe(bytes, f.at, 16);
        return v % 256n === 1n ? name(Number(v / 256n)) : shortId(id(f));
      }
      case 'bucket':
      case 'count':
        return fmtCount(num(f));
      case 'updated':
        return unit(fmtInstant(num(f)), 's');
    }
    switch (f.id) {
      case 'magic':
        return `0x${readLe(bytes, 0, 4).toString(16)}`;
      case 'version':
        return String(readLe(bytes, 4, 2));
      case 'kind':
        return KIND_WORDS[bytes[6]] ?? String(bytes[6]);
      case 'flags':
        return `0x${bytes[7].toString(16).padStart(2, '0')}`;
      case 'cluster':
        return `0x…${readLe(bytes, 8, 16).toString(16).slice(-4)}`;
      case 'sender':
        return h.sender === undefined ? 'unknown' : name(h.sender);
      case 'start':
        return String(h.sender_incarnation);
      case 'zone':
        return h.sender_zone === 0 ? 'none' : (zoneName ?? `0x${h.sender_zone.toString(16)}`);
      case 'cells':
        return fmtCount(h.cells);
      case 'ack-start':
        return h.ack_incarnation === 0 ? 'not heard yet' : String(h.ack_incarnation);
      case 'own-ack':
        return `${h.own_ack}${h.own_ack_as_gateway ? ' · as its gateway' : ''}`;
      case 'relay-ack':
        return String(h.relay_ack);
      case 'lower':
        return h.range === undefined ? 'none' : String(h.range[0]);
      case 'upper':
        return h.range === undefined ? 'none' : String(h.range[1]);
      default:
        return `${fmtCount(f.len)} ${f.len === 1 ? 'byte' : 'bytes'}`;
    }
  }

  /** What the field line says a value is, past the box's figure. */
  function meaningOf(f: Field): string {
    switch (f.section) {
      case 'rule-slot':
        return `rule ${num(f)}`;
      case 'node-slot':
        return `node ${num(f)} of the dictionary`;
      case 'rule':
        return `${valueOf(f)}, this run’s one rule: ${fmtCount(rule.limit)} hits in ${unit(fmtCount(rule.windowMs / 1000), 's')}`;
      default:
        return valueOf(f);
    }
  }

  const range = (f: Field): string => (f.len === 1 ? `byte ${f.at}` : `bytes ${f.at}–${f.at + f.len - 1}`);

  /** What makes the message its role, at rest: the claim, then the bytes. */
  const summary = $derived.by((): [string, string] => {
    const set = FLAG_BITS.filter((b) => (detail.header.flags & (1 << b.bit)) !== 0).map((b) => `bit ${b.bit}, ${b.name}`);
    const kind = `byte 6, kind ${KIND_WORDS[bytes[6]] ?? bytes[6]}`;
    return [`What makes it ${/^[aeiou]/.test(ROLE_WORD[detail.role]) ? 'an' : 'a'} ${ROLE_WORD[detail.role]}:`, [kind, ...set].join('; ')];
  });

  function onKeydown(event: KeyboardEvent, i: number): void {
    if (event.key !== 'ArrowRight' && event.key !== 'ArrowLeft') return;
    event.preventDefault();
    const next = Math.min(Math.max(i + (event.key === 'ArrowRight' ? 1 : -1), 0), fields.length - 1);
    document.getElementById(`field-${fields[next].id}`)?.focus();
  }

  const DICTIONARY: ReadonlySet<Section> = new Set(['rule-count', 'rule', 'node-count', 'node']);
  const sum = (fs: readonly Field[]) => fs.reduce((s, f) => s + f.len, 0);
  const segments = $derived(
    bodyLen > 0
      ? [
          { label: 'header', len: HEADER_LEN, cls: 'seg-header' },
          { label: 'rules and nodes', len: sum(body.filter((f) => DICTIONARY.has(f.section!))), cls: 'seg-dict' },
          { label: 'cells', len: sum(body.filter((f) => !DICTIONARY.has(f.section!))), cls: 'seg-cells' },
        ]
      : [],
  );

  /** The body's groups, each in rows of at most 16 bytes on the header's
   *  scale, breaking only between fields. */
  const groups = $derived.by(() => {
    const titled: { title: string; sections: readonly Section[] }[] = [
      { title: 'rule dictionary', sections: ['rule-count', 'rule'] },
      { title: 'node dictionary', sections: ['node-count', 'node'] },
      ...CELL_COLUMNS.map((c) => ({ title: `${c.plain.replace(/ of cell$/, '')} of each cell`, sections: [c.section] })),
    ];
    return titled.map(({ title, sections }) => {
      const rows: Field[][] = [];
      let row: Field[] = [];
      for (const f of body.filter((f) => sections.includes(f.section!))) {
        if (sum(row) + f.len > 16) {
          rows.push(row);
          row = [];
        }
        row.push(f);
      }
      if (row.length > 0) rows.push(row);
      return { title, rows };
    });
  });
</script>

{#snippet box(f: Field)}
  {@const i = fields.indexOf(f)}
  <div class="cell" role="listitem" style:flex-basis={`${(f.len / 16) * 100}%`}>
    <button
      type="button"
      class="box"
      class:odd={i % 2 === 1}
      class:active={hovered === f}
      class:selected={selected === f}
      class:lit={lit.has(f)}
      id={`field-${f.id}`}
      tabindex={i === 0 ? 0 : -1}
      aria-pressed={selected === f}
      aria-label={`${f.plain}, ${valueOf(f)}, ${range(f)}, ${f.wire}`}
      onpointerenter={() => (hovered = f)}
      onpointerleave={() => (hovered = null)}
      onfocus={() => (hovered = f)}
      onblur={() => (hovered = null)}
      onclick={() => void choose(f)}
      onkeydown={(e) => onKeydown(e, i)}
    >
      {#if f.len >= 16 || (f.section === undefined && f.len >= 4)}
        <span class="name">{f.plain}</span> · <span class="value">{valueOf(f)}</span>
      {:else if f.id === 'flags'}
        <!-- Too narrow for a word: the bits are listed below. -->
      {:else if f.id === 'kind'}
        <span class="value">{bytes[6]}</span>
      {:else}
        <span class="value">{valueOf(f)}</span>
      {/if}
    </button>
  </div>
{/snippet}

<section class="frame" aria-labelledby="frame-title">
  <h3 class="title" id="frame-title">The frame</h3>
  <p class="caption">
    {#if bodyLen > 0}
      <b>{fmtCount(detail.wire_len)}</b> bytes · header <b>{HEADER_LEN}</b> · rules and nodes <b>{segments[1].len}</b> · cells
      <b>{segments[2].len}</b>
    {:else}
      <b>{HEADER_LEN}</b> bytes · header <b>{HEADER_LEN}</b> · no body
    {/if}
  </p>
  {#if bodyLen > 0}
    <div class="bar" aria-hidden="true">
      {#each segments as s (s.label)}
        <span class={s.cls} class:gone={s.label !== 'header' && !detail.body_kept} style:flex-grow={s.len}></span>
      {/each}
    </div>
  {/if}
  <!-- Three one-line rows, whatever it reads: the boxes below never move
       as the pointer crosses them. A row cut short keeps its words in its
       title. -->
  <div class="field-line">
    {#if active === null}
      {@const [what, how] = summary}
      <p title={what}>{what}</p>
      <p class="muted" title={how}>{how}</p>
      <p class="muted">Point at a field for its meaning; click it to mark its bytes.</p>
    {:else}
      {@const head = `${active.plain} · ${range(active)} · `}
      <p title={`${head}${active.wire}`}><b>{active.plain}</b> · {range(active)} · <code data-wire>{active.wire}</code></p>
      {@const value = `${hex(active.at, Math.min(active.len, 16))}${active.len > 16 ? ' …' : ''}`}
      <p class="muted" title={`${value} = ${meaningOf(active)}`}><code>{value}</code> = {meaningOf(active)}</p>
      <p title={active.says}>{active.says}</p>
    {/if}
  </div>
  <div class="grid" role="list" aria-label="The header's fields">
    {#each FRAME_ROWS as row, r (r)}
      <div class="grid-row">
        <span class="offset">{byId(row[0]).at}</span>
        <div class="boxes">
          {#each row as id (id)}
            {@render box(byId(id))}
          {/each}
        </div>
      </div>
    {/each}
  </div>
  <ul class="bits" aria-label="The flags">
    {#each FLAG_BITS as b (b.bit)}
      {@const set = (detail.header.flags & (1 << b.bit)) !== 0}
      <li class:set aria-label={`bit ${b.bit}, ${b.name}, ${set ? 'set' : 'clear'}`}><span class="figure">{set ? 1 : 0}</span> {b.name}</li>
    {/each}
  </ul>
  {#if body.length > 0}
    <div class="grid" role="list" aria-label="The body's fields">
      {#each groups as g (g.title)}
        <p class="group-title">{g.title}</p>
        {#each g.rows as row, r (r)}
          <div class="grid-row">
            <span class="offset">{row[0].at}</span>
            <div class="boxes">
              {#each row as f (f.id)}
                {@render box(f)}
              {/each}
            </div>
          </div>
        {/each}
      {/each}
    </div>
  {:else if bodyLen > 0}
    <p class="muted">Its cells are no longer kept: newer messages reused that memory.</p>
  {/if}
  <details class="hex" bind:open={hexOpen}>
    <summary>Show the {fmtCount(detail.wire_len)} bytes</summary>
    <div class="dump" bind:this={dump}>
      {#each { length: Math.ceil(bytes.length / 16) } as _, line (line)}
        <div class="line">
          <span class="offset">{line * 16}</span>
          {#each bytes.slice(line * 16, line * 16 + 16) as b, k (k)}
            {@const at = line * 16 + k}
            {@const f = fieldAt(fields, at)}
            <span
              class="byte mono"
              class:odd={f !== undefined && fields.indexOf(f) % 2 === 1}
              class:active={f !== undefined && hovered === f}
              class:selected={f !== undefined && selected === f}
              class:lit={f !== undefined && lit.has(f)}
              class:group={k % 4 === 0 && k > 0}
              data-at={at}
              role="presentation"
              onpointerenter={() => (hovered = f ?? null)}
              onpointerleave={() => (hovered = null)}
              onclick={() => f !== undefined && void choose(f)}>{b.toString(16).padStart(2, '0')}</span
            >
          {/each}
        </div>
      {/each}
      {#if !detail.body_kept && bodyLen > 0}
        <p class="muted">the remaining {fmtCount(bodyLen)} bytes are no longer kept</p>
      {/if}
    </div>
  </details>
</section>

<style>
  .frame {
    display: flex;
    flex-direction: column;
    gap: var(--gap-sm);
  }

  .title {
    margin: 0;
    font-size: var(--font-size-caption);
    font-weight: 600;
  }

  .caption,
  .field-line p,
  .bits {
    margin: 0;
    font-size: var(--font-size-caption-sm);
    font-variant-numeric: tabular-nums;
  }

  .caption b,
  .field-line b {
    font-weight: 600;
  }

  .bar {
    display: flex;
    gap: 1px;
    height: 8px;
    margin-left: 28px;
  }

  .bar span {
    min-width: 2px;
  }

  .seg-header {
    background: var(--chart-muted);
  }

  .seg-dict {
    background: var(--chart-axis);
  }

  .seg-cells {
    background: var(--chart-grid);
    outline: 1px solid var(--chart-axis);
  }

  .bar .gone {
    background: none;
    outline: 1px solid var(--chart-axis);
  }

  .field-line {
    position: sticky;
    top: 0;
    z-index: 1;
    padding: var(--pad-xs) 0;
    background: var(--color-panel);
    border-bottom: 1px solid var(--color-border-line);
  }

  .muted {
    color: var(--color-fg-muted);
  }

  code {
    font-size: var(--font-size-caption-sm);
  }

  .grid {
    display: flex;
    flex-direction: column;
  }

  .grid-row {
    display: flex;
    align-items: stretch;
  }

  .offset {
    flex: none;
    width: 24px;
    margin-right: 4px;
    text-align: right;
    font-size: var(--font-size-caption-sm);
    color: var(--color-fg-muted);
    font-variant-numeric: tabular-nums;
  }

  .boxes {
    display: flex;
    flex: 1;
    min-width: 0;
  }

  .cell {
    display: flex;
    flex-grow: 0;
    flex-shrink: 0;
  }

  .box {
    width: 100%;
    color: var(--color-fg);
    cursor: pointer;
    box-sizing: border-box;
    min-height: 24px;
    padding: 2px 4px;
    overflow: hidden;
    border: 1px solid var(--chart-axis);
    margin: 0 -1px -1px 0;
    background: var(--color-panel);
    font-size: var(--font-size-caption-sm);
    text-align: center;
    white-space: nowrap;
    font-variant-numeric: tabular-nums;
  }

  .box.odd,
  .byte.odd {
    background: var(--color-bg);
  }

  /* Linked to the active field: dashed, apart from the alternate rows'
     fill, the hover's solid line and the selection's fill. */
  .box.lit,
  .byte.lit {
    outline: 1.5px dashed var(--color-fg);
    outline-offset: -1.5px;
  }

  .box.active,
  .byte.active {
    outline: 1.5px solid var(--color-fg);
    outline-offset: -1.5px;
  }

  .box.selected,
  .byte.selected {
    background: var(--chart-grid);
    outline: 2px solid var(--color-fg);
    outline-offset: -2px;
    font-weight: 600;
  }

  .box:focus-visible {
    outline: 2px solid var(--color-fg);
    outline-offset: 2px;
  }

  .name {
    color: var(--color-fg-muted);
  }

  .bits {
    display: grid;
    grid-template-columns: 1fr 1fr;
    grid-auto-flow: column;
    grid-template-rows: repeat(4, 20px);
    padding: 0;
    list-style: none;
    color: var(--color-fg-muted);
  }

  .bits li.set {
    color: var(--color-fg);
    font-weight: 600;
  }

  .figure {
    display: inline-block;
    width: 1ch;
  }

  .group-title {
    margin: var(--gap-sm) 0 2px 28px;
    font-size: var(--font-size-caption-sm);
    color: var(--color-fg-muted);
  }

  .byte {
    cursor: pointer;
  }

  .hex summary {
    font-size: var(--font-size-caption);
    cursor: pointer;
  }

  .field-line p {
    height: 18px;
    line-height: 18px;
    overflow: hidden;
    white-space: nowrap;
    text-overflow: ellipsis;
  }

  /* The dump scrolls within itself, so marking a field's bytes never moves
     the pane. */
  .dump {
    position: relative;
    max-height: 168px;
    overflow-y: auto;
    overscroll-behavior: contain;
    font-size: var(--font-size-caption-sm);
  }

  .line {
    display: flex;
    gap: 2px;
  }

  .byte.group {
    margin-left: 6px;
  }

  /* In a narrow Messages view a field's words wrap inside its box. */
  @container messages (width < 300px) {
    .box {
      white-space: normal;
    }
  }
</style>
