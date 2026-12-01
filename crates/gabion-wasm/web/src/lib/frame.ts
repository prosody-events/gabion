// The frame as gabion encodes it: the 86-byte header's fields, mirroring
// `write_header` (crates/gabion/src/wire/header.rs), and the body's sections
// (crates/gabion/src/wire/body.rs). One table, because every kind shares the
// header. The frame diagram and the hex view both draw from it, and a test
// checks that every byte of a real packet belongs to exactly one field, so
// the diagram cannot drift from the codec.

/** One field: its first byte, its length, its plain name, its wire name, and
 *  how to read its value from the frame's bytes. */
export interface Field {
  readonly id: string;
  readonly at: number;
  readonly len: number;
  readonly plain: string;
  readonly wire: string;
  /** One sentence, at most 50 characters, for the field line. */
  readonly says: string;
  /** The body section it belongs to; absent for the header's fields. */
  readonly section?: Section;
  /** Its place in its section: the dictionary entry or the cell. */
  readonly index?: number;
}

/** The body's sections, in byte order: two dictionaries, each its length then
 *  its 16-byte ids, then one column per cell field. */
export type Section =
  | 'rule-count'
  | 'rule'
  | 'node-count'
  | 'node'
  | 'rule-slot'
  | 'key'
  | 'bucket'
  | 'node-slot'
  | 'node-start'
  | 'updated'
  | 'count';

/** The sections that hold one entry per cell, and each cell's bytes in them. */
export const CELL_COLUMNS: readonly { section: Section; len: number; plain: string; wire: string; says: string }[] = [
  { section: 'rule-slot', len: 1, plain: 'rule of cell', wire: 'rule_slot', says: 'The cell’s rule, by its place.' },
  { section: 'key', len: 16, plain: 'key of cell', wire: 'key_hash', says: 'The cell’s key.' },
  { section: 'bucket', len: 4, plain: 'second of cell', wire: 'bucket', says: 'The cell’s window second.' },
  { section: 'node-slot', len: 1, plain: 'counting node of cell', wire: 'node_slot', says: 'The node that counted it, by its place.' },
  { section: 'node-start', len: 4, plain: 'counting node’s start', wire: 'origin_incarnation', says: 'Which start of that node counted it.' },
  { section: 'updated', len: 8, plain: 'last updated', wire: 'last_update_millis', says: 'When that node last changed it.' },
  { section: 'count', len: 4, plain: 'count of cell', wire: 'count', says: 'The cell’s total: the larger is kept.' },
];

/** Bytes one cell takes across the columns. */
export const CELL_LEN = CELL_COLUMNS.reduce((s, c) => s + c.len, 0);

export const HEADER_LEN = 86;

/** The header's fields, in byte order. */
export const HEADER_FIELDS: readonly Field[] = [
  { id: 'magic', at: 0, len: 4, plain: 'magic', wire: 'MAGIC', says: 'Marks the bytes as a gabion packet.' },
  { id: 'version', at: 4, len: 2, plain: 'version', wire: 'VERSION', says: 'The wire format’s version.' },
  { id: 'kind', at: 6, len: 1, plain: 'kind', wire: 'kind', says: 'What the packet carries.' },
  { id: 'flags', at: 7, len: 1, plain: 'flags', wire: 'flags', says: 'Eight signals, one bit each.' },
  { id: 'cluster', at: 8, len: 16, plain: 'cluster', wire: 'cluster_id_hash', says: 'Which cluster sent it.' },
  { id: 'sender', at: 24, len: 16, plain: 'from node', wire: 'sender.id', says: 'The node that sent it.' },
  { id: 'start', at: 40, len: 4, plain: 'from node’s start', wire: 'sender.incarnation', says: 'Which start of that node sent it.' },
  { id: 'zone', at: 44, len: 4, plain: 'from node’s zone', wire: 'sender_zone', says: 'The zone the node says it is in.' },
  { id: 'cells', at: 48, len: 2, plain: 'cells', wire: 'cell_count', says: 'How many counts the body carries.' },
  { id: 'ack-start', at: 50, len: 4, plain: 'ack for start', wire: 'acks.incarnation', says: 'The receiver’s start the acks are for.' },
  { id: 'own-ack', at: 54, len: 8, plain: 'has its own changes through', wire: 'acks.own', says: 'How far it holds the receiver’s changes.' },
  { id: 'relay-ack', at: 62, len: 8, plain: 'has its relays through', wire: 'acks.relay', says: 'How far it holds the receiver’s relays.' },
  { id: 'lower', at: 70, len: 8, plain: 'after position', wire: 'range.lower', says: 'The data starts after this position.' },
  { id: 'upper', at: 78, len: 8, plain: 'through position', wire: 'range.upper', says: 'The data runs through this position.' },
];

/** The rows the diagram breaks the header into: at field boundaries, so no
 *  field wraps, each row at most 16 bytes on one shared scale. */
export const FRAME_ROWS: readonly (readonly string[])[] = [
  ['magic', 'version', 'kind', 'flags'],
  ['cluster'],
  ['sender'],
  ['start', 'zone'],
  ['cells', 'ack-start'],
  ['own-ack'],
  ['relay-ack'],
  ['lower', 'upper'],
];

/** The flag bits, bit 7 first, as RFC diagrams order them. */
export const FLAG_BITS: readonly { bit: number; name: string; says: string }[] = [
  { bit: 7, name: 'reserved, always 0', says: 'Unused: always 0.' },
  { bit: 6, name: 'probe', says: 'Asks the receiver to answer.' },
  { bit: 5, name: 'probe answer', says: 'Answers the receiver’s probe.' },
  { bit: 4, name: 'ack as its gateway', says: 'Its own-changes ack is as a gateway.' },
  { bit: 3, name: 'cannot relay', says: 'It cannot pass hits on into its zone.' },
  { bit: 2, name: 'gap in relays', says: 'It is missing some of the relays.' },
  { bit: 1, name: 'gap in its own changes', says: 'It is missing some own changes.' },
  { bit: 0, name: 'for zone (pass on)', says: 'The gateway passes these on.' },
];

/** The kinds, by kind byte. */
export const KIND_WORDS = ['ack', 'own', 'relay', 'sweep', 'sweep request'] as const;

/** Little-endian unsigned integer of `len` bytes at `at`, as a number (exact
 *  below 2⁵³) or, past that, a bigint. */
export function readLe(bytes: readonly number[], at: number, len: number): bigint {
  let v = 0n;
  for (let i = len - 1; i >= 0; i--) v = (v << 8n) | BigInt(bytes[at + i] ?? 0);
  return v;
}

/** The body's fields for a packet of `n` cells, in byte order: each
 *  dictionary's length, then each of its ids, then each cell's entry in each
 *  column. The dictionaries' lengths are read from the body itself. */
export function bodyFields(bytes: readonly number[], n: number): Field[] {
  if (n === 0 || bytes.length <= HEADER_LEN) return [];
  let at = HEADER_LEN;
  const out: Field[] = [];
  const push = (f: Omit<Field, 'at'>): void => {
    out.push({ ...f, at });
    at += f.len;
  };
  const dictionary = (what: 'rule' | 'node', says: string, entry: string): void => {
    const len = bytes[at] ?? 0;
    push({ id: `${what}-count`, section: `${what}-count`, len: 1, plain: `${what}s`, wire: `${what}_dict_len`, says });
    for (let i = 0; i < len; i++) {
      push({ id: `${what}-${i}`, section: what, index: i, len: 16, plain: `${what} ${i}`, wire: `${what}_dict[${i}]`, says: entry });
    }
  };
  dictionary('rule', 'How many rules the cells name.', 'A rule’s id, written once.');
  dictionary('node', 'How many counting nodes the cells name.', 'A counting node’s id, written once.');
  for (const c of CELL_COLUMNS) {
    for (let i = 0; i < n; i++) {
      push({ id: `${c.section}-${i}`, section: c.section, index: i, len: c.len, plain: `${c.plain} ${i}`, wire: `${c.wire}[${i}]`, says: c.says });
    }
  }
  return out;
}

/** The fields the diagram links to `f`: a slot and the dictionary entry it
 *  names, both ways. */
export function linked(fields: readonly Field[], bytes: readonly number[], f: Field): Field[] {
  const slotOf = (s: Field) => (s.section === 'rule-slot' ? 'rule' : s.section === 'node-slot' ? 'node' : undefined);
  const dict = slotOf(f);
  if (dict !== undefined) return fields.filter((e) => e.section === dict && e.index === bytes[f.at]);
  if (f.section === 'rule' || f.section === 'node') {
    return fields.filter((s) => slotOf(s) === f.section && bytes[s.at] === f.index);
  }
  return [];
}

/** Every field of cell `i`, and the dictionary entries its slots name. */
export function cellFields(fields: readonly Field[], bytes: readonly number[], i: number): Field[] {
  const own = fields.filter((f) => f.index === i && CELL_COLUMNS.some((c) => c.section === f.section));
  return [...own, ...own.flatMap((f) => linked(fields, bytes, f))];
}

/** The field that owns byte `i`, header and body alike. */
export function fieldAt(fields: readonly Field[], i: number): Field | undefined {
  return fields.find((f) => i >= f.at && i < f.at + f.len);
}
