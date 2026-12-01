import { expect, test as base, type Page } from '@playwright/test';
import { CELL_LEN, HEADER_FIELDS, HEADER_LEN, bodyFields, cellFields, readLe } from '../src/lib/frame';
import type { MessageDetail } from '../src/lib/messages';
import type { EventBatch } from '../src/lib/sim/types';
import { send, sendButton } from './drive';

// The Messages view of the detail pane (the network inspector): every message
// the cluster sent, one row each, read from the engine's capture.

/** Every test fails on an error the page throws. */
const test = base.extend<{ page: Page }>({
  page: async ({ page }, use) => {
    const errors: string[] = [];
    page.on('pageerror', (e) => errors.push(e.message));
    await use(page);
    expect(errors, 'page errors').toEqual([]);
  },
});

const status = (page: Page) => page.locator('[data-field="messages-status"]');
const tab = (page: Page, name: 'Details' | 'Messages') => page.getByRole('tab', { name, exact: true });

async function boot(page: Page): Promise<void> {
  await page.goto('/');
  await page.waitForSelector('.stage canvas', { timeout: 30_000 });
}

/** Log every message of the page's engine from now on: seq, route, role and
 *  whether it was lost. */
async function logMessages(page: Page): Promise<void> {
  await page.evaluate(() => {
    type Logged = { seq: number; src: number; dst: number; role: string; riders: number; lost: boolean };
    const w = window as unknown as { logged: Logged[] };
    w.logged = [];
    const sim = window.sim!;
    const record = (batch: EventBatch): EventBatch => {
      for (const { kind } of batch.events) {
        if (kind.type === 'PacketSent' || kind.type === 'PacketDropped') {
          w.logged.push({ seq: kind.seq, src: kind.src, dst: kind.dst, role: kind.role, riders: kind.riders, lost: kind.type === 'PacketDropped' });
        }
      }
      return batch;
    };
    const submit = sim.submitRequest.bind(sim);
    sim.submitRequest = async (...args) => record(await submit(...args));
    const step = sim.step.bind(sim);
    sim.step = async (...args) => record(await step(...args));
  });
}

const logged = (page: Page) =>
  page.evaluate(() => (window as unknown as { logged: Logged[] }).logged);

type Logged = { seq: number; src: number; dst: number; role: string; riders: number; lost: boolean };

/** An ack that carries nothing else and arrived: left out of the list by
 *  default outside a pair. */
const plain = (e: Logged): boolean => e.role === 'Ack' && e.riders === 0 && !e.lost;

/** A60 and A65 in part: before a Send the empty state shows and By type
 *  shows only all messages, ack and gap report; after it, every message the
 *  engine reported is listed and counted, numbered from 1, and opening
 *  Messages leaves the next action and its one filled control as they were. */
test('the first Send is listed message by message', async ({ page }) => {
  await boot(page);
  const nextBefore = await page.locator('#next-action').textContent();
  const primaries = await page.locator('[data-primary]').count();
  await tab(page, 'Messages').click();
  await expect(tab(page, 'Messages')).toHaveAttribute('aria-selected', 'true');
  await expect(status(page)).toHaveText(/^\s*0\s+messages/);
  await expect(page.locator('.messages .empty')).toContainText('No messages yet');
  await expect(page.locator('.by-type [data-type]')).toHaveText([/all messages/, /ack/, /gap report/]);
  await expect(page.locator('#next-action')).toHaveText(nextBefore ?? '');
  await expect(page.locator('[data-primary]')).toHaveCount(primaries);
  await expect(page.locator('[role="tabpanel"] [data-primary]')).toHaveCount(0);

  await logMessages(page);
  await send(page, 0);
  // Every node's messages: the scope chip's × widens the node scope.
  await page.getByRole('button', { name: "Show every node's messages" }).click();
  const events = await logged(page);
  expect(events.length, 'a Send makes messages').toBeGreaterThan(5);
  expect(events.map((e) => e.seq)).toEqual(events.map((_, i) => i + 1));
  const listed = events.filter((e) => !plain(e));
  await expect(status(page)).toContainText(`${listed.length} messages`);
  await expect(page.locator('[data-field="count-all"]')).toHaveText(String(events.length));
  const own = events.filter((e) => e.role === 'OwnData').length;
  await expect(page.locator('[data-field="count-OwnData"]')).toHaveText(String(own));
  expect(events.filter((e) => e.role === 'OwnData').every((e) => e.src === 0)).toBe(true);
  await expect(page.locator('[data-field="count-GapReport"]')).toHaveText('0');
  expect(events.some((e) => e.lost), 'a lossless Send loses nothing').toBe(false);

  // The newest rows are listed, in send order, each naming its route.
  const rows = page.locator('.messages .row.message');
  await expect(rows.first()).toBeVisible();
  const seqs = (await rows.evaluateAll((els) => els.map((el) => Number((el as HTMLElement).dataset.seq)))).sort((a, b) => a - b);
  const last = listed.at(-1)!;
  expect(seqs.at(-1)).toBe(last.seq);
  await expect(page.locator(`.messages .row[data-seq="${last.seq}"] .message`)).toHaveAttribute(
    'aria-label',
    new RegExp(`^message ${last.seq}, [0-9.]+ seconds, node ${last.src} to node ${last.dst}, `),
  );
  await expect(page.locator('#next-action')).not.toHaveText('');
  await expect(page.locator('[role="tabpanel"] [data-primary]')).toHaveCount(0);
});

/** A71 (TS half) and the detail: selecting a message decodes its frame; the
 *  header and body fields cover every byte exactly once, and each header
 *  field read at its offset equals the engine's decoded value. The pair
 *  button narrows to the ladder of the two. */
test('a selected message reads as its frame', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await logMessages(page);
  await send(page, 0);
  const events = await logged(page);
  for (const role of new Set(events.map((e) => e.role))) {
    const seq = events.find((e) => e.role === role)!.seq;
    const d = (await page.evaluate((s) => window.sim!.selectMessage(s), seq)) as MessageDetail;
    expect(d.bytes.length, `${role}: its bytes`).toBe(d.wire_len);
    const fields = [...HEADER_FIELDS, ...bodyFields(d.bytes, d.header.cells)];
    const owners = new Array<number>(d.wire_len).fill(0);
    for (const f of fields) for (let i = f.at; i < f.at + f.len; i++) owners[i] += 1;
    expect(owners.every((n) => n === 1), `${role}: every byte has one field`).toBe(true);
    const read = (id: string): number => {
      const f = HEADER_FIELDS.find((x) => x.id === id)!;
      return Number(readLe(d.bytes, f.at, f.len));
    };
    expect(read('cells')).toBe(d.header.cells);
    expect(read('own-ack')).toBe(d.header.own_ack);
    expect(read('relay-ack')).toBe(d.header.relay_ack);
    expect(read('ack-start')).toBe(d.header.ack_incarnation);
    expect(d.header.flags).toBe(d.bytes[7]);
    if (d.header.range !== undefined) expect([read('lower'), read('upper')]).toEqual(d.header.range);
    expect(d.bytes.length >= HEADER_LEN).toBe(true);

    // Each cell's fields read the engine's decoded cell, its slots naming
    // the dictionary entries the engine resolved.
    const body = bodyFields(d.bytes, d.header.cells);
    const at = (id: string) => body.find((f) => f.id === id)!;
    const num = (id: string) => Number(readLe(d.bytes, at(id).at, at(id).len));
    const hex = (id: string) => readLe(d.bytes, at(id).at, 16).toString(16).padStart(32, '0');
    for (const [i, c] of d.cells.entries()) {
      expect(hex(`rule-${num(`rule-slot-${i}`)}`), `${role}: cell ${i}'s rule`).toBe(c.rule);
      expect(hex(`key-${i}`), `${role}: cell ${i}'s key`).toBe(c.key);
      expect(num(`bucket-${i}`)).toBe(c.bucket);
      expect(num(`count-${i}`)).toBe(c.count);
      expect(num(`node-start-${i}`)).toBe(c.incarnation);
      expect(num(`updated-${i}`)).toBe(c.updated_ms);
      const node = readLe(d.bytes, at(`node-${num(`node-slot-${i}`)}`).at, 16);
      expect(Number(node / 256n), `${role}: cell ${i}'s counting node`).toBe(c.origin);
      const lit = cellFields(body, d.bytes, i);
      expect(lit.reduce((n, f) => n + f.len, 0), `${role}: cell ${i} lights its bytes and its two ids`).toBe(CELL_LEN + 32);
    }
  }

  // Select an own-data row through the list, shown alone by its By type
  // toggle.
  const ownData = events.find((e) => e.role === 'OwnData' && e.dst !== 0)!;
  await page.locator('.by-type [data-type="OwnData"] button').click();
  await expect(page.locator('.messages .row.message')).toHaveCount(events.filter((e) => e.role === 'OwnData').length);
  await page.locator(`.messages .row[data-seq="${ownData.seq}"]`).click();
  await expect(page.locator('#message-title')).toContainText(`own data #${ownData.seq}`);
  await expect(page.locator('[data-field="message-sentence"]')).toContainText(`Node 0 sent node ${ownData.dst}`);
  await expect(page.getByRole('list', { name: "The header's fields" }).getByRole('listitem')).toHaveCount(HEADER_FIELDS.length);
  await expect(page.locator('.frame .caption')).toContainText('header 86');
  await page.getByRole('button', { name: `See only node 0 ↔ node ${ownData.dst}` }).click();
  await expect(page.locator('[data-field="scope-chip"]')).toContainText(`node 0 ↔ node ${ownData.dst}`);
  await expect(page.locator('.messages svg.ladder').first()).toBeVisible();
  await expect(page.locator('[role="tabpanel"] [data-primary]')).toHaveCount(0);
});

/** The pair button of a message that does not touch the selected node scopes
 *  to that message's two nodes: the chip and the ladder name them, the
 *  message is listed and selected, and its rungs are at full ink. */
test('a pair is the selected message’s two nodes', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await logMessages(page);
  await send(page, 0);
  await page.getByRole('button', { name: "Show every node's messages" }).click();
  const events = await logged(page);
  await expect(page.locator('.messages .row.message').first()).toBeVisible();
  const listed = await page.locator('.messages .row.message').evaluateAll((els) => els.map((el) => Number((el as HTMLElement).dataset.seq)));
  const far = events.find((e) => e.src !== 0 && e.dst !== 0 && listed.includes(e.seq));
  expect(far, 'the newest rows hold a message between two other nodes').toBeDefined();
  const { seq, src, dst } = far!;
  await page.locator(`.messages .row[data-seq="${seq}"]`).click();
  await page.getByRole('button', { name: `See only node ${src} ↔ node ${dst}` }).click();
  await expect(page.locator('[data-field="scope-chip"]')).toContainText(`node ${src} ↔ node ${dst}`);
  await expect(page.locator('.messages .row.selected')).toHaveAttribute('data-seq', String(seq));

  await expect(page.locator('.messages svg.ladder:not(.faded)').first()).toBeVisible();
  await expect(page.locator('.messages .list-head .lanes')).toHaveText(`node ${src}node ${dst}`);
  // The pair button turned into its way back, in the same place.
  const back = page.getByRole('button', { name: "See all of node 0's messages" });
  await expect(back).toBeVisible();
  await back.click();
  await expect(page.getByRole('button', { name: `See only node ${src} ↔ node ${dst}` })).toBeVisible();
});

/** At 768 px the list's columns fit the pane: neither the Message head nor
 *  any row's words are cut at its edge. */
test('the list fits a 768 px pane', async ({ page }) => {
  await page.setViewportSize({ width: 768, height: 1024 });
  await boot(page);
  await tab(page, 'Messages').click();
  await send(page, 0);
  await page.getByRole('button', { name: "Show every node's messages" }).click();
  await expect(page.locator('.messages .row.message').first()).toBeVisible();
  const cut = await page.locator('.messages').evaluate((m) => {
    const edge = m.getBoundingClientRect().right;
    return [...m.querySelectorAll<HTMLElement>('.list-head .message, .row.message .message')]
      .filter((el) => el.getBoundingClientRect().right > edge + 0.5 || el.scrollWidth > el.clientWidth + 1)
      .map((el) => el.textContent);
  });
  expect(cut, 'the Message column cuts nothing').toEqual([]);
});

/** The body is drawn field by field on the header's scale; clicking a field
 *  selects it, which keeps its bytes marked in the hex, opened there, until
 *  it is clicked again; a slot lights the id it names, and a cells-table row
 *  lights its cell's bytes. */
test('a frame field is chosen and read in the bytes', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await logMessages(page);
  await send(page, 0);
  const own = (await logged(page)).find((e) => e.role === 'OwnData' && e.dst !== 0)!;
  await page.locator('.by-type [data-type="OwnData"] button').click();
  await page.locator(`.messages .row[data-seq="${own.seq}"]`).click();
  const d = (await page.evaluate((s) => window.sim!.selectMessage(s), own.seq)) as MessageDetail;
  const body = bodyFields(d.bytes, d.header.cells);
  await expect(page.getByRole('list', { name: "The body's fields" }).getByRole('listitem')).toHaveCount(body.length);

  const hex = page.locator('.frame details.hex');
  await expect(hex).not.toHaveAttribute('open');
  const rule = page.locator('#field-rule-0');
  await rule.click();
  await expect(rule).toHaveAttribute('aria-pressed', 'true');
  await expect(hex).toHaveAttribute('open');
  await expect(page.locator('.dump .byte.selected')).toHaveCount(16);
  // The dump scrolled itself, not the pane, to the field's first byte.
  const inDump = await page.locator('.dump .byte.selected').first().evaluate((b) => {
    const dump = b.closest('.dump') as HTMLElement;
    const line = b.parentElement!;
    return line.offsetTop >= dump.scrollTop && line.offsetTop + line.offsetHeight <= dump.scrollTop + dump.clientHeight;
  });
  expect(inDump, 'the selected bytes are in the dump’s view').toBe(true);
  // The pointer leaving keeps the choice; the field line reads it.
  await page.mouse.move(0, 0);
  await expect(page.locator('.field-line code[data-wire]')).toHaveText('rule_dict[0]');
  await expect(page.locator('.dump .byte.selected')).toHaveCount(16);
  // The slots naming rule 0 are lit with it.
  await expect(page.locator('.frame .box.lit[id^="field-rule-slot-"]')).toHaveCount(d.header.cells);
  await rule.click();
  await expect(rule).toHaveAttribute('aria-pressed', 'false');
  await expect(page.locator('.dump .byte.selected')).toHaveCount(0);

  // A cells-table row lights its cell's bytes and the two ids it names.
  await page.locator('.cells tr[data-cell="0"]').hover();
  await expect(page.locator('.dump .byte.lit')).toHaveCount(CELL_LEN + 32);
});

/** Nothing moves under the pointer: crossing the frame's boxes leaves every
 *  box where it was, whatever the field line reads. */
test('the frame holds still as the pointer crosses it', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await logMessages(page);
  await send(page, 0);
  const own = (await logged(page)).find((e) => e.role === 'OwnData' && e.dst !== 0)!;
  await page.locator('.by-type [data-type="OwnData"] button').click();
  await page.locator(`.messages .row[data-seq="${own.seq}"]`).click();
  // The grid's place in the pane's content, whatever the pane has scrolled.
  const top = () =>
    page.getByRole('list', { name: "The body's fields" }).evaluate((g) => {
      const pane = g.closest('.message-bottom')!;
      return g.getBoundingClientRect().top - pane.getBoundingClientRect().top + pane.scrollTop;
    });
  const at = await top();
  for (const id of ['magic', 'cluster', 'own-ack', 'rule-0', 'key-0', 'count-0']) {
    await page.locator(`#field-${id}`).hover();
    expect(await top(), `pointing at ${id} moves nothing`).toBe(at);
  }
});

/** The list holds still under the pointer: what arrives meanwhile is counted
 *  as newer, and leaving the list shows it. */
test('the list holds still under the pointer', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await send(page, 0);
  const list = page.locator('.messages .list');
  const newest = () => list.locator('.row.message').evaluateAll((els) => Math.max(...els.map((el) => Number((el as HTMLElement).dataset.seq))));
  await list.hover();
  const before = await newest();
  // Send without moving the pointer off the list.
  await sendButton(page).dispatchEvent('click');
  await expect(page.locator('.list-box .newer')).toContainText('newer');
  expect(await newest(), 'no row slid in under the pointer').toBe(before);
  await page.mouse.move(0, 0);
  await expect(page.locator('.list-box .newer')).toHaveCount(0);
  await expect.poll(newest).toBeGreaterThan(before);
});

/** Plain acks stay out of the list until asked for: the status counts them
 *  and puts them back in one press, and a pair lists them for its ladder. */
test('plain acks are hidden until asked for', async ({ page }) => {
  await boot(page);
  await tab(page, 'Messages').click();
  await logMessages(page);
  await send(page, 0);
  await page.getByRole('button', { name: "Show every node's messages" }).click();
  const events = await logged(page);
  const acks = events.filter(plain);
  expect(acks.length, 'a Send is acknowledged').toBeGreaterThan(0);
  await expect(status(page)).toContainText(`${acks.length} plain acks hidden`);
  const listed = () => page.locator('.messages .row.message').evaluateAll((els) => els.map((el) => Number((el as HTMLElement).dataset.seq)));
  await expect(page.locator('.messages .row.message').first()).toBeVisible();
  expect((await listed()).filter((seq) => acks.some((a) => a.seq === seq)), 'no plain ack is listed').toEqual([]);

  await status(page).getByRole('button', { name: 'Show them' }).click();
  await expect(status(page)).toContainText(`${events.length} messages`);
  await expect.poll(async () => (await listed()).filter((seq) => acks.some((a) => a.seq === seq)).length).toBeGreaterThan(0);
  await status(page).getByRole('button', { name: 'Hide plain acks' }).click();
  await expect(status(page)).toContainText(`${acks.length} plain acks hidden`);

  // A pair's ladder keeps its acks: each round trip shows both ways.
  const [ack, data] = acks
    .map((a) => [a, events.find((e) => e.role === 'OwnData' && e.src === a.dst && e.dst === a.src)] as const)
    .find(([, d]) => d !== undefined)!;
  if (data === undefined) throw new Error('an ack answers own data');
  await page.locator('.by-type [data-type="OwnData"] button').click();
  await page.locator(`.messages .row[data-seq="${data.seq}"]`).click();
  await page.getByRole('button', { name: `See only node ${data.src} ↔ node ${data.dst}` }).click();
  await page.getByRole('button', { name: 'Show every type' }).click();
  await expect(page.locator(`.messages .row[data-seq="${ack.seq}"]`)).toBeVisible();
  await expect(status(page).getByRole('button', { name: /plain acks/ })).toHaveCount(0);
});

/** A narrow pane gives the list five rows and the selected message the
 *  rest; a wide one keeps eight. Selecting changes neither. */
test('a narrow pane gives the message the room', async ({ page }) => {
  for (const [width, rows] of [
    [1100, 5],
    [1440, 8],
  ] as const) {
    await page.setViewportSize({ width, height: 900 });
    await boot(page);
    await tab(page, 'Messages').click();
    const list = page.locator('.messages .list');
    await expect.poll(async () => (await list.boundingBox())!.height, `${width} px`).toBe(rows * 24);
    await send(page, 0);
    await page.locator('.messages .row.message').first().click();
    await expect(page.locator('#message-title')).toBeVisible();
    expect((await list.boundingBox())!.height, `${width} px: selecting keeps the list`).toBe(rows * 24);
  }
});
