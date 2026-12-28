// The pipeline journey fuzzer's moves (`specs/pipeline-fuzz.spec.ts`): what an author does to one pipeline's steps in
// the editor, each through the GUI, and the model of what the editor must then hold. After every move the steps on
// screen must be the model's; after a save, the leader's copy must be too.
import { expect, type Page, type Locator } from '@playwright/test';
import type { Api, Leader } from '../fleet';
import { goto } from '../fleet';
import type { Rng } from '../fuzz';
import { pick } from '../pick';

/** Seeds a run takes when nothing asks for more. */
export const PIPELINE_SEEDS = 1;

export const PIPELINE = 'edited';
/** Pipelines arranged beside it for a Call step to inline. Each can be called once: a second call repeats its
 * step ids, which the leader refuses. */
export const CALLEES = ['callee-a', 'callee-b'];
export const ON = '?branch=work';
/** The sample the editor previews on, arranged beside the pipeline: for each `_raw` a condition can name, enough
 * records for the editor to suggest a bloom filter on `CLIENT` and to sort by it. */
export const SAMPLE = 'rows';
export const RAWS = ['1', '2', '3'];
export const SAMPLED = RAWS.flatMap((_raw) => Array.from({ length: 20 }, () => ({ _raw })));
const BLOOM_FILTERS = '__destination.bloomFilters';
const SORT_ORDER = '__destination.sortOrder';
/** Where a step describes `_raw`, a field every sampled record has. */
const DESCRIPTION = '__destination.columnDescriptions._raw';
/** The callee whose field is an array, which an Unroll step unrolls. */
export const ARRAY_CALLEE = 'callee-b';
const ARRAY = `${ARRAY_CALLEE}.at`;
/** The same callee's field that holds an address in each record. */
export const CLIENT = `${ARRAY_CALLEE}.client`;
/** The callee whose field a Rename takes. */
const RENAMED = CALLEES[0];
/** A lookup table arranged beside the pipeline, keyed by `_raw`. */
export const TABLE = {
  id: 'codes',
  type: 'inline',
  headers: ['key', 'value'],
  rows: [['1', 'one']],
};

export type StepModel =
  | { type: 'comment'; id: string; text: string }
  | { type: 'eval'; id: string; target: string; expr: string; disabled: boolean }
  | { type: 'drop'; id: string; condition: string; disabled: boolean }
  // Under a filter of its own, so a step after it still reads what it removes.
  | { type: 'remove'; id: string; filter: string; fields: string[]; disabled: boolean }
  | { type: 'call'; id: string; pipeline: string; disabled: boolean }
  | { type: 'if'; id: string; condition: string; then: StepModel[]; else: StepModel[] }
  | { type: 'code'; id: string; body: string; disabled: boolean }
  // From the field a Call of `RENAMED` makes, which no Unroll reads.
  | { type: 'rename'; id: string; from: string; to: string; disabled: boolean }
  // Keeping the parent's fields, so the steps after it still read them.
  | { type: 'unroll'; id: string; field: string; keep: boolean; disabled: boolean }
  // `_raw` looked up in `TABLE`, its value column written under `into`.
  | { type: 'lookup'; id: string; input: string; table: string; into: string; disabled: boolean }
  // `_raw` read as XML, under an object of its own. The sample's records are not XML, so each is unparsable.
  | { type: 'parser'; id: string; kind: 'xml'; into: string; disabled: boolean };
export type StepType = StepModel['type'];
export const TYPES: readonly StepType[] = [
  'comment',
  'eval',
  'drop',
  'remove',
  'call',
  'if',
  'code',
  'rename',
  'unroll',
  'lookup',
  'parser',
];
const LABELS: Record<StepType, string> = {
  comment: 'Comment',
  eval: 'Eval',
  drop: 'Drop',
  remove: 'Remove',
  call: 'Call',
  if: 'If',
  code: 'Code',
  rename: 'Rename',
  unroll: 'Unroll',
  lookup: 'Lookup',
  parser: 'Parser',
};

/** A branch of an if step, as the index of the step in its list and which of its two lists. */
type Hop = { at: number; branch: 'then' | 'else' };
/** One list of steps: the pipeline's own, or a branch's, by the hops that reach it. */
type List = { path: Hop[]; steps: StepModel[] };

export type Model = {
  /** What the editor holds. */
  editing: StepModel[];
  /** What the leader holds. */
  saved: StepModel[];
  /** Whether each step's card is open, by id, as the editor remembers it. An if card is always open. */
  open: Map<string, boolean>;
  /** The steps whose card a compile error opened: the editor keeps it open, whatever it remembers, until the card is
   * shown anew or shut. */
  erred: Set<string>;
  /** The messages each step's card showed after the last move, by id. */
  shown: Map<string, string[]>;
  /** The messages each step's card showed when it was last closed by hand, by id. */
  closedOn: Map<string, string[]>;
  /** The errors of the steps that the last save reported as not compiling. The editor shows them in place of the
   * preview's until the next save. */
  saveNamed: Map<string, string[]> | null;
  /** For values nothing has used yet. */
  made: number;
  /** A sample is chosen, so the editor previews the steps on it. */
  sampled: boolean;
  /** The step ◎ paused the records after, by id. */
  paused: string | null;
};

export type Journey = { page: Page; rng: Rng; leader: Leader; api: Api; model: Model };

export type Move = {
  name: string;
  /** How often it is drawn; 0 when it makes no sense. */
  weight: (m: Model) => number;
  /** Does it through the GUI and changes the model to match. Answers what it drew. */
  run: (j: Journey) => Promise<string>;
};

export function newModel(): Model {
  return {
    editing: [],
    saved: [],
    open: new Map(),
    erred: new Set(),
    shown: new Map(),
    closedOn: new Map(),
    saveNamed: null,
    made: 0,
    sampled: false,
    paused: null,
  };
}

const clone = (steps: StepModel[]): StepModel[] => structuredClone(steps);

function lists(steps: StepModel[], path: Hop[] = []): List[] {
  const out: List[] = [{ path, steps }];
  steps.forEach((s, at) => {
    if (s.type !== 'if') return;
    out.push(...lists(s.then, [...path, { at, branch: 'then' }]));
    out.push(...lists(s.else, [...path, { at, branch: 'else' }]));
  });
  return out;
}

/** Every step at any depth, with the list it is in and where. */
function placed(steps: StepModel[]): { list: List; at: number; step: StepModel }[] {
  return lists(steps).flatMap((list) => list.steps.map((step, at) => ({ list, at, step })));
}

const count = (steps: StepModel[]) => placed(steps).length;
const called = (steps: StepModel[]) =>
  placed(steps).flatMap(({ step }) => (step.type === 'call' ? [step.pipeline] : []));
const describe = (list: List, at: number) =>
  [...list.path.map((h) => `step ${h.at + 1}'s ${h.branch}`), `step ${at + 1}`].join(', ');

/** The list `path` reaches, in the editor. */
function listOn(page: Page, path: Hop[]): Locator {
  let list = page.locator('.step-list').first();
  for (const hop of path)
    list = slot(list, hop.at)
      .locator(':scope > .if-card > .branches > .branch')
      .nth(hop.branch === 'then' ? 0 : 1)
      .locator(':scope > .step-list');
  return list;
}
const slot = (list: Locator, at: number) => list.locator(':scope > .slot').nth(at);
const cardOn = (page: Page, list: List, at: number) =>
  slot(listOn(page, list.path), at).locator(':scope > [id^="step-"]');

/** Clicks a step's control: its own button where the head is wide enough to show it, or the same choice from the
 * More menu that takes the controls' place on a narrow one. */
async function control(
  j: Journey,
  card: Locator,
  label: 'Delete' | 'Move up' | 'Move down' | 'Disable',
) {
  const head = card.locator(':scope > .card-head');
  const own = head.locator(
    `:scope > .controls button${label === 'Disable' ? '.fold[aria-label$="this step"]' : `[aria-label="${label}"]`}`,
  );
  await head.hover({ position: { x: 4, y: 4 } });
  if (await own.isVisible()) {
    await own.click();
    return;
  }
  const more = head.locator(':scope > .controls > .more');
  await more.getByRole('button', { name: 'More actions' }).click();
  const pick = label === 'Disable' ? /^(Disable|Enable)$/ : new RegExp(`^${label}$`);
  await more.locator('button.pick', { hasText: pick }).click();
}

/** Opens a closed card, by the start of its head: on a narrow page the controls cover its middle. */
async function openCard(j: Journey, card: Locator, step: StepModel) {
  // Read from the card, since one a compile error opened is open whatever the model remembers.
  const expander = card.locator(':scope > .card-head > .expander');
  if (step.type === 'if' || (await expander.getAttribute('aria-expanded')) === 'true') return;
  await expander.click({ position: { x: 8, y: 8 } });
  j.model.open.set(step.id, true);
}

/** A condition on `_raw` that some of the sample's records meet, or none. */
const condition = (rng: Rng) => `_raw == "${rng.pick([...RAWS, '4'])}"`;

/** Fills a new or edited step's own value, the one its summary shows, and sets it in the model. */
async function fill(j: Journey, card: Locator, step: StepModel) {
  const n = j.model.made++;
  switch (step.type) {
    case 'comment':
      step.text = `note ${n}`;
      await card.locator('textarea').fill(step.text);
      break;
    case 'eval':
      if (!step.target) {
        step.target = j.rng.pick([`f${n}`, `f${n}: i64`]);
        await card.getByPlaceholder('target field').fill(step.target);
      }
      step.expr = String(n);
      await card.getByPlaceholder('expression').fill(step.expr);
      break;
    case 'drop':
      step.condition = condition(j.rng);
      await card.getByPlaceholder('e.g. status == 500').fill(step.condition);
      break;
    case 'remove':
      // Its fields are `pickFields`'s.
      return;
    case 'if':
      step.condition = condition(j.rng);
      await card
        .locator(':scope > .card-head .condition')
        .getByPlaceholder('condition, e.g. status >= 400')
        .fill(step.condition);
      break;
    case 'code':
      step.body = `let n = ${n};`;
      await card.getByRole('textbox', { name: 'body' }).fill(step.body);
      break;
    case 'rename':
      step.to = `g${n}`;
      await card.getByPlaceholder('to', { exact: true }).fill(step.to);
      break;
    case 'lookup':
      // The table's one value, written under an object of its own.
      step.into = `l${n}`;
      await card.getByRole('textbox', { name: 'write into' }).fill(step.into);
      await card.getByRole('checkbox', { name: 'value', exact: true }).check();
      break;
    case 'parser': {
      step.into = `x${n}`;
      const box = card.getByRole('textbox', { name: 'write into' });
      // Advanced is open where it holds something set.
      if (!(await box.isVisible())) await card.getByRole('button', { name: /^Advanced/ }).click();
      await box.fill(step.into);
      break;
    }
    case 'call':
    case 'unroll':
      return;
  }
  // Done typing, as a person is, which closes what the field suggests.
  await j.page.keyboard.press('Escape');
}

/** Removes or keeps fields of a Remove step as an author does: a tick, Remove all or Keep all over a search, or closing
 * and opening an object. The list is the record the engine says the step starts with, as a tree whose ticks are named
 * by each field's path, read from the screen; the model keeps the fields in its order. It removes only what the source
 * gives: an Eval's field can move after the step, or go, and a Remove of a name nothing holds does not compile. */
async function pickFields(j: Journey, card: Locator, step: StepModel & { type: 'remove' }) {
  const list = card.getByRole('group', { name: 'Fields' });
  await expect(list.getByRole('checkbox', { name: '_raw', exact: true })).toBeVisible();
  const rows = await list.getByRole('checkbox').evaluateAll((els) =>
    els.map((e) => ({
      path: e.getAttribute('aria-label') ?? '',
      locked: (e as HTMLInputElement).disabled,
    })),
  );
  const paths = rows.map((r) => r.path);
  const given = paths.filter((f) => !/^[fglx]\d+(\.|$)/.test(f));
  const under = (f: string, a: string) => f.startsWith(`${a}.`);
  // A removed object takes what is under it, so a name under one leaves the list.
  const settle = (names: Set<string>) =>
    paths.filter((f) => names.has(f) && ![...names].some((a) => under(f, a)));
  const find = card.getByRole('searchbox', { name: 'Find a field' });
  switch (j.rng.below(4)) {
    case 0: {
      const free = rows.filter(
        (r) => !r.locked && (given.includes(r.path) || step.fields.includes(r.path)),
      );
      const f = j.rng.pick(free).path;
      await list.getByRole('checkbox', { name: f, exact: true }).click();
      const now = new Set(step.fields);
      if (now.has(f)) now.delete(f);
      else now.add(f);
      step.fields = settle(now);
      break;
    }
    case 1: {
      // Closing an object hides what is under it, and opening it shows it again.
      const objects = paths.filter((p) => paths.some((f) => under(f, p)));
      if (!objects.length) break;
      const o = j.rng.pick(objects);
      const child = paths.find((f) => under(f, o))!;
      await list.getByRole('button', { name: `Close ${o}`, exact: true }).click();
      await expect(list.getByRole('checkbox', { name: child, exact: true })).toBeHidden();
      await list.getByRole('button', { name: `Open ${o}`, exact: true }).click();
      await expect(list.getByRole('checkbox', { name: child, exact: true })).toBeVisible();
      break;
    }
    default: {
      const remove = j.rng.chance(2);
      // Remove all is drawn over a search that finds only what the source gives.
      const q = remove || j.rng.chance(2) ? j.rng.pick(given) : '';
      await find.fill(q);
      const matches = paths.filter((f) => f.toLowerCase().includes(q.toLowerCase()));
      const now = new Set(step.fields);
      // A field inside a removed object is kept again only by keeping the object.
      const keepable = matches.filter((f) => ![...now].some((a) => under(f, a)));
      if (remove || keepable.length) {
        await card
          .getByRole('button', { name: new RegExp(`^${remove ? 'Remove' : 'Keep'} all`) })
          .click();
        for (const f of remove ? matches : keepable) {
          if (remove) now.add(f);
          else for (const g of [...now]) if (g === f || under(g, f)) now.delete(g);
        }
        step.fields = settle(now);
      }
      await find.fill('');
    }
  }
}

const add: Move = {
  name: 'add',
  weight: (m) => (count(m.editing) >= 14 ? 0 : count(m.editing) < 4 ? 6 : 3),
  run: async (j) => {
    const { page, rng, model } = j;
    const free = CALLEES.filter((c) => !called(model.editing).includes(c));
    const list = rng.pick(lists(model.editing).filter((l) => l.path.length < 3));
    const at = rng.below(list.steps.length + 1);
    const type = rng.pick(TYPES.filter((t) => t !== 'call' || free.length > 0));
    const on = listOn(page, list.path);
    if (at === list.steps.length) await on.locator(':scope > .add-row button').click();
    else await slot(on, at).locator(':scope > .insert button').click();
    await page
      .getByRole('dialog', { name: 'add step' })
      .getByRole('button', { name: LABELS[type], exact: true })
      .click();
    const card = cardOn(page, { path: list.path, steps: [] }, at);
    const id = (await card.getAttribute('id'))!.slice('step-'.length);
    let step: StepModel;
    switch (type) {
      case 'comment':
        step = { type, id, text: '' };
        break;
      case 'eval':
        step = { type, id, target: '', expr: '', disabled: false };
        break;
      case 'drop':
        step = { type, id, condition: 'false', disabled: false };
        break;
      case 'remove':
        step = { type, id, filter: condition(rng), fields: [], disabled: false };
        await card.getByPlaceholder('true').fill(step.filter);
        await page.keyboard.press('Escape');
        break;
      case 'call':
        step = { type, id, pipeline: rng.pick(free), disabled: false };
        await pick(card.getByRole('combobox'), step.pipeline);
        break;
      case 'if':
        step = { type, id, condition: 'true', then: [], else: [] };
        break;
      case 'code':
        step = { type, id, body: '', disabled: false };
        break;
      case 'rename':
        step = { type, id, from: RENAMED, to: '', disabled: false };
        await card.getByPlaceholder('from', { exact: true }).fill(step.from);
        break;
      case 'unroll':
        step = { type, id, field: ARRAY, keep: true, disabled: false };
        await card.getByRole('textbox', { name: 'array field to unroll' }).fill(step.field);
        await card
          .getByRole('switch', { name: "keep the parent record's fields on every element" })
          .click();
        break;
      case 'lookup':
        step = { type, id, input: '_raw', table: TABLE.id, into: '', disabled: false };
        await card.getByRole('textbox', { name: 'input field' }).fill(step.input);
        await pick(card.getByRole('combobox', { name: 'lookup table' }), step.table);
        await pick(card.getByRole('combobox', { name: 'key / match column' }), 'key');
        break;
      case 'parser':
        step = { type, id, kind: 'xml', into: '', disabled: false };
        await card.getByRole('combobox', { name: 'format' }).selectOption('xml');
        break;
    }
    list.steps.splice(at, 0, step);
    // A step just added opens to be filled in.
    model.open.set(id, true);
    await fill(j, card, step);
    return `add ${type} ${id} at ${describe(list, at)}`;
  },
};

const remove: Move = {
  name: 'delete',
  weight: (m) => (count(m.editing) ? 3 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(placed(model.editing));
    await control(j, cardOn(page, list, at), 'Delete');
    list.steps.splice(at, 1);
    keepPause(model);
    return `delete ${step.type} ${step.id}, ${describe(list, at)}${step.type === 'if' ? ` with ${count(step.then) + count(step.else)} inside` : ''}`;
  },
};

/** The steps an `if` holds, itself among them. */
const within = (step: StepModel): StepModel[] =>
  step.type === 'if' ? [step, ...flat(step.then), ...flat(step.else)] : [step];

/** Moves `step` to `index` of `to`, as `index` counts before it leaves its place. */
function relocate(model: Model, step: StepModel, to: StepModel[], index: number) {
  const from = lists(model.editing).find((l) => l.steps.includes(step))!.steps;
  const at = from.indexOf(step);
  from.splice(at, 1);
  to.splice(from === to && at < index ? index - 1 : index, 0, step);
  if (from === to) return;
  // A step moved to another list gets a new card. It is open if an error still on screen names the step.
  for (const { id } of within(step)) {
    model.closedOn.delete(id);
    if (model.shown.has(id)) model.erred.add(id);
    else model.erred.delete(id);
  }
}

/** Where ↑ (-1) or ↓ (1) takes the step at `at` of `list`, as an outline: into an if it meets, through its then and
 * else, and out past the if at either end. Null at the pipeline's first or last place. */
function aside(
  steps: StepModel[],
  list: List,
  at: number,
  by: -1 | 1,
): { to: StepModel[]; index: number } | null {
  const next = list.steps[at + by];
  if (next?.type === 'if')
    return by === 1 ? { to: next.then, index: 0 } : { to: next.else, index: next.else.length };
  if (next) return { to: list.steps, index: by === 1 ? at + 2 : at - 1 };
  const hop = list.path[list.path.length - 1];
  if (!hop) return null;
  const outer = lists(steps).find(
    (l) =>
      l.path.length === list.path.length - 1 &&
      l.path.every((h, k) => h.at === list.path[k].at && h.branch === list.path[k].branch),
  )!;
  const owner = outer.steps[hop.at] as StepModel & { type: 'if' };
  if (by === 1 && hop.branch === 'then') return { to: owner.else, index: 0 };
  if (by === -1 && hop.branch === 'else') return { to: owner.then, index: owner.then.length };
  return { to: outer.steps, index: by === 1 ? hop.at + 1 : hop.at };
}

function mover(name: 'move-up' | 'move-down', label: 'Move up' | 'Move down', by: -1 | 1): Move {
  return {
    name,
    weight: (m) => (count(m.editing) > 1 ? 2 : 0),
    run: async (j) => {
      const { page, rng, model } = j;
      const { list, at, step } = rng.pick(placed(model.editing));
      await control(j, cardOn(page, list, at), label);
      // At the pipeline's first or last place it stays where it is.
      const where = aside(model.editing, list, at, by);
      if (where) relocate(model, step, where.to, where.index);
      return `${label.toLowerCase()} ${step.type} ${step.id}, ${describe(list, at)}`;
    },
  };
}

/** A step held on its badge until it is picked up, then dragged to any gap of any list but its own branches and
 * dropped. */
const drag: Move = {
  name: 'drag',
  weight: (m) => (count(m.editing) > 1 ? 3 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(placed(model.editing));
    const inside = within(step);
    const target = rng.pick(
      lists(model.editing).filter(
        (l) =>
          l.path.length < 3 &&
          !inside.some((s) => s.type === 'if' && (s.then === l.steps || s.else === l.steps)),
      ),
    );
    const index = rng.below(target.steps.length + 1);
    const badge = cardOn(page, list, at).locator(':scope > .card-head .type-badge');
    await badge.scrollIntoViewIfNeeded();
    const from = (await badge.boundingBox())!;
    await page.mouse.move(from.x + from.width / 2, from.y + from.height / 2);
    await page.mouse.down();
    await expect(page.locator('.carried-chip').first()).toBeVisible();
    // Over the top edge of the step the gap is before, or the + step row at the end.
    const on = listOn(page, target.path);
    const gap =
      index >= target.steps.length
        ? on.locator(':scope > .add-row')
        : target.steps[index] === step
          ? // The dragged step's card is lifted out, and its empty slot stands where it was.
            slot(on, index)
          : slot(on, index).locator(':scope > [id^="step-"]');
    // Brought into sight at once: a smooth scroll still under way would move the gap from under the pointer.
    await gap.evaluate((el) => el.scrollIntoView({ block: 'center', behavior: 'instant' }));
    // Over it again until it holds still: the gap that opens under the pointer can move the rest of the list.
    let aimed: string | undefined;
    for (let tries = 0; ; tries++) {
      if (tries === 10) throw new Error('the gap never held still');
      const box = (await gap.boundingBox())!;
      const y = index < target.steps.length ? box.y + 3 : box.y + box.height / 2;
      if (aimed === `${box.x},${y}`) break;
      aimed = `${box.x},${y}`;
      await page.mouse.move(box.x + 12, y);
      await page.evaluate(
        () => new Promise((done) => requestAnimationFrame(() => requestAnimationFrame(done))),
      );
    }
    await page.mouse.up();
    relocate(model, step, target.steps, index);
    return `drag ${step.type} ${step.id}, ${describe(list, at)}, to ${describe(target, index)}`;
  },
};

const disable: Move = {
  name: 'disable',
  weight: (m) => (placed(m.editing).some(({ step }) => 'disabled' in step) ? 2 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(
      placed(model.editing).filter(({ step }) => 'disabled' in step),
    );
    await control(j, cardOn(page, list, at), 'Disable');
    if ('disabled' in step) step.disabled = !step.disabled;
    return `${'disabled' in step && step.disabled ? 'disable' : 'enable'} ${step.type} ${step.id}`;
  },
};

const runs = (step: StepModel) => !('disabled' in step && step.disabled);

/** Whether the step writes a list of columns the editor suggested: `list`, or either. */
const writesColumns = (step: StepModel, list?: string) =>
  step.type === 'eval' && (list ? [list] : [BLOOM_FILTERS, SORT_ORDER]).includes(step.target);

const makesClient = (step: StepModel) => step.type === 'call' && step.pipeline === ARRAY_CALLEE;

/** Whether the editor suggests `CLIENT` for `list`: its preview compiles, a Call at the top makes the field, no step
 * that runs sets the list, and the records of at least `raws` of the `_raw`s keep the field through every step that
 * runs. */
function suggests(m: Model, list: string, raws: number): boolean {
  if (!m.sampled || brokenStep(m)) return false;
  const running = flat(m.editing).filter(runs);
  const taken = running.map((s) =>
    s.type === 'drop' ? s.condition : s.type === 'remove' ? s.filter : '',
  );
  if (!running.some((s) => m.editing.includes(s) && makesClient(s))) return false;
  return (
    !running.some((s) => writesColumns(s, list)) &&
    RAWS.filter((r) => !taken.includes(`_raw == "${r}"`)).length >= raws
  );
}

/** Notes the step that Add wrote, which sets `list` to `CLIENT`, and gives its id. It is always a step of its own after
 * the others, whichever of them are open. */
async function noteAdded({ page, model }: Journey, list: string): Promise<string> {
  const card = cardOn(page, { path: [], steps: [] }, model.editing.length);
  const id = (await card.getAttribute('id'))!.slice('step-'.length);
  const expr = JSON.stringify([CLIENT]);
  model.editing.push({ type: 'eval', id, target: list, expr, disabled: false });
  model.open.set(id, true);
  return id;
}

/** The suggestion under the steps that says `text`. */
const offer = (page: Page, text: string) =>
  page.getByRole('status').locator('.recommended-note').filter({ hasText: text });

const addFilters: Move = {
  name: 'add-filters',
  // High, because few pipelines offer this move.
  weight: (m) => (suggests(m, BLOOM_FILTERS, 1) ? 10 : 0),
  run: async (j) => {
    await offer(j.page, 'Add bloom filters')
      .getByRole('button', { name: 'Add', exact: true })
      .click();
    return `add the suggested bloom filters in ${await noteAdded(j, BLOOM_FILTERS)}`;
  },
};

const addSortOrder: Move = {
  name: 'add-sort-order',
  // One `_raw` alone gives every record the same `CLIENT`, which sorts nothing. The weight is high because few
  // pipelines offer this move.
  weight: (m) => (suggests(m, SORT_ORDER, 2) ? 10 : 0),
  run: async (j) => {
    const suggestion = offer(j.page, 'Sort the table');
    await suggestion.getByLabel('sort by').click();
    await j.page.getByRole('option', { name: CLIENT, exact: true }).click();
    await suggestion.getByRole('button', { name: 'Add', exact: true }).click();
    return `add the suggested sort order in ${await noteAdded(j, SORT_ORDER)}`;
  },
};

const describes = (step: StepModel) => step.type === 'eval' && step.target === DESCRIPTION;

/** The step whose description of `_raw` the pipeline keeps: the last that runs. */
const describer = (m: Model) => flat(m.editing).findLast((s) => runs(s) && describes(s));

const describeField: Move = {
  name: 'describe-field',
  // A description that a step at the top gives can be changed beside its field. Record 0 shows it if no step
  // drops the record or takes the field away.
  weight: (m) => {
    const step = describer(m);
    const kept = !flat(m.editing).some(
      (s) =>
        runs(s) &&
        ((s.type === 'remove' && s.fields.includes('_raw')) ||
          (s.type === 'drop' && s.condition === `_raw == "${RAWS[0]}"`)),
    );
    return m.sampled && !brokenStep(m) && kept && (!step || m.editing.includes(step)) ? 2 : 0;
  },
  run: async (j) => {
    const { page, rng, model } = j;
    const step = describer(model);
    const text = step && rng.chance(3) ? '' : `about ${model.made++}`;
    // The editor opens the first record that failed, or else record 0, and draws only the rows near the screen.
    await page.getByRole('table').evaluate((table) => table.scrollIntoView());
    const expander = page.getByRole('button', { name: 'row 0', exact: true });
    if ((await expander.getAttribute('aria-expanded')) !== 'true') await expander.click();
    // The record shows what the last preview found.
    const record = page.getByRole('row', { name: 'record 0' });
    const shown = step?.type === 'eval' ? JSON.parse(step.expr) : 'describe _raw';
    await record.getByRole('button', { name: shown, exact: true }).click();
    const box = record.getByRole('textbox', { name: 'description of _raw', exact: true });
    await box.fill(text);
    await box.press('Enter');
    if (step?.type === 'eval' && text) step.expr = JSON.stringify(text);
    else if (step) {
      model.editing.splice(model.editing.indexOf(step), 1);
      keepPause(model);
    } else {
      const card = cardOn(page, { path: [], steps: [] }, model.editing.length);
      const id = (await card.getAttribute('id'))!.slice('step-'.length);
      const expr = JSON.stringify(text);
      model.editing.push({ type: 'eval', id, target: DESCRIPTION, expr, disabled: false });
    }
    return text ? `describe _raw as ${text}` : 'take the description of _raw away';
  },
};

/** The steps that `fill` edits. Call, Remove and Unroll steps keep what they were added with, and so do the steps that
 * write suggested columns or a description. */
const edited = (step: StepModel) =>
  !['call', 'remove', 'unroll'].includes(step.type) && !writesColumns(step) && !describes(step);

const edit: Move = {
  name: 'edit',
  weight: (m) => (placed(m.editing).some(({ step }) => edited(step)) ? 3 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(placed(model.editing).filter(({ step }) => edited(step)));
    const card = cardOn(page, list, at);
    await openCard(j, card, step);
    await fill(j, card, step);
    return `edit ${step.type} ${step.id}, ${describe(list, at)}`;
  },
};

/** The Remove steps whose list shows the fields before them: no step before them fails to compile. */
const listed = (m: Model) => {
  const broken = brokenStep(m);
  return placed(m.editing).filter(
    ({ step }) =>
      step.type === 'remove' && !(broken && ranBy(m.editing, step.id, false)!.has(broken)),
  );
};

const fields: Move = {
  name: 'remove-fields',
  weight: (m) => (listed(m).length ? 3 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(listed(model));
    if (step.type !== 'remove') throw new Error('drawn from the Remove steps');
    const card = cardOn(page, list, at);
    await openCard(j, card, step);
    await pickFields(j, card, step);
    return `remove ${step.fields.join(', ') || 'nothing'} in ${step.id}, ${describe(list, at)}`;
  },
};

const fold: Move = {
  name: 'fold',
  weight: (m) => (placed(m.editing).some(({ step }) => step.type !== 'if') ? 1 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(
      placed(model.editing).filter(({ step }) => step.type !== 'if'),
    );
    const expander = cardOn(page, list, at).locator(':scope > .card-head > .expander');
    const open = (await expander.getAttribute('aria-expanded')) !== 'true';
    await expander.click({ position: { x: 8, y: 8 } });
    model.open.set(step.id, open);
    model.erred.delete(step.id);
    model.closedOn.set(step.id, model.shown.get(step.id) ?? []);
    return `${model.open.get(step.id) ? 'open' : 'close'} ${step.type} ${step.id}`;
  },
};

const dirty = (m: Model) => JSON.stringify(m.editing) !== JSON.stringify(m.saved);

const save: Move = {
  name: 'save',
  weight: (m) => (dirty(m) ? 3 : 0),
  run: async (j) => {
    const { page, model } = j;
    // The leader names the steps whose errors the last save did not have, telling errors apart by message alone.
    const before = new Set([...stepErrors({ ...model, editing: model.saved }).values()].flat());
    const named = new Map<string, string[]>();
    for (const [id, messages] of stepErrors(model)) {
      const found = messages.filter((m) => !before.has(m));
      if (found.length) named.set(id, found);
    }
    const broken = [...named.keys()][0] ?? null;
    await page.getByRole('button', { name: 'Save', exact: true }).click();
    if (broken) {
      // The save lands, and the leader names what does not compile.
      const alert = page.getByRole('alert');
      await expect(alert).toBeVisible();
      await alert.locator('..').getByRole('button', { name: 'Dismiss' }).click();
    }
    await expect(page.getByText('Saved.')).toBeVisible();
    model.saved = clone(model.editing);
    // The preview's errors show again until the save is answered.
    model.saveNamed = null;
    noteErrors(model);
    model.saveNamed = broken ? named : null;
    // The editor jumps to the first step the save named, opening its card as if by hand, and remembers it open.
    if (broken) model.open.set(broken, true);
    await expect.poll(() => savedSteps(j.api)).toEqual(model.saved);
    return broken ? `save, which names ${broken}, which does not compile` : 'save';
  },
};

const discard: Move = {
  name: 'discard',
  weight: (m) => (dirty(m) ? 1 : 0),
  run: async (j) => {
    const { page, model } = j;
    // The steps put back are new to the editor, so the pause goes with the ones discarded, and each card opens as
    // remembered, or open where an error showing as it mounts names its id, which the errors from before still do.
    model.erred = new Set(model.shown.keys());
    model.closedOn.clear();
    await page.getByRole('button', { name: 'Discard', exact: true }).click();
    model.editing = clone(model.saved);
    model.paused = null;
    return 'discard';
  },
};

const reload: Move = {
  name: 'reload',
  weight: () => 1,
  run: async (j) => {
    await j.page.reload();
    // Unsaved edits are held for the tab's life (`edits.ts`), which a reload ends. The sample is remembered in the
    // browser, and the editor opens on it again.
    j.model.editing = clone(j.model.saved);
    j.model.paused = null;
    j.model.erred.clear();
    j.model.shown = new Map();
    j.model.closedOn.clear();
    j.model.saveNamed = null;
    return 'reload';
  },
};

const leaveAndReturn: Move = {
  name: 'leave-and-return',
  weight: () => 1,
  run: async (j) => {
    const { page } = j;
    await page.getByRole('link', { name: 'Pipelines' }).first().click();
    await page.getByRole('link', { name: PIPELINE, exact: true }).click();
    // The editor mounts anew, on the sample it last ran over, and its pause was its own.
    j.model.paused = null;
    j.model.erred.clear();
    j.model.shown = new Map();
    j.model.closedOn.clear();
    j.model.saveNamed = null;
    return 'leave the editor and come back';
  },
};

/** Every step in the order the editor numbers them: each if before its then and its else. */
function flat(steps: StepModel[]): StepModel[] {
  return steps.flatMap((s) => (s.type === 'if' ? [s, ...flat(s.then), ...flat(s.else)] : [s]));
}

/** A pause outlives its step only as the same step: deleted, or put back by a discard, it goes. */
function keepPause(m: Model) {
  if (m.paused && !flat(m.editing).some((s) => s.id === m.paused)) m.paused = null;
}

const chooseSample: Move = {
  name: 'choose-sample',
  weight: (m) => (m.sampled ? 0 : 2),
  run: async (j) => {
    const { page } = j;
    await page.getByRole('button', { name: 'Choose a sample' }).click();
    await page
      .getByRole('listbox', { name: 'Samples' })
      .getByRole('option', { name: new RegExp(`^${SAMPLE}\\b`) })
      .click();
    j.model.sampled = true;
    return `choose the sample ${SAMPLE}`;
  },
};

const pause: Move = {
  name: 'pause',
  weight: (m) => (m.sampled && m.editing.length ? 3 : 0),
  run: async (j) => {
    const { page, rng, model } = j;
    const { list, at, step } = rng.pick(placed(model.editing));
    const head = cardOn(page, list, at).locator(':scope > .card-head');
    await head.hover({ position: { x: 4, y: 4 } });
    const paused = pausedAt(model) === step.id;
    await head
      .locator(':scope > .controls')
      .getByRole('button', {
        name: paused ? 'Show the whole pipeline' : 'Pause the records after this step',
      })
      .click();
    model.paused = paused ? null : step.id;
    return `${paused ? 'unpause' : 'pause after'} ${step.type} ${step.id}, ${describe(list, at)}`;
  },
};

/** Every move. */
export const MOVES: readonly Move[] = [
  add,
  remove,
  mover('move-up', 'Move up', -1),
  mover('move-down', 'Move down', 1),
  drag,
  disable,
  addFilters,
  addSortOrder,
  describeField,
  edit,
  fields,
  fold,
  save,
  discard,
  reload,
  leaveAndReturn,
  chooseSample,
  pause,
];

export function nextMove(rng: Rng, model: Model): Move {
  const offered = MOVES.flatMap((m) => Array<Move>(m.weight(model)).fill(m));
  return rng.pick(offered);
}

/** Opens the pipeline in the editor. */
export async function open(page: Page, leader: Leader) {
  await goto(page, leader, `#/build/pipelines/${PIPELINE}`);
  await expect(page.getByRole('button', { name: 'Add step' }).first()).toBeVisible();
}

/** The steps as the leader's API holds them, in the model's shape. */
export async function savedSteps(api: Api): Promise<StepModel[]> {
  type Dto = {
    type: StepType;
    id: string;
    text?: string;
    condition?: string;
    filter?: string;
    fields?: string[];
    pipeline?: string;
    disabled?: boolean;
    assignments?: { target: string; expr: string }[];
    then?: Dto[];
    else?: Dto[];
    body?: string;
    pairs?: { from: string; to: string }[];
    field?: string;
    keepParentFields?: boolean;
    input?: string;
    table?: string;
    into?: string;
    kind?: { type: 'xml' };
  };
  const of = (d: Dto): StepModel => {
    switch (d.type) {
      case 'comment':
        return { type: 'comment', id: d.id, text: d.text! };
      case 'eval':
        return {
          type: 'eval',
          id: d.id,
          target: d.assignments![0].target,
          expr: d.assignments![0].expr,
          disabled: d.disabled!,
        };
      case 'drop':
        return { type: 'drop', id: d.id, condition: d.condition!, disabled: d.disabled! };
      case 'remove':
        return {
          type: 'remove',
          id: d.id,
          filter: d.filter!,
          fields: d.fields!,
          disabled: d.disabled!,
        };
      case 'call':
        return { type: 'call', id: d.id, pipeline: d.pipeline!, disabled: d.disabled! };
      case 'if':
        return {
          type: 'if',
          id: d.id,
          condition: d.condition!,
          then: d.then!.map(of),
          else: d.else!.map(of),
        };
      case 'code':
        return { type: 'code', id: d.id, body: d.body!, disabled: d.disabled! };
      case 'rename':
        return {
          type: 'rename',
          id: d.id,
          from: d.pairs![0].from,
          to: d.pairs![0].to,
          disabled: d.disabled!,
        };
      case 'unroll':
        return {
          type: 'unroll',
          id: d.id,
          field: d.field!,
          keep: d.keepParentFields!,
          disabled: d.disabled!,
        };
      case 'lookup':
        return {
          type: 'lookup',
          id: d.id,
          input: d.input!,
          table: d.table!,
          into: d.into!,
          disabled: d.disabled!,
        };
      case 'parser':
        return {
          type: 'parser',
          id: d.id,
          kind: d.kind!.type,
          into: d.into!,
          disabled: d.disabled!,
        };
    }
  };
  const res = await api.get(`/api/areas/shared/pipelines/${PIPELINE}${ON}`);
  return (res.pipeline.steps as Dto[]).map(of);
}

/** What a card shows of a step, as the model expects it and the screen is read. */
export type Shown =
  | { type: 'if'; id: string; condition: string; paused: boolean; then: Shown[]; else: Shown[] }
  | {
      type: string;
      id: string;
      summary: string;
      disabled: boolean;
      open: boolean;
      paused: boolean;
    };

/** The steps that have run by the time the records reach step `id`, by id, as the editor's `stepsRun` counts them:
 * those before it in each list that leads to it, and the ifs holding it; `including`, it too, with all of an if's
 * steps. Null where no step is `id`. */
function ranBy(steps: StepModel[], id: string, including: boolean): Set<string> | null {
  const ran = new Set<string>();
  for (const s of steps) {
    if (s.id === id) {
      if (including) for (const t of flat([s])) ran.add(t.id);
      return ran;
    }
    ran.add(s.id);
    if (s.type === 'if') {
      const inner = ranBy(s.then, id, including) ?? ranBy(s.else, id, including);
      if (inner) return new Set([...ran, ...inner]);
      for (const t of flat([...s.then, ...s.else])) ran.add(t.id);
    }
  }
  return null;
}

/** The steps that do not compile, by id, in the editor's order, each with the messages the leader gives it, as far
 * as they tell one error from another:
 * - a Remove or a Rename that names a field nothing before it makes, and no Call in the same if makes, one message
 *   for each field. The fields it can name are `_raw` and those a Call before it makes, unless a Rename at the top
 *   has taken them since (one inside an if clears them on its rows and keeps them); the model counts none of an
 *   Eval's, a Rename's or a Lookup's, because `pickFields` never names one. A Rename's target then has no type, a
 *   message of its own;
 * - an Unroll inside an if, which compiles only at the top, or one whose array no Call has made since the last Unroll
 *   of it at the top, which leaves an element there;
 * - each step that writes suggested columns, once every other step compiles, where no Call makes the field it
 *   names. */
function stepErrors(model: Model): Map<string, string[]> {
  const all = flat(model.editing);
  const top = new Set(model.editing.map((s) => s.id));
  const broken = new Map<string, string[]>();
  for (const s of all) {
    if (!(s.type === 'remove' || s.type === 'unroll' || s.type === 'rename') || s.disabled)
      continue;
    const ran = ranBy(model.editing, s.id, false)!;
    const before = all.filter((c) => 'disabled' in c && !c.disabled && ran.has(c.id));
    if (s.type === 'unroll') {
      const last = before.findLast(
        (c) =>
          (c.type === 'call' && c.pipeline === ARRAY_CALLEE) ||
          // An Unroll that did not compile binds nothing.
          (c.type === 'unroll' && top.has(c.id) && !broken.has(c.id)),
      );
      if (!top.has(s.id)) broken.set(s.id, ['an unroll inside an if']);
      // Not the leader's text: a key that changes with the inputs the leader's message changes with.
      else if (last?.type !== 'call')
        broken.set(s.id, [`unroll ${s.field} after ${last?.type ?? 'nothing'}`]);
      continue;
    }
    // An if declares every name a step in it writes ahead of it, so a step inside reads one null before it is
    // written there.
    const construct = model.editing.find((t) => t.type === 'if' && flat([t]).includes(s));
    const ahead = flat(construct ? [construct] : []);
    const made = (f: string) => {
      const root = f.split('.')[0];
      if (ahead.some((c) => c.type === 'call' && !c.disabled && c.pipeline === root)) return true;
      const last = before.findLast(
        (c) =>
          (c.type === 'call' && c.pipeline === root) ||
          (c.type === 'rename' && c.from === root && top.has(c.id)),
      );
      return f === '_raw' || last?.type === 'call';
    };
    if (s.type === 'rename') {
      if (!made(s.from)) broken.set(s.id, [`${s.from} is not a field`, `${s.to} has no type`]);
    } else {
      const unmade = s.fields.filter((f) => !made(f));
      if (unmade.length)
        broken.set(
          s.id,
          unmade.map((f) => `${f} is not a field`),
        );
    }
  }
  const running = all.filter(runs);
  if (!broken.size && !running.some(makesClient))
    for (const s of running.filter((s) => writesColumns(s)))
      broken.set(s.id, [`${CLIENT} is not a field`]);
  return broken;
}

/** The id of the first step, in the editor's order, that does not compile. */
const brokenStep = (model: Model): string | null => [...stepErrors(model).keys()][0] ?? null;

/** Records the cards that errors open after a move: those of the steps with a message that their cards did not show
 * when they were last closed by hand. The errors a save reported stand in for the preview's. */
export function noteErrors(model: Model) {
  const shown = model.saveNamed ?? stepErrors(model);
  for (const [id, messages] of shown) {
    if (messages.some((m) => !model.closedOn.get(id)?.includes(m))) model.erred.add(id);
  }
  model.shown = shown;
}

/** The step the records are paused after: the one ◎ chose, unless a step that does not compile runs by then, and
 * then the last step that runs before it ('' for the records as they arrived). Null for no pause. */
export function pausedAt(model: Model): string | null {
  const broken = brokenStep(model);
  const chosen = model.paused && ranBy(model.editing, model.paused, true);
  if (model.paused && chosen && !(broken && chosen.has(broken))) return model.paused;
  if (!broken) return null;
  const ran = ranBy(model.editing, broken, false)!;
  const all = flat(model.editing);
  const before = all.slice(
    0,
    all.findIndex((s) => s.id === broken),
  );
  return before.filter((s) => ran.has(s.id)).pop()?.id ?? '';
}

export function expected(model: Model, steps = model.editing): Shown[] {
  const at = pausedAt(model);
  return steps.map((s): Shown => {
    const paused = at === s.id;
    if (s.type === 'if')
      return {
        type: 'if',
        id: s.id,
        condition: s.condition,
        paused,
        then: expected(model, s.then),
        else: expected(model, s.else),
      };
    const summary = {
      comment: () => ('text' in s && s.text) || '(empty comment)',
      eval: () => ('target' in s ? `${s.target || '…'} = ${s.expr || '…'}` : ''),
      drop: () => ('condition' in s ? `drop where ${s.condition || '…'}` : ''),
      remove: () =>
        'fields' in s
          ? `${['', 'true'].includes(s.filter.trim()) ? '' : `when ${s.filter.trim()}: `}${
              s.fields.length
                ? `${s.fields.length} ${s.fields.length === 1 ? 'name' : 'names'}: ${s.fields.join(', ')}`
                : '(no names)'
            }`
          : '',
      call: () => ('pipeline' in s ? s.pipeline : ''),
      code: () =>
        'body' in s ? `${s.body.split('\n').filter((l) => l.trim()).length} line(s) of code` : '',
      rename: () => ('to' in s ? `${s.from} → ${s.to || '…'}` : ''),
      unroll: () => ('keep' in s ? `${s.field}${s.keep ? ' (keeps parent fields)' : ''}` : ''),
      lookup: () => ('table' in s ? `${s.table}  ${s.input} → ${s.into}.value` : ''),
      parser: () => ('kind' in s ? `_raw as XML into ${s.into}` : ''),
    }[s.type]();
    return {
      type: LABELS[s.type],
      id: s.id,
      summary,
      disabled: 'disabled' in s && s.disabled,
      open: model.erred.has(s.id) || !!model.open.get(s.id),
      paused,
    };
  });
}

/** What the Paused chip says, as the model expects it: the step's place in the editor's numbering and its type. */
export function expectedPause(model: Model): string | null {
  const step = pausedAt(model);
  if (!model.sampled || step === null) return null;
  if (step === '') return '◉ Input records';
  const all = flat(model.editing);
  const at = all.findIndex((s) => s.id === step);
  return `◉ After step ${at + 1} · ${LABELS[all[at].type].toUpperCase()}`;
}

/** Every card in the editor that the step tree does not reach: one left behind by a list that moved on. Each is
 * named with the classes of the elements between it and the editor. */
export async function strayCards(page: Page): Promise<string[]> {
  return page.locator('.builder').evaluate((builder) => {
    const reached = new Set<Element>();
    const walk = (list: Element) => {
      for (const card of list.querySelectorAll(':scope > .slot > [id^="step-"]')) {
        reached.add(card);
        for (const branch of card.querySelectorAll(':scope > .branches > .branch > .step-list'))
          walk(branch);
      }
    };
    walk(builder.querySelector(':scope > .step-list')!);
    return [...builder.querySelectorAll('[id^="step-"]')]
      .filter((card) => !reached.has(card))
      .map((card) => {
        const path: string[] = [];
        for (let a: Element | null = card; a && a !== builder; a = a.parentElement)
          path.unshift(
            `${a.tagName.toLowerCase()}.${a.className.split(' ')[0]}${a.id ? `#${a.id}` : ''}`,
          );
        return path.join(' > ');
      });
  });
}

/** What the Paused chip says, or null where there is none. One read, because the chip can go between a count and a read. */
export async function pauseOnScreen(page: Page): Promise<string | null> {
  const [text] = await page.getByText(/^◉/).allTextContents();
  return text?.trim() ?? null;
}

/** The steps on screen, read from the editor's cards. */
export async function onScreenSteps(page: Page): Promise<Shown[]> {
  return page
    .locator('.step-list')
    .first()
    .evaluate((root) => {
      const read = (list: Element): unknown[] =>
        [...list.querySelectorAll(':scope > .slot > [id^="step-"]')].map((card) => {
          const id = card.id.slice('step-'.length);
          if (card.classList.contains('if-card')) {
            const [then, otherwise] = card.querySelectorAll(
              ':scope > .branches > .branch > .step-list',
            );
            return {
              type: 'if',
              id,
              condition: (
                card.querySelector(
                  ':scope > .card-head .condition :is(input, textarea)',
                ) as HTMLTextAreaElement
              ).value,
              paused: card.classList.contains('paused-at'),
              then: read(then),
              else: read(otherwise),
            };
          }
          return {
            type: card.querySelector(':scope > .card-head .type-name')!.textContent!.trim(),
            id,
            summary: card.querySelector(':scope > .card-head .summary')!.textContent!.trim(),
            disabled: card.classList.contains('step-disabled'),
            open: card.classList.contains('open'),
            paused: card.classList.contains('paused-at'),
          };
        });
      return read(root);
    }) as Promise<Shown[]>;
}
