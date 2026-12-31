// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { pastedTable } from './capture';
import { mount, tick, unmount } from 'svelte';
import PipelineEditor from './PipelineEditor.svelte';
import { RECOMPUTE_MS } from './FindBox.svelte';
import { setBranch, setScope, SHARED_SCOPE } from './api/branch';
import { dropAll } from './edits';
import { editorAnswer, NO_CONNECTIONS } from './editorAnswers';
import { load, signedOut } from './session';
import { saveExpanded } from './StepEditor.svelte';

const { downloadRecords } = vi.hoisted(() => ({ downloadRecords: vi.fn() }));
vi.mock('./download', async (actual) => ({ ...(await actual<object>()), downloadRecords }));

let editor: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
/** Holds back the answer to a request until the promise that this gives for the request's path and body settles. */
let gate: (path: string, body: string) => Promise<void> | undefined;
/** The sample each preview ran over. */
let ranOver: (string | null)[];
/** The last preview's config, as it was sent. */
let ran: string;
/** Whether the pipeline reaches Iceberg, and the fields each preview suggests bloom filters for. */
let iceberg: boolean;
/** Whether the pipeline reaches a destination that creates data streams, and the long fields that each preview returns. */
let dataStreams: boolean;
/** Whether the pipeline reaches Delta. */
let delta: boolean;
/** The preview's sort columns, and the destinations each column partitions. */
let sortColumns: [string, string, string | null][];
let partitionedBy: Record<string, string[]>;
let long: string[];
let suggested: string[];
/** The warnings each preview answers. */
let warned: object[];
/** What the leader answers a request for the steps that parse a sample. */
let proposal: object;
/** The steps each saved pipeline opens with. */
let saved: object[];

// happy-dom has no popovers, which the sample menu opens in.
HTMLElement.prototype.showPopover ??= function () {};
HTMLElement.prototype.hidePopover ??= function () {};

beforeEach(async () => {
  setBranch('pipeline-sample-test');
  dropAll();
  gate = () => undefined;
  ranOver = [];
  iceberg = true;
  dataStreams = true;
  delta = true;
  sortColumns = [];
  partitionedBy = {};
  long = [];
  suggested = ['source.ip', 'user.name'];
  proposal = { ok: false, errors: [] };
  saved = [];
  warned = [];
  const kept = new Map<string, string>();
  vi.stubGlobal('localStorage', {
    getItem: (k: string) => kept.get(k) ?? null,
    setItem: (k: string, v: string) => void kept.set(k, v),
    removeItem: (k: string) => void kept.delete(k),
  });
  target = document.createElement('div');
  document.body.append(target);
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string, init?: RequestInit) => {
      const url = new URL(input, 'http://localhost');
      const path = url.pathname;
      const pipeline = /^\/api\/areas\/shared\/pipelines\/([^/]+)$/.exec(path)?.[1];
      const sample = /^\/api\/areas\/shared\/samples\/([^/]+)$/.exec(path)?.[1];
      let answer: unknown;
      if (pipeline) {
        answer = { ok: true, pipeline: { id: pipeline, name: pipeline, steps: saved }, errors: [] };
      } else if (path === '/api/areas/shared/samples') {
        answer = {
          ok: true,
          samples: ['s1', 's2', 's3'].map((id) => ({ id, name: id, records: 1 })),
          errors: [],
        };
      } else if (sample) {
        answer = {
          ok: true,
          sample: { id: sample, name: sample, ...pastedTable([{ _raw: sample }]) },
        };
      } else if (path === '/api/areas/shared/preview/pipeline') {
        const asked = JSON.parse(init!.body as string);
        ranOver.push(asked.sample ?? null);
        ran = asked.config;
        answer = {
          ok: true,
          stage: null,
          errors: [],
          warnings: warned,
          rows: [],
          parsers: [],
          bloom_filters: ran.includes('__destination.bloomFilters') ? undefined : suggested,
          long_text: long,
          sort_columns: sortColumns,
        };
      } else if (path === '/api/preview/onboard') {
        answer = proposal;
      } else if (path === '/api/areas/shared') {
        answer = {
          ok: true,
          config: { pipelines: [], lookupTables: [], sources: [], destinations: [] },
          errors: [],
        };
      } else if (path === '/api/areas/shared/tests') {
        answer = { ok: true, tests: [], errors: [] };
      } else if (path.endsWith('/connections')) {
        answer = { ...NO_CONNECTIONS, iceberg, delta, partitionedBy, dataStreams };
      } else {
        answer = editorAnswer(path, { administrator: true, areas: {} }) ?? {
          ok: false,
          errors: [],
        };
      }
      const body = JSON.stringify(answer);
      await gate(path, String(init?.body ?? ''));
      return new Response(body, { status: 200 });
    }),
  );
  await load();
});

afterEach(async () => {
  vi.useRealTimers();
  if (editor) await unmount(editor);
  editor = undefined;
  target.remove();
  dropAll();
  setScope(SHARED_SCOPE);
  signedOut();
  vi.unstubAllGlobals();
});

/** Opens pipeline `id` in an editor of its own, as App does, by a link that names `sample`. */
async function openOn(id: string, sample?: string) {
  if (editor) await unmount(editor);
  editor = mount(PipelineEditor, { target, props: { id, pipelineId: id, sample } });
}

/** The sample the editor's last preview ran over, once it ran. */
async function lastRan(sample: string | null) {
  await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
  await vi.waitFor(() => expect(ranOver.at(-1)).toBe(sample), { timeout: 3000 });
}

describe('the sample a pipeline opens on', () => {
  it('is the one its link names, else the one it last ran over, else none', async () => {
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');

    // The link's sample, not the one the previous pipeline chose.
    await openOn('c', 's3');
    await lastRan('s3');
    await openOn('b', 's2');
    await lastRan('s2');

    // No sample in the link: the one this pipeline last ran over.
    await openOn('c');
    await lastRan('s3');
    await openOn('b', 'gone');
    await lastRan('s2');

    // Neither: none, so no preview runs over the previous pipeline's sample.
    ranOver = [];
    await openOn('d');
    await vi.waitFor(() => expect(target.querySelector('#pipeline-name')).not.toBeNull());
    await vi.advanceTimersByTimeAsync(600);
    expect(ranOver.filter((s) => s !== null)).toEqual([]);
  });

  it('keeps its output when the sample already shown is picked again', async () => {
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    const chip = () => target.querySelector<HTMLButtonElement>('[aria-label^="Choose a sample"]')!;
    await vi.waitFor(() => expect(chip().textContent).toContain('0 records'));

    chip().click();
    await vi.waitFor(() =>
      expect(target.querySelector('[role="option"][aria-selected="true"]')).not.toBeNull(),
    );
    target.querySelector<HTMLButtonElement>('[role="option"][aria-selected="true"]')!.click();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS * 2);
    expect(chip().textContent).toContain('0 records');
  });
});

describe('an answer that comes after a newer one', () => {
  const button = (label: string) =>
    target.querySelector<HTMLButtonElement>(`[aria-label^="${label}"]`)!;
  const named = (text: string) =>
    [...target.querySelectorAll('button')].find((b) => b.textContent!.trim().startsWith(text))!;

  it("does not put an earlier run's output back on screen", async () => {
    saved = [{ id: 'on', type: 'eval', assignments: [{ target: 'n', expr: '1' }] }];
    const { promise: held, resolve: answer } = Promise.withResolvers<void>();
    let holding = false;
    gate = (path, body) =>
      holding && path.endsWith('/preview/pipeline') && /disabled\W+true/.test(body)
        ? held
        : undefined;
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.waitFor(() => expect(target.textContent).toContain('source.ip and user.name'));

    holding = true;
    suggested = ['of.the.disabled.step'];
    button('Disable this step').click();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    expect(ran).toMatch(/disabled\W+true/);
    suggested = ['of.the.enabled.step'];
    button('Enable this step').click();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    await vi.waitFor(() => expect(target.textContent).toContain('of.the.enabled.step'));

    answer();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    expect(target.textContent).toContain('of.the.enabled.step');
    expect(target.textContent).not.toContain('of.the.disabled.step');
  });

  it("does not put an earlier sample's records under the one chosen since", async () => {
    const { promise: held, resolve: answer } = Promise.withResolvers<void>();
    gate = (path) => (path.endsWith('/samples/s1') ? held : undefined);
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    button('Choose a sample').click();
    const option = await vi.waitFor(() => {
      const found = [...target.querySelectorAll<HTMLElement>('[role="option"]')].find((o) =>
        o.textContent!.includes('s2'),
      );
      expect(found).toBeDefined();
      return found!;
    });
    option.click();
    await lastRan('s2');
    answer();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);

    named('Save or download').click();
    await tick();
    named('Download input').click();
    expect(downloadRecords.mock.lastCall![1]).toEqual([{ _raw: 's2' }]);
  });

  /** Opens the editor for a new pipeline, and closes the capture panel that it starts with. */
  async function openNew() {
    editor = mount(PipelineEditor, {
      target,
      props: { id: 'new', pipelineId: 'a', for: { source: 'in' } },
    });
    await lastRan(null);
    named('Cancel').click();
    await tick();
  }

  /** Saves a sample of one pasted record. */
  async function paste() {
    button('Choose a sample').click();
    await tick();
    named('Add sample').click();
    await tick();
    named('Paste').click();
    await tick();
    const [name, records] = [
      target.querySelector<HTMLInputElement>('input[placeholder^="orders-west"]')!,
      target.querySelector('textarea')!,
    ];
    name.value = 'pasted';
    name.dispatchEvent(new Event('input', { bubbles: true }));
    records.value = 'a record';
    records.dispatchEvent(new Event('input', { bubbles: true }));
    await tick();
    named('Save sample').click();
  }

  it('proposes no steps from a sample put away before its records came', async () => {
    const { promise: held, resolve: answer } = Promise.withResolvers<void>();
    let proposals = 0;
    let pasted = false;
    gate = (path, body) => {
      if (path === '/api/preview/onboard') proposals += 1;
      const read = body === '' && /\/samples\/(?!s\d$)/.test(path);
      pasted ||= read;
      return read ? held : undefined;
    };
    vi.useFakeTimers();
    await openNew();
    await paste();
    await vi.waitFor(() => expect(pasted).toBe(true));

    button('Choose a sample').click();
    await tick();
    [...target.querySelectorAll<HTMLElement>('[role="option"]')]
      .find((o) => o.textContent!.includes('s2'))!
      .click();
    await lastRan('s2');
    answer();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    expect(proposals).toBe(0);
  });

  it("does not put an earlier sample's proposal over a newer one's", async () => {
    const { promise: held, resolve: answer } = Promise.withResolvers<void>();
    let proposals = 0;
    gate = (path) => {
      if (path !== '/api/preview/onboard') return undefined;
      proposals += 1;
      return proposals === 1 ? held : undefined;
    };
    vi.useFakeTimers();
    await openNew();
    proposal = { read: 1, of: 1, structured: true };
    await paste();
    await vi.waitFor(() => expect(proposals).toBe(1));

    proposal = { read: 0, of: 1, structured: false };
    await paste();
    await vi.waitFor(() => expect(target.textContent).toContain('No format read nearly all'));

    answer();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    expect(proposals).toBe(2);
    expect(target.textContent).toContain('No format read nearly all');
    expect(target.textContent).not.toContain('These records arrive as fields');
  });
});

describe('the bloom filters suggested for the fields people search', () => {
  const suggestion = () =>
    [...target.querySelectorAll('[role="status"]')].find((e) =>
      e.textContent!.includes('Add bloom filters'),
    );

  async function open() {
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
  }

  const add = () =>
    [...suggestion()!.querySelectorAll('button')].find((b) => b.textContent!.trim() === 'Add')!;

  it('are written to an eval step by Add, and then suggested no more', async () => {
    await open();
    await vi.waitFor(() => expect(suggestion()).toBeDefined());
    expect(suggestion()!.textContent).toContain('source.ip and user.name');
    add().click();
    await tick();
    expect(suggestion(), 'before the next preview').toBeUndefined();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    await vi.waitFor(() => expect(suggestion()).toBeUndefined());
    expect(JSON.parse(ran).pipelines[0].steps).toMatchObject([
      {
        type: 'eval',
        assignments: [{ target: '__destination.bloomFilters', expr: '["source.ip", "user.name"]' }],
      },
    ]);
  });

  it('are written to a step of their own, not to an open step that is disabled', async () => {
    const off = { id: 'off', type: 'eval', disabled: true, assignments: [] };
    saved = [off];
    saveExpanded('off', true);
    await open();
    await vi.waitFor(() => expect(suggestion()).toBeDefined());
    add().click();
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    await vi.waitFor(() => expect(JSON.parse(ran).pipelines[0].steps).toHaveLength(2));
    expect(JSON.parse(ran).pipelines[0].steps).toMatchObject([
      off,
      { type: 'eval', assignments: [{ target: '__destination.bloomFilters' }] },
    ]);
  });

  it('are left out of a new pipeline opened after one that reaches Iceberg', async () => {
    saved = [{ id: 'on', type: 'eval', assignments: [{ target: 'n', expr: '1' }] }];
    await open();
    await vi.waitFor(() => expect(suggestion()).toBeDefined());
    ranOver = [];
    await openOn('new', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    expect(suggestion()).toBeUndefined();
  });

  it('are left out where the pipeline reaches no Iceberg destination', async () => {
    iceberg = false;
    await open();
    expect(suggestion()).toBeUndefined();
  });

  it('are left out where no field is worth one', async () => {
    suggested = [];
    await open();
    expect(suggestion()).toBeUndefined();
  });
});

describe('the warning for text too long to search in Elasticsearch', () => {
  const warnings = () =>
    [...target.querySelectorAll('.warning-line')].map((e) => e.textContent!.trim());

  async function open() {
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
  }

  it('names each field, where the pipeline reaches a destination that creates data streams', async () => {
    long = ['message', 'event.original'];
    await open();
    await vi.waitFor(() => expect(warnings()).toHaveLength(1));
    expect(warnings()[0]).toContain('for message and event.original in a schema');
  });

  it('is left out where it reaches none', async () => {
    long = ['message'];
    dataStreams = false;
    await open();
    expect(warnings()).toEqual([]);
  });
});

describe('a warning about an eval row', () => {
  it('is marked on its row on screen while a row above it is still being written', async () => {
    // It has no spaces, or it would be broken into lines, since a box here has no width.
    const expr = '(true?1:2)';
    saved = [
      {
        id: 'on',
        type: 'eval',
        assignments: [
          { target: 'blank', expr: '' },
          { target: 'n', expr },
          { target: 'm', expr: '[2, 3].concat([4, 5, 6])' },
        ],
      },
    ];
    // The leader is sent two rows and counts them from 0.
    warned = [
      {
        step: 'on',
        function: 0,
        assignmentIndex: 0,
        field: 'expr',
        span: { start: 1, end: 5 },
        message: '`true` is always true',
      },
    ];
    saveExpanded('on', true);
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
    await vi.waitFor(() => expect(target.querySelector('.squiggle')).not.toBeNull());
    const marks = [...target.querySelectorAll('.squiggle')];
    expect(marks.map((m) => [m.textContent, m.parentElement!.textContent!.trim()])).toEqual([
      ['true', expr],
    ]);
  });
});

describe('the warnings about what a pipeline writes to Delta', () => {
  async function open() {
    saved = [{ id: 'on', type: 'eval', assignments: [{ target: 'n', expr: '1' }] }];
    sortColumns = [
      ['on', 'ok', 'bool'],
      ['on', 'host', null],
    ];
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
  }

  it('show at their step where the pipeline reaches Delta', async () => {
    await open();
    await vi.waitFor(() =>
      expect(target.querySelector('.builder')!.textContent).toContain('Remove ok from'),
    );
    expect(target.textContent).not.toContain('Remove host from');
  });

  it('are left out where it reaches none', async () => {
    delta = false;
    await open();
    expect(target.textContent).not.toContain('Remove ok from');
  });
});

describe('the warning for sorting by a partition column', () => {
  async function open(
    columns: typeof sortColumns = [
      ['on', 'host', null],
      ['on', 'user', null],
    ],
  ) {
    saved = [{ id: 'on', type: 'eval', assignments: [{ target: 'n', expr: '1' }] }];
    sortColumns = columns;
    vi.useFakeTimers();
    await openOn('a', 's1');
    await lastRan('s1');
    await vi.advanceTimersByTimeAsync(RECOMPUTE_MS);
  }

  it('shows at its step and names each destination the column partitions', async () => {
    partitionedBy = { host: ['ice', 'lake'], day: ['lake'] };
    await open();
    await vi.waitFor(() =>
      expect(target.querySelector('.builder')!.textContent).toContain(
        'for ice and lake are partitioned by host.',
      ),
    );
    expect(target.textContent).not.toContain('Sort by user');
  });

  it('is left out for a column whose Delta warning says to remove it', async () => {
    partitionedBy = { ok: ['lake'] };
    await open([['on', 'ok', 'bool']]);
    await vi.waitFor(() => expect(target.textContent).toContain('Remove ok from'));
    expect(target.textContent).not.toContain('Sort by ok');
  });

  it('shows for that column where the pipeline reaches no Delta destination', async () => {
    delta = false;
    partitionedBy = { ok: ['ice'] };
    await open([['on', 'ok', 'bool']]);
    await vi.waitFor(() => expect(target.textContent).toContain('Sort by ok only if'));
    expect(target.textContent).not.toContain('Remove ok from');
  });

  it('is left out where no sort column partitions a table', async () => {
    partitionedBy = { day: ['lake'] };
    await open();
    expect(target.textContent).not.toContain('Sort by');
  });
});
