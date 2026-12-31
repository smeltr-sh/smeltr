<!--
  Route preview: where a sample's records would go, through
  `POST /api/areas/{area}/preview/routes` (`runtime::preview::preview_routes`). The routes it runs
  are the ones on screen, saved or not, so this answers what the edit in
  front of you would do.

  Nothing is delivered and no destination exists. A count here is what the
  delivery rules chose, and a document is what would have been sent. The documents are drawn
  as a pipeline's preview draws its records (`RecordsGrid`): one row for each document a
  record made on each route, beside the record as the sample holds it.
-->
<script lang="ts">
  import Button, { BUSY, LOADING } from './Button.svelte';
  import RecordsGrid, { type FindChip, type GridRow, type LeadColumn } from './RecordsGrid.svelte';
  import { untrack } from 'svelte';
  import { unreported } from './errors.svelte';
  import { Latest } from './latest.svelte';
  import InlineError from './InlineError.svelte';
  import PickOrNew from './PickOrNew.svelte';
  import RouteDiagram from './RouteDiagram.svelte';
  import LockTestDialog from './LockTestDialog.svelte';
  import { routeCounts } from './routeCounts';
  import SampleMenu from './SampleMenu.svelte';
  import { editable } from './access';
  import { Standings } from './standings.svelte';
  import { recordsOf, SampleChoices } from './sampleChoices.svelte';
  import { type MutationResult, errorText } from './api/client';
  import type { FileConfigDto } from './api/types';
  import type { ReadAt } from './api/branch';
  import type { SampleRecordDto } from './api/samples';
  import { heldSession, routePreview, type RoutePreviewResult } from './api/preview';
  import { putTest, type ShownCut, listTests, type TestSummary } from './api/tests';
  import { nameOf } from './exceptions';
  import { addressTest, type OpenTest } from './nav';

  let {
    /** The whole bundle as the editor has it, unsaved edits included. */
    config,
    /** Whether the routes on screen have edits not yet saved. A test locks the routes as saved, so locking waits until
     * they are saved. */
    dirty,
    /** The sources the routes may read, the group's own and `shared/`'s. */
    sources,
    /** The commit the routes were read at, which the leader checks a test's save against. */
    readAt,
    /** The test to open on: its sample runs first, and Lock hands the fields and rows on screen to its lock page. */
    test,
  }: {
    config: FileConfigDto | null;
    dirty: boolean;
    sources: string[];
    readAt: ReadAt;
    test?: OpenTest;
  } = $props();

  const choices = new SampleChoices((e) => (preview.error = unreported(e)));
  let selected = $state('');
  /** The source the chosen records stand for where they name none, such as a paste with none or a capture at a
   * destination. */
  let standsFor = $state('');
  let named = $derived(choices.sourceOf(selected));
  let result = $state<RoutePreviewResult | null>(null);
  /** The sample `result` ran over. */
  let ran = $state('');
  /** The routes `result` ran on. */
  let ranOn = $state('');
  const preview = new Latest();
  // Arriving on the tab runs the first choice, once the samples and the bundle are read: nothing is delivered and no
  // destination is opened, so there is no reason to wait for a click.
  $effect(() => {
    if (selected || !choices.first || !config) return;
    selected = test?.sample ?? choices.first;
    if (choices.sourceOf(selected)) untrack(run);
  });
  let grid = $state<RecordsGrid | undefined>();
  /** The test on screen, chosen in the sample menu: the one `test` names until another test or a sample is chosen
   * there. Lock locks the test again while the editor is on the test's own sample; on any other sample it locks a new
   * test. */
  let opened = $state(untrack(() => test));
  let relocking = $derived(!!opened && selected === opened.sample);
  /** The test `result` was judged by, whose marks it carries. */
  let judged = $state<string>();
  // A test opened over its sample's run runs the sample again, so that the test judges the run.
  $effect(() => {
    if (opened && untrack(() => opened!.sample === ran && opened!.test !== judged)) untrack(run);
  });
  // The end-to-end tests, for the sample menu. A failure to load them only leaves them out of the menu.
  let tests: TestSummary[] = $state([]);
  const loadTests = () =>
    listTests()
      .then((res) => {
        tests = res.tests.filter((t) => !t.pipeline);
        void standings.run(tests.map((t) => t.id));
      })
      .catch(() => {});
  void loadTests();

  // Where each of those tests stands, for the sample menu.
  const standings = new Standings();

  /** Why Lock this as a test is off, or `''` when it is on. A test runs the routes as saved over a saved sample, so it
   * locks a run of exactly those. */
  let lockBlocked = $derived(
    heldSession(selected)
      ? 'A test locks a saved sample. Save your records as a sample first: Save input as sample, in the pipeline editor.'
      : !named
        ? 'A test locks a sample that names its source. Choose one that does.'
        : dirty
          ? 'Save your route changes first.'
          : !result || ran !== selected
            ? 'Choose a sample and run it without errors first.'
            : ranOn !== JSON.stringify(config)
              ? 'The routes changed since this run. Run it again.'
              : '',
  );

  /** The fields and records on screen when Lock this as a test was pressed, while its dialog is open: a record's rows
   * share its number. */
  let locking = $state<ShownCut | null>(null);
  function goLockTest() {
    const { rows, fields } = grid?.onScreen() ?? { rows: [], fields: [] };
    const numbers = rows.map((r) => records.get(r.key) ?? -1).filter((r) => r >= 0);
    locking = { fields, rows: [...new Set(numbers)] };
  }
  async function lockShown(name: string): Promise<MutationResult> {
    const cut = locking;
    if (!cut) return { ok: false, errors: [] };
    const id = relocking ? opened!.test : name;
    const res = await putTest(id, { name, sample: ran, ...cut }, readAt);
    if (!res.ok) return res;
    await loadTests();
    judged = undefined;
    opened = { test: id, sample: ran };
    addressTest(opened);
    // Closed last, so whoever waits on the dialog finds the test opened.
    locking = null;
    return res;
  }

  async function run() {
    if (!config || !selected) return;
    const [sample, sent] = [selected, JSON.stringify(config)];
    const judging = opened?.sample === sample ? opened.test : undefined;
    await preview.ask(
      async () => {
        const res = await routePreview(sent, sample, {
          source: named ?? standsFor,
          test: judging,
        });
        if (!res.ok) throw new Error(errorText(res.errors));
        return res;
      },
      (res) => {
        result = res;
        ran = sample;
        ranOn = sent;
        judged = judging;
      },
      () => (result = null),
    );
  }

  // The sample's records, the side of each row before its route ran.
  let sampleRecords = $state<SampleRecordDto[]>([]);
  const sampleRead = new Latest();
  $effect(() => {
    const id = ran;
    sampleRecords = [];
    void sampleRead.ask(
      async () => (id ? recordsOf(id) : []),
      (records) => (sampleRecords = records),
      (e) => (preview.error = unreported(e)),
    );
  });

  let counts = $derived(result && routeCounts(result));
  let reached = $derived(counts?.reached ?? []);
  let unrouted = $derived(counts?.unrouted ?? 0);
  let dropped = $derived(counts?.dropped.length ?? 0);

  /** What a route that sent nothing did with the record, by its answer. A source form goes to a
   * destination once per record, so a later route's deliver answer may find it already sent. */
  const EMPTY_ROUTE: Partial<Record<string, string>> = {
    drop: 'dropped, and counted',
    deliver: 'already sent by an earlier route',
  };

  function routeName(i: number): string {
    return result?.route_names[i] ?? '';
  }

  /** A document as the grid reads it: its fields when it is a JSON object, else its text as
   * `_raw`, the field a source's raw text arrives in. */
  function parsed(document: string): Record<string, unknown> {
    try {
      const value: unknown = JSON.parse(document);
      if (value !== null && typeof value === 'object' && !Array.isArray(value))
        return value as Record<string, unknown>;
    } catch {
      // Not JSON: its text.
    }
    return { _raw: document };
  }

  /** What a row says beside its fields: the route, where the document goes and the answer. */
  type Lead = {
    route: string;
    /** Where the document goes, by destination id. */
    dests: number[];
    to: string;
    toNote?: string;
    answer: string;
    note?: string;
  };

  /** One row for each document a record made on each route, and one for a route or record that
   * made none, saying why. */
  let table = $derived.by(() => {
    if (!result) return null;
    const leads = new Map<number, Lead>();
    const records = new Map<number, number>();
    const rows: GridRow[] = [];
    const documents = new Map<number, (number | undefined)[]>();
    const firsts = new Map<number, number>();
    const add = (record: number, after: unknown, lead: Lead, exceptions: GridRow['exceptions']) => {
      const key = rows.length;
      leads.set(key, lead);
      records.set(key, record);
      rows.push({
        key,
        label: String(record),
        before: sampleRecords[record] ?? {},
        after,
        dropped: after === null,
        exceptions,
      });
    };
    const names = (ids: number[]) =>
      ids.map((d) => result?.destination_names[d] ?? String(d)).join(', ');
    for (const row of result.rows) {
      const sample = sampleRecords[row.row] ?? {};
      // Its documents as a test lists them: each document each route made, by the row here that shows it, or none
      // where it went to no destination; where no route made one, the record's first row.
      const made: (number | undefined)[] = [];
      documents.set(row.row, made);
      firsts.set(row.row, rows.length);
      if (row.matched.length === 0) {
        const answer = nameOf(result.unmatched);
        const to = typeof result.unmatched === 'object' ? result.unmatched.deliver.join(', ') : '';
        add(
          row.row,
          to ? sample : null,
          {
            route: '',
            dests: [],
            to,
            toNote: row.refused
              ? row.refused
              : to
                ? 'no pipeline'
                : result.unmatched === 'drop'
                  ? 'dropped, and counted'
                  : 'blocks the source',
            answer,
            note: 'no route matched',
          },
          [],
        );
        continue;
      }
      for (const t of row.through) {
        const exceptions = t.exceptions.map((e) => ({ message: `${e.kind}: ${e.message}` }));
        const answer = t.exceptions.length > 0 ? t.answer : '';
        const sent = t.documents.filter((d) => d.destinations.length > 0);
        if (sent.length === 0) {
          add(
            row.row,
            null,
            {
              route: routeName(t.route),
              dests: [],
              to: '',
              toNote:
                t.answer === 'block'
                  ? 'blocks the source'
                  : (EMPTY_ROUTE[t.answer] ?? 'dropped by the pipeline'),
              answer,
            },
            exceptions,
          );
        }
        for (const doc of t.documents) {
          made.push(doc.destinations.length > 0 ? rows.length : undefined);
          if (doc.destinations.length === 0) continue;
          add(
            row.row,
            parsed(doc.document),
            {
              route: routeName(t.route),
              dests: doc.destinations,
              to: names(doc.destinations),
              toNote: Object.entries(doc.destination ?? {})
                .map(([name, value]) => `${name} ${value}`)
                .join(' '),
              answer,
            },
            exceptions,
          );
        }
      }
      if (row.refused && row.matched.length > 0) {
        // A record held by a block, or refused for memory: why it went no further.
        add(
          row.row,
          null,
          {
            route: row.matched.map(routeName).join(', '),
            dests: [],
            to: '',
            toNote: row.refused,
            answer: '',
          },
          [],
        );
      }
    }
    for (const [record, made] of documents) if (made.length === 0) made.push(firsts.get(record));
    return { rows, leads, records, documents };
  });
  let records = $derived(table?.records ?? new Map<number, number>());

  const leadOf = (row: GridRow) => table?.leads.get(row.key);
  const leads: LeadColumn[] = [
    {
      name: 'Route',
      cell: (row) => {
        const l = leadOf(row);
        return l?.note ? { text: '', note: l.note } : { text: l?.route ?? '' };
      },
    },
    {
      name: 'Goes to',
      cell: (row) => ({ text: leadOf(row)?.to ?? '', note: leadOf(row)?.toNote }),
    },
    { name: 'Answer', cell: (row) => ({ text: leadOf(row)?.answer ?? '' }) },
  ];

  /** The find box's chip for a destination's tile. It keeps the documents that destination gets. */
  function toDestination(d: { id: number; name: string }): FindChip {
    return {
      kind: 'rows',
      key: `to ${d.name}`,
      label: `to ${d.name}`,
      failing: false,
      keeps: (row) =>
        table?.leads.get(row.key)?.dests.some((i) => result?.destination_names[i] === d.name) ??
        false,
    };
  }
</script>

<div class="preview">
  <div class="controls">
    <SampleMenu
      samples={choices.samples}
      {selected}
      records={result && ran === selected ? result.rows.length : null}
      held={choices.menuHeld}
      tests={tests.map((t) => ({ id: t.id, name: t.name, sample: t.sample }))}
      standings={standings.of}
      test={relocking ? opened!.test : ''}
      ontest={(id) => {
        const t = tests.find((t) => t.id === id);
        if (!t) return;
        opened = { test: t.id, sample: t.sample };
        addressTest(opened);
        if (selected !== t.sample) {
          selected = t.sample;
          standsFor = '';
          // A test's sample runs as soon as the test is chosen, as in the editor.
          if (choices.sourceOf(selected)) void run();
        }
      }}
      onpick={(choice) => {
        if (opened) addressTest();
        opened = undefined;
        selected = choice;
        standsFor = '';
        // The rows the find box keeps were the last sample's.
        grid?.clearFind();
      }}
    />
    {#if selected && !named}
      <label class="stands-for">
        <span class="field-name">Source it stands for</span>
        <PickOrNew
          label="Source it stands for"
          value={standsFor}
          choices={sources}
          onpick={(source) => {
            standsFor = source;
            result = null;
          }}
        />
      </label>
    {/if}
    <Button
      class="primary"
      onclick={run}
      disabled={preview.running
        ? BUSY
        : !selected
          ? 'Choose a sample first.'
          : !named && !standsFor
            ? 'Choose the source it stands for first.'
            : !config
              ? LOADING
              : ''}
    >
      {preview.running ? 'Running…' : 'Run'}
    </Button>
    {#if editable()}
      <span class="grow"></span>
      <Button type="button" onclick={goLockTest} disabled={lockBlocked}
        >{relocking ? 'Lock this test again' : 'Lock this as a test'}</Button
      >
    {/if}
  </div>

  <InlineError message={preview.error} />

  {#if result}
    {#if counts && result.rows.length > 0}
      <RouteDiagram {result} {counts} sampleName={choices.name(ran)} />
    {/if}
    <div class="tiles">
      {#each reached as d (d.id)}
        <button
          type="button"
          class="tile"
          class:open={grid?.hasChip(toDestination(d))}
          aria-pressed={grid?.hasChip(toDestination(d)) ?? false}
          onclick={() => grid?.toggleChip(toDestination(d))}
        >
          <span class="count">{d.documents}</span>
          <span class="name mono">{d.name}</span>
        </button>
      {/each}
      {#if unrouted > 0}
        <div class="tile flat">
          <span class="count">{unrouted}</span><span class="name">unrouted</span>
        </div>
      {/if}
      {#if dropped > 0}
        <div class="tile flat">
          <span class="count">{dropped}</span><span class="name">dropped</span>
        </div>
      {/if}
      {#if reached.length === 0 && unrouted === 0 && dropped === 0}
        <p class="dim">No records.</p>
      {/if}
    </div>

    <!-- The field choice and recent expressions are remembered under the empty id, which no
         pipeline can take. A test is shown once the sample's records are in too: until then a
         field they hold is not yet known, and would show by default when it arrives. -->
    <RecordsGrid
      bind:this={grid}
      rows={table?.rows ?? null}
      remember=""
      openOn={result}
      {leads}
      test={opened && {
        test: opened.test,
        ready: !!table && ran === opened.sample && sampleRecords.length > 0,
        rowOf: (row) => records.get(row.key) ?? -1,
        documents: table?.documents,
        differences: judged === opened.test ? result?.verdict?.differences : undefined,
      }}
    />
  {/if}
</div>

<LockTestDialog
  open={locking !== null}
  {relocking}
  name={relocking ? (tests.find((t) => t.id === opened?.test)?.name ?? '') : ''}
  fields={locking?.fields.length ?? 0}
  rows={locking?.rows.length ?? 0}
  onlock={lockShown}
  oncancel={() => (locking = null)}
/>

<style>
  .preview {
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    background: var(--panel);
    padding: 0.9rem;
    margin-bottom: 1.25rem;
  }

  .controls {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 0.5rem;
    margin-bottom: 0.75rem;
  }
  .stands-for {
    display: flex;
    align-items: center;
    gap: 0.5rem;
    font-size: var(--text-label);
  }
  .field-name {
    font-weight: 600;
  }
  .tiles {
    display: flex;
    flex-wrap: wrap;
    gap: 0.5rem;
    margin-bottom: 0.75rem;
  }
  .tile {
    display: flex;
    align-items: baseline;
    gap: 0.4rem;
    border: 1px solid var(--border);
    border-radius: var(--radius-card);
    background: var(--bg);
    color: var(--ink);
    padding: 0.35rem 0.6rem;
    font: inherit;
    cursor: pointer;
  }
  .tile.flat {
    cursor: default;
    color: var(--dim);
  }
  .tile.open {
    border-color: var(--ink);
    font-weight: 600;
  }
  .tile .count {
    font-weight: 600;
  }
  .tile .name {
    font-size: var(--text-label);
  }
</style>
