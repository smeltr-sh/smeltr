<!--
  Tests: every test in the branch chip's scope, run on the branch, each saying whether it passes, under the pipeline it
  tests; the end-to-end ones under their own, each saying the routes its sample takes. A failing one says why under its
  row, and a group with failing tests comes before one without. A pipeline's Tests link opens the page narrowed to its
  tests (`?only=`). Open shows a test where it is locked (the pipeline editor or Route a sample), on its sample with the
  fields and rows it checks; new tests are locked there too.
-->
<script lang="ts">
  import { Busy } from './busy.svelte';
  import { Load } from './load.svelte';
  import RowMenu from './RowMenu.svelte';
  import Button, { BUSY } from './Button.svelte';
  import MoveDialog, { type MoveTarget } from './MoveDialog.svelte';
  import type { Area } from './areas';
  import { unreported } from './errors.svelte';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import SecondaryTabs from './SecondaryTabs.svelte';
  import SortButton from './SortButton.svelte';
  import TestFailure from './TestFailure.svelte';
  import TestStanding from './TestStanding.svelte';
  import TestTally from './TestTally.svelte';
  import OnlyNotice from './OnlyNotice.svelte';
  import { Narrowing } from './narrowing.svelte';
  import { ask } from './Confirm.svelte';
  import { TableSort } from './sort.svelte';
  import { RESOURCES_TABS, testHash } from './nav';
  import { checksOf, standingOf } from './objectChanges';
  import { editable } from './access';
  import { names } from './names.svelte';
  import { errorText } from './api/client';
  import { currentBranch, currentScope } from './api/branch';
  import { listSamples, type SampleSummary } from './api/samples';
  import { listTests, runTests, deleteTest, type TestSummary, type TestResult } from './api/tests';

  let { only }: { only?: string[] } = $props();

  const readOnly = !editable();
  const narrowing = new Narrowing(() => only);

  let tests: TestSummary[] = $state([]);
  let samples: SampleSummary[] = $state([]);
  let readAt = $state<string>();
  const pageLoad = new Load();
  let runError = $state('');
  /** The result of each test's run, by test id; absent while its run is in flight. */
  let results: Record<string, TestResult> = $state({});
  const deleting = new Busy();
  /** The test being moved into another area (`MoveDialog`). */
  let moving: MoveTarget | null = $state(null);
  let areas: Area[] = $state([]);

  const nameOf = (kind: 'pipelines' | 'routes', id: string) =>
    names.of(currentBranch(), currentScope(), kind, id);

  /** The routes an end-to-end test's sample takes. */
  const routesOf = (t: TestSummary) => (t.routes ?? []).map((r) => nameOf('routes', r)).join(', ');

  /** The name a row shows for its sample: the sample's id when the sample is gone. */
  const sampleNameOf = (t: TestSummary) => samples.find((s) => s.id === t.sample)?.name ?? t.sample;

  /** Sort rank: failing, could not run, passing, not run yet; what needs a decision comes first. */
  function standing(t: TestSummary): number {
    const r = results[t.id];
    return r ? { failing: 0, error: 1, passing: 2 }[standingOf(r)] : 3;
  }

  let shown = $derived(tests.filter((t) => narrowing.keeps(t.id)));
  const sort = new TableSort<'result' | 'name' | 'sample' | 'checks'>();
  let sorted = $derived(
    sort.apply(
      [...shown].sort((a, b) => standing(a) - standing(b) || a.name.localeCompare(b.name)),
      { result: standing, name: (t) => t.name, sample: sampleNameOf, checks: checksOf },
    ),
  );
  /** The rows under each heading: a pipeline's tests under the pipeline's name, and the end-to-end ones under their
   * own. The headings go by their rows' worst standing (failing, then could not run, then passing), then by name with
   * the end-to-end ones last among equals. Under each, the tests keep the order the sort gave them. */
  let groups = $derived.by(() => {
    const by = new Map<string, TestSummary[]>();
    for (const t of sorted) {
      const key = t.pipeline ?? '';
      const rows = by.get(key) ?? [];
      rows.push(t);
      by.set(key, rows);
    }
    return [...by]
      .map(([key, rows]) => ({
        key,
        heading: key ? nameOf('pipelines', key) : 'end-to-end',
        rank: Math.min(...rows.map(standing)),
        rows,
      }))
      .sort(
        (a, b) =>
          a.rank - b.rank || Number(!a.key) - Number(!b.key) || a.heading.localeCompare(b.heading),
      );
  });
  const tallied = (rank: number) => shown.filter((t) => standing(t) === rank).length;

  async function load() {
    await pageLoad.run(async () => {
      // The samples first: the tests come without a commit, so a test saved between the two reads is newer than
      // `readAt`, and a write made against `readAt` is refused.
      ({ samples, commit: readAt } = await listSamples());
      ({ tests } = await listTests());
    });
    if (!readOnly) void run();
  }
  load();

  async function run() {
    runError = '';
    try {
      const res = await runTests({});
      if (!res.ok) runError = errorText(res.errors ?? []);
      results = res.ok ? Object.fromEntries(res.results.map((r) => [r.id, r])) : {};
    } catch (e) {
      runError = unreported(e);
    }
  }

  async function remove(t: TestSummary) {
    const ok = await ask({
      title: 'delete test',
      body: `Delete the test "${t.name}".`,
      action: 'Delete',
      danger: true,
    });
    if (!ok) return;
    await deleting.run(async () => {
      const res = await deleteTest(t.id, readAt);
      if (res.ok) await load();
    });
  }
</script>

<SectionShell>
  <PageHeader title="Tests" />
  <SecondaryTabs tabs={RESOURCES_TABS} active="#/build/tests" ariaLabel="Resources" />

  {#if runError}<p class="warn">{runError}</p>{/if}

  {#if pageLoad.loading}
    <p class="dim">Loading…</p>
  {:else if pageLoad.loadFailed}
    <!-- The error bar says why. -->
  {:else if tests.length === 0}
    <p class="dim">
      No tests locked yet. <a href="#/build/pipelines">Run a pipeline</a> against a sample and lock what
      it produces.
    </p>
  {:else}
    <OnlyNotice {narrowing} ids={tests.map((t) => t.id)} />
    <p class="tally">
      <TestTally failing={tallied(0)} errored={tallied(1)} passing={tallied(2)} />
    </p>
    <div class="table-wrap">
      <table class="readings">
        <thead>
          <tr>
            <th aria-sort={sort.aria('result')}
              ><SortButton {sort} key="result">Result</SortButton></th
            >
            <th aria-sort={sort.aria('name')}><SortButton {sort} key="name">Test</SortButton></th>
            <th aria-sort={sort.aria('sample')}
              ><SortButton {sort} key="sample">Sample</SortButton></th
            >
            <th aria-sort={sort.aria('checks')}
              ><SortButton {sort} key="checks">Checks</SortButton></th
            >
            <th></th>
          </tr>
        </thead>
        <tbody>
          {#each groups as g (g.key)}
            <tr class="bandrow"><td class="whole" colspan="5">{g.heading}</td></tr>
            {#each g.rows as t (t.id)}
              {@const r = results[t.id]}
              {@const fails = !!r?.verdict && !r.verdict.passed}
              <tr class:open={fails}>
                <td><TestStanding standing={r && standingOf(r)} error={r?.error} /></td>
                <td
                  ><strong>{t.name}</strong>
                  {#if t.routes?.length}<span class="mono dim">via {routesOf(t)}</span>{/if}</td
                >
                <td class="mono dim" data-label="Sample">{sampleNameOf(t)}</td>
                <td class="mono" data-label="Checks">{checksOf(t)}</td>
                <td class="row-actions">
                  <a class="btn" href={testHash(t.id, t.sample, t.pipeline)}>Open</a>
                  {#if !readOnly}
                    <RowMenu label="More actions for {t.name}">
                      {#if areas.length > 1}
                        <button
                          type="button"
                          class="pick"
                          onclick={() => (moving = { part: 'test', id: t.id, name: t.name })}
                          >Move to&hellip;</button
                        >
                      {/if}
                      <Button
                        class="pick remove"
                        onclick={() => remove(t)}
                        disabled={deleting.on ? BUSY : ''}>Delete</Button
                      >
                    </RowMenu>
                  {/if}
                </td>
              </tr>
              {#if fails}
                <tr class="open">
                  <td></td>
                  <td class="whole" colspan="4">
                    <TestFailure verdict={r!.verdict!} routeName={(id) => nameOf('routes', id)} />
                  </td>
                </tr>
              {/if}
            {/each}
          {/each}
        </tbody>
      </table>
    </div>
  {/if}
  <MoveDialog bind:moving bind:areas dirty={false} {readAt} onmoved={() => void load()} />
</SectionShell>

<style>
  .warn {
    color: var(--warn);
  }
  .tally {
    display: flex;
    gap: 1rem;
    margin: 1.2rem 0 0.6rem;
  }
  tr.open:has(+ tr.open),
  tr.open:has(+ tr.open) td {
    border-bottom: 0;
  }
  /* A failing test, with why under its row (STYLE_GUIDE.md, "Lists"). */
  tr.open {
    background: var(--panel);
    box-shadow: inset 3px 0 0 var(--error);
  }
</style>
