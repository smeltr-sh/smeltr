<!--
  Pipelines list: open, delete, or start a pipeline. `PipelineEditor` at
  `#/build/pipelines/:id` is where authoring happens.
-->
<script lang="ts">
  import Button, { BUSY } from './Button.svelte';
  import { reported } from './errors.svelte';
  import UnreadableFiles from './UnreadableFiles.svelte';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import { ask } from './Confirm.svelte';
  import ObjectList from './ObjectList.svelte';
  import { NOT_IN_DEMO, editable } from './access';
  import {
    sharedConfig,
    setScope,
    SHARED_SCOPE,
    listPipelines,
    listTests,
    deletePipeline,
    putPipeline,
    type PipelineDto,
    type TestSummary,
  } from './api';
  import { narrowedHash } from './connections';
  import { count } from './time';
  import ExportDialog from './ExportDialog.svelte';
  import ImportDialog from './ImportDialog.svelte';
  import MoveDialog, { type MoveTarget } from './MoveDialog.svelte';
  import type { Area } from './areas';

  // Carried from a sample row's "Run in a pipeline" link (`nav.ts`'s `for`
  // route). Not validated against the sample library here -- a stale link
  // just carries a name nothing opens against, same as it would look up.
  let { sample = '', only }: { sample?: string; only?: string[] } = $props();

  // ObjectList shows a pipeline's menu even to a person who cannot edit, for Export, so `readOnly` hides the other
  // actions from them.
  const readOnly = !editable();

  /** The hash this pipeline's row should link to: `sample`, if carried,
   * follows the id so the editor opens previewing against it. */
  function pipelineHash(id: string): string {
    const base = `#/build/pipelines/${encodeURIComponent(id)}`;
    return sample ? `${base}/for/${encodeURIComponent(sample)}` : base;
  }

  let newPipelineHash = $derived(
    sample ? `#/build/pipelines/new/for/${encodeURIComponent(sample)}` : '#/build/pipelines/new',
  );

  let pipelines: PipelineDto[] = $state([]);
  /** `shared/`'s own, which this group runs too. Listed here and edited where they live: a pipeline in
   * `shared/` is every group's, and this page writes one scope. */
  let sharedPipelines: PipelineDto[] = $state([]);
  let loading = $state(true);
  let loadFailed = $state(false);
  // Something else in the bundle does not validate; the list is complete.
  let bundleProblems = $state<string[]>([]);
  let deletingId = $state('');
  /** The pipeline the export dialog is open for. */
  /** The pipeline being exported, or null. */
  let exporting = $state<{ id: string; name: string } | null>(null);
  let importing = $state(false);
  /** The pipeline being moved into another area (`MoveDialog`). */
  let moving = $state<MoveTarget | null>(null);
  let areas: Area[] = $state([]);

  // This area's tests, for the Tests column, which counts them and runs none: the list stays as quick with thousands
  // of tests as with none, and the Tests tab it links to says how they stand. Loaded with the pipelines, so a delete
  // or a move counts again. A failure to load them leaves the column without them.
  let tests: TestSummary[] = $state([]);
  async function loadTests() {
    tests = await listTests()
      .then((res) => res.tests)
      .catch(() => []);
  }

  /** Pipeline `id`'s tests: each that runs it, its own and the end-to-end ones whose records it takes. */
  const testIdsOf = (id: string) => tests.filter((t) => t.pipelines.includes(id)).map((t) => t.id);

  async function load() {
    void loadTests();
    loading = true;
    loadFailed = false;
    bundleProblems = [];
    try {
      const res = await listPipelines();
      pipelines = res.pipelines;
      if (!res.ok) bundleProblems = res.errors.map((e) => e.message);
      sharedPipelines = (await sharedConfig())?.pipelines ?? [];
    } catch (e) {
      loadFailed = true;
      reported(e);
    } finally {
      loading = false;
    }
  }
  load();

  /** Saves `pipeline` under `folder` at once: the list has no Save of its own. */
  async function refile(pipeline: PipelineDto, folder: string) {
    try {
      if ((await putPipeline(pipeline.id, { ...pipeline, folder: folder || undefined })).ok)
        await load();
    } catch (e) {
      reported(e);
    }
  }

  async function remove(id: string, name: string) {
    const ok = await ask({
      title: 'delete pipeline',
      body: `Delete the pipeline "${name}".`,
      action: 'Delete',
      danger: true,
    });
    if (!ok) return;
    deletingId = id;
    try {
      const res = await deletePipeline(id);
      if (res.ok) {
        await load();
      }
    } catch (e) {
      reported(e);
    } finally {
      deletingId = '';
    }
  }
</script>

<SectionShell>
  <PageHeader title="Pipelines">
    {#snippet help()}
      <p>
        A pipeline is a list of steps that reshapes each record; it runs on live data only once a
        route uses it.
      </p>
    {/snippet}
  </PageHeader>

  {#if sample}
    <p class="sample-banner">
      Opening a pipeline here previews it against <strong>{sample}</strong>.
    </p>
  {/if}

  <UnreadableFiles problems={bundleProblems} onchanged={load} />

  {#if loading}
    <p class="dim">Loading…</p>
  {:else if !loadFailed}
    <ObjectList
      items={pipelines}
      shared={sharedPipelines}
      noun="pipeline"
      idLabel="name"
      idOf={(p) => p.id}
      nameOf={(p) => p.name || p.id}
      href={(p) => pipelineHash(p.id)}
      folderOf={(p) => p.folder}
      onfolder={(p, folder) => void refile(p, folder)}
      columns={[
        { key: 'steps', label: 'steps', value: (p) => p.steps.length },
        {
          key: 'tests',
          label: 'tests',
          value: (p) => testIdsOf(p.id).length,
          text: (p) => (testIdsOf(p.id).length ? count(testIdsOf(p.id).length, 'test') : 'none'),
          href: (p) =>
            testIdsOf(p.id).length ? narrowedHash('#/build/tests', testIdsOf(p.id)) : undefined,
        },
      ]}
      anchor={(p) => `pipeline-${encodeURIComponent(p.id)}`}
      {only}
      empty="No pipelines yet."
    >
      {#snippet toolbar()}
        <a class="btn primary" href={newPipelineHash}>+ Add pipeline</a>
        <Button type="button" disabled={NOT_IN_DEMO} onclick={() => (importing = true)}
          >Import</Button
        >
      {/snippet}
      {#snippet rowActions(p)}
        <Button
          type="button"
          class="pick"
          disabled={NOT_IN_DEMO}
          onclick={() => (exporting = { id: p.id, name: p.name || p.id })}>Export</Button
        >
        {#if !readOnly && areas.length > 1}
          <button
            type="button"
            class="pick"
            onclick={() => (moving = { part: 'pipeline', id: p.id, name: p.name || p.id })}
            >Move to&hellip;</button
          >
        {/if}
        {#if !readOnly}
          <Button
            class="pick remove"
            onclick={() => remove(p.id, p.name)}
            disabled={deletingId === p.id ? BUSY : ''}>Delete</Button
          >
        {/if}
      {/snippet}
      {#snippet sharedActions()}
        <button type="button" class="pick" onclick={() => setScope(SHARED_SCOPE)}
          >Edit in shared/</button
        >
      {/snippet}
    </ObjectList>
  {/if}
</SectionShell>
<ExportDialog
  open={exporting !== null}
  pipeline={exporting?.id ?? ''}
  name={exporting?.name ?? ''}
  oncancel={() => (exporting = null)}
/>
<MoveDialog bind:moving bind:areas dirty={false} onmoved={() => void load()} />
<ImportDialog
  open={importing}
  oncancel={() => (importing = false)}
  onimported={() => {
    importing = false;
    void load();
  }}
/>

<style>
  .sample-banner {
    font-size: var(--text-body);
    color: var(--ink);
    margin: 1rem 0 0;
  }
</style>
