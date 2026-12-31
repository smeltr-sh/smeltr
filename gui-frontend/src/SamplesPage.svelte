<!--
  Samples: records under a name, saved beside the config they are authored
  against (`config_file::sample`). A paste and an uploaded file both land
  as one, so a preview always runs over something saved, named, and in the
  branch's history rather than over whatever was last typed into a box.
-->
<script lang="ts">
  import Ticked from './Ticked.svelte';
  import { Load } from './load.svelte';
  import { Busy } from './busy.svelte';
  import Button, { BUSY } from './Button.svelte';
  import MoveDialog, { type MoveTarget } from './MoveDialog.svelte';
  import type { Area } from './areas';
  import SectionShell from './SectionShell.svelte';
  import ObjectList from './ObjectList.svelte';
  import PageHeader from './PageHeader.svelte';
  import SecondaryTabs from './SecondaryTabs.svelte';
  import { ask } from './Confirm.svelte';
  import AddSampleDialog from './AddSampleDialog.svelte';
  import UnreadableFiles from './UnreadableFiles.svelte';
  import { RESOURCES_TABS } from './nav';
  import { dateTime } from './time';
  import { editable } from './access';
  import { drop, heldFor } from './edits';
  import { downloadRecords } from './download';
  import {
    listSamples,
    deleteSample,
    capturedAt,
    getSample,
    type SampleSummary,
  } from './api/samples';
  import { tableRecords } from './capture';

  const readOnly = !editable();

  let samples: SampleSummary[] = $state([]);
  /** The commit `samples` was read at. */
  let readAt = $state<string>();
  const pageLoad = new Load();
  // A file under `samples/` that did not parse; the rest still list.
  let loadWarnings = $state<string[]>([]);

  const saving = new Busy();

  let adding = $state(false);

  /** The sample being moved into another area (`MoveDialog`). */
  let moving: MoveTarget | null = $state(null);
  let areas: Area[] = $state([]);

  /** The name an unsaved edit of `sample` is kept under. */
  const fileOf = (sample: { id: string }) => `samples/${sample.id}`;

  async function load() {
    loadWarnings = [];
    await pageLoad.run(async () => {
      const res = await listSamples();
      samples = res.samples;
      readAt = res.commit;
      if (!res.ok) loadWarnings = res.errors.map((e) => e.message);
    });
  }
  load();

  async function download(s: SampleSummary) {
    const { sample } = await getSample(s.id);
    if (sample)
      downloadRecords(
        s.name,
        tableRecords(sample).map((held) => held.record),
      );
  }

  async function remove(s: SampleSummary) {
    const ok = await ask({
      title: 'delete sample',
      body: `Delete the sample "${s.name}".`,
      action: 'Delete',
      danger: true,
    });
    if (!ok) return;
    await saving.run(async () => {
      const res = await deleteSample(s.id, readAt);
      if (!res.ok) return;
      drop(fileOf(s));
      await load();
    });
  }
</script>

<SectionShell>
  <PageHeader title="Samples">
    {#snippet help()}
      A sample is a saved set of records that a pipeline preview runs against.
    {/snippet}
  </PageHeader>
  <SecondaryTabs tabs={RESOURCES_TABS} active="#/build" ariaLabel="Resources" />

  <AddSampleDialog
    open={adding}
    oncancel={() => (adding = false)}
    onsaved={() => {
      adding = false;
      void load();
    }}
  />

  <MoveDialog
    bind:moving
    bind:areas
    dirty={moving !== null && heldFor(fileOf(moving)) !== undefined}
    {readAt}
    onmoved={() => void load()}
  />

  <UnreadableFiles problems={loadWarnings} onchanged={load}>
    {#snippet rest(left)}
      <p class="warn"><Ticked text={left.join('; ')} /></p>
    {/snippet}
  </UnreadableFiles>

  {#if pageLoad.loading}
    <p class="dim">Loading…</p>
  {:else if !pageLoad.loadFailed}
    <ObjectList
      items={samples}
      noun="sample"
      idLabel="name"
      idOf={(s) => s.id}
      nameOf={(s) => s.name}
      href={(s) => `#/build/samples/${encodeURIComponent(s.id)}`}
      columns={[
        { key: 'source', label: 'from', value: (s) => s.source ?? 'pasted' },
        { key: 'records', label: 'records', value: (s) => s.records },
        {
          key: 'captured',
          label: 'captured',
          value: (s) => capturedAt(s) ?? 0,
          text: (s) => (capturedAt(s) === undefined ? '' : dateTime(capturedAt(s)! / 1000)),
        },
      ]}
      anchor={(s) => `sample-${encodeURIComponent(s.id)}`}
      empty="No samples yet. Paste some records or upload a file; a pipeline is previewed against one."
    >
      {#snippet toolbar()}
        <Button class="primary" onclick={() => (adding = true)} disabled={saving.on ? BUSY : ''}
          >+ Add sample</Button
        >
      {/snippet}
      {#snippet rowActions(s)}
        <a class="pick" href={`#/build/pipelines/for/${encodeURIComponent(s.id)}`}
          >Run in a pipeline</a
        >
        <Button class="pick" onclick={() => download(s)}>Download</Button>
        {#if !readOnly}
          {#if areas.length > 1}
            <Button
              class="pick"
              onclick={() => (moving = { part: 'sample', id: s.id, name: s.name })}
              disabled={saving.on ? BUSY : ''}>Move to&hellip;</Button
            >
          {/if}
          <Button class="pick remove" onclick={() => remove(s)} disabled={saving.on ? BUSY : ''}
            >Delete</Button
          >
        {/if}
      {/snippet}
      <!-- The list has only this scope's own samples. -->
      {#snippet sharedActions()}{/snippet}
    </ObjectList>
  {/if}
</SectionShell>

<style>
  .warn {
    color: var(--warn);
  }
</style>
