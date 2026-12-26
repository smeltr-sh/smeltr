<!--
  A Delta or Iceberg source's form: its table (`DeltaTable` or `IcebergTable`), where it starts, and the table's
  columns, which Read columns has a worker in its group read. Under Advanced: what it sends of rewritten files, how
  often it looks for commits, and where the table's storage is reached.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import Button, { BUSY } from './Button.svelte';
  import DeltaTable from './DeltaTable.svelte';
  import Field from './Field.svelte';
  import IcebergTable from './IcebergTable.svelte';
  import InlineError from './InlineError.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import SourceColumns, { shownColumns } from './SourceColumns.svelte';
  import StartAt from './StartAt.svelte';
  import TlsFields from './TlsFields.svelte';
  import { LIMITS, type SourceDto } from './api';
  import { ColumnRun, seconds } from './columnRun.svelte';
  import * as delta from './delta';
  import * as iceberg from './iceberg';
  import type { TableSource } from './sources';
  import { fieldsAfter } from './sql';

  let { source }: { source: TableSource } = $props();

  const run = new ColumnRun('Read columns', (columns) => {
    source.fields = fieldsAfter(source.fields, columns);
    return columns;
  });
  let storageModified = $derived(
    source.type === 'delta' ? delta.storageModified(source) : iceberg.storageModified(source),
  );
  let advancedRefusal = $derived(
    source.type === 'delta' ? delta.endpointRefusal(source) : iceberg.regionRefusal(source),
  );
  let columns = $derived(shownColumns(run.columns, source.fields));
</script>

{@render table('table')}
<TlsFields value={source} farEnd="source" />

<StartAt
  bind:start={source.start}
  label="start at"
  fallback="earliest"
  time={{
    option: 'an ingest timestamp',
    label: 'ingest timestamp',
    help: "When the rows were committed to the table, not a time in the rows. It is in your browser's time zone.",
  }}
>
  {#snippet help()}
    Where the source starts the first time it runs.
    <ul>
      <li><code>earliest</code>: every row in the table now, then each new commit.</li>
      <li><code>latest</code>: only rows committed after the source first starts.</li>
      <li>
        <code>an ingest timestamp</code>: rows committed at that time or later. If the table no
        longer keeps its history back to that time, the source reads every row in the table now.
      </li>
    </ul>
  {/snippet}
</StartAt>

<div class="run">
  <Button
    type="button"
    onclick={() => void run.read($state.snapshot(source) as SourceDto)}
    disabled={run.running ? BUSY : ''}>Read columns</Button
  >
  {#if run.running}
    <Button type="button" onclick={() => void run.capture.stop()}>Stop</Button>
  {/if}
  <span class="dim">
    {#if run.running}
      {run.progress}
    {:else if run.ran}
      {run.ran.rows.length} rows from {run.ran.worker || '?'} in {seconds(run.ran.ms)}{run.capture
        .status?.stopped
        ? ', stopped'
        : ''}
    {/if}
  </span>
</div>
{#if run.error}
  <InlineError callout>
    <strong>Read columns failed.</strong>
    {run.error}{#if run.failed?.worker}{' '}(worker {run.failed.worker}){/if}
  </InlineError>
{/if}

{#if columns.length > 0}
  <SourceColumns bind:fields={source.fields} {columns} rows={run.ran?.rows ?? []}>
    {#snippet help()}Names and types come from the table. ▾ changes a type or turns a column off.{/snippet}
  </SourceColumns>
{/if}

<Advanced
  label="Advanced"
  modified={source.rewrittenFiles !== undefined ||
    source.pollIntervalSecs !== undefined ||
    storageModified}
  errors={advancedRefusal ? 1 : 0}
>
  <Field field="rewrittenFiles" label="rewritten files">
    {#snippet help()}
      {#if source.type === 'delta'}
        This setting applies only when row tracking is off for the table and the commit has no
        change data files.
      {:else}
        This setting applies only when the table's format version is below 3.
      {/if}
      When a commit rewrites a file, the new file can mix rows that the commit changed or added with rows
      that it did not.
      <ul>
        <li>
          <code>read</code>: sends every row of the new file. Rows that the commit did not change
          are sent again.
        </li>
        <li>
          <code>skip</code>: sends no rows of the new file. Rows that the commit changed or added in
          it are missed.
        </li>
      </ul>
      {#if source.type === 'delta'}When row tracking is on or the commit has change data files{:else}Starting
        with format version 3{/if}, the source sends only the rows that the commit changed or added.
    {/snippet}
    <select
      bind:value={
        () => source.rewrittenFiles ?? 'read',
        (v) => (source.rewrittenFiles = v === 'read' ? undefined : v)
      }
    >
      <option value="read">read</option>
      <option value="skip">skip</option>
    </select>
  </Field>
  <Field optional field="pollIntervalSecs" label="poll interval seconds">
    {#snippet help()}
      Seconds from the start of one check for new commits to the start of the next.
    {/snippet}
    <LimitedInput
      value={source.pollIntervalSecs}
      limit={LIMITS.pollIntervalSecs}
      onchange={(n) => (source.pollIntervalSecs = n)}
    />
  </Field>
  {@render table('advanced')}
</Advanced>

{#snippet table(show: 'table' | 'advanced')}
  {#if source.type === 'delta'}
    <DeltaTable value={source} {show} />
  {:else}
    <IcebergTable value={source} {show} />
  {/if}
{/snippet}

<style>
  select {
    font-family: var(--mono);
  }

  .run {
    display: flex;
    gap: 0.6rem;
    align-items: center;
  }

  .dim {
    color: var(--dim);
    font-size: var(--text-note);
  }
</style>
