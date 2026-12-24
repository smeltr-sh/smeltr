<!--
  The table settings that open a table destination's Advanced section: how a
  created table is partitioned, what the destination writes of an object's
  other keys, whether it creates a missing table, whether it adds the
  record's new fields to the table as columns, whether it maintains the
  table after each commit, and while it does, how much sorted data one merge
  takes. The three switches are on unless the form turns them off, so the
  config names a switch only when it is off.
  Mutates `value` in place.
-->
<script lang="ts" module>
  import type { OtherKeys, TableChanges } from './api';
  import type { ByteCount } from './bytes';

  type TableShape = TableChanges &
    OtherKeys & { partitionBy?: string[]; maxObjectBytes?: ByteCount };

  /** Returns whether a table setting differs from its default, for the Advanced header's marker. */
  export function tableModified(d: TableShape): boolean {
    return (
      (d.partitionBy?.length ?? 0) > 0 ||
      d.otherKeys !== undefined ||
      d.otherKeysColumn !== undefined ||
      d.autoCreate === false ||
      d.evolveSchema === false ||
      d.maintainTable === false ||
      d.sortedFileClusterBytes !== undefined
    );
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import Nested from './Nested.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import Toggle from './Toggle.svelte';
  import { LIMITS } from './api';
  import { byteCount } from './bytes';

  let {
    value: d,
    children,
  }: {
    value: TableShape;
    /** The destination's own partition by field. */
    children: Snippet;
  } = $props();
</script>

{@render children()}
<OtherKeysField value={d} />
<Field optional field="autoCreate" label="auto-create">
  {#snippet help()}
    Creates the table from the route's record when the table does not exist. When off, the
    destination refuses to start until the table exists.
  {/snippet}
  <Toggle
    bind:checked={() => d.autoCreate !== false, (on) => (d.autoCreate = on ? undefined : false)}
    ariaLabel="auto-create"
  />
</Field>
<Field optional field="evolveSchema" label="evolve schema">
  {#snippet help()}
    Adds a column to the table for each field of the record that the table lacks. For Iceberg, it
    also adds the bloom filters that your pipelines name, and their sort order to a table that never
    had one. When off, an existing table gets no new columns, bloom filters or sort order, and the
    destination refuses to start while the record has a field the table lacks.
  {/snippet}
  <Toggle
    bind:checked={() => d.evolveSchema !== false, (on) => (d.evolveSchema = on ? undefined : false)}
    ariaLabel="evolve schema"
  />
</Field>
<Field optional field="maintainTable" label="maintain table">
  {#snippet help()}
    Turn this off if another tool maintains the table. Smeltr still writes Delta checkpoints when
    this setting is off. Smeltr assigns one worker in the group to maintain each table.
    <ul>
      <li>
        Iceberg: expires old snapshots every hour, according to the table's retention settings.
      </li>
      <li>Delta: deletes old log entries every hour.</li>
      <li>
        Both: compacts small files every hour, and removes files the table no longer uses once a
        day.
      </li>
    </ul>
  {/snippet}
  <Toggle
    bind:checked={
      () => d.maintainTable !== false,
      (on) => {
        d.maintainTable = on ? undefined : false;
        if (!on) delete d.sortedFileClusterBytes;
      }
    }
    ariaLabel="maintain table"
  />
</Field>
{#if d.maintainTable !== false}
  <Nested>
    <Field optional field="sortedFileClusterBytes" label="sorted file cluster size">
      {#snippet help()}
        This has no effect on a table without a sort order. Raise this so that queries that filter
        on a table's sort order can skip more files. A sorted file cluster is the files that Smeltr
        writes when table maintenance merges small files, with their rows in order from one file to
        the next. It is smaller than this setting when memory runs short. A value below the table's
        target file size counts as the target file size. The default is the size of the worker's
        memory for table maintenance, up to 16 GiB.
      {/snippet}
      <LimitedInput
        bytes
        value={d.sortedFileClusterBytes}
        limit={{ min: byteCount(d.maxObjectBytes, LIMITS.maxObjectBytes.default) }}
        onchange={(n) => (d.sortedFileClusterBytes = n)}
      />
    </Field>
  </Nested>
{/if}
