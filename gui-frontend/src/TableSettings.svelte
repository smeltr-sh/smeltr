<!--
  The table settings that open a table destination's Advanced section: how a
  created table is partitioned, how a table is sorted, what the destination writes of an object's
  other keys, whether it creates a missing table, whether it adds the
  record's new fields to the table as columns, and whether it maintains the
  table after each commit. The three switches are on unless
  the form turns them off, so the config names a switch only when it is off.
  Mutates `value` in place.
-->
<script lang="ts" module>
  import type { OtherKeys, TableChanges } from './api';

  type TableShape = TableChanges & OtherKeys & { partitionBy?: string[]; sortOrder?: string[] };

  /** Returns whether a table setting differs from its default, for the Advanced header's marker. */
  export function tableModified(d: TableShape): boolean {
    return (
      (d.partitionBy?.length ?? 0) > 0 ||
      (d.sortOrder?.length ?? 0) > 0 ||
      d.otherKeys !== undefined ||
      d.otherKeysColumn !== undefined ||
      d.autoCreate === false ||
      d.evolveSchema === false ||
      d.maintainTable === false
    );
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import Toggle from './Toggle.svelte';
  import TokenListInput from './TokenListInput.svelte';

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
<Field optional field="sortOrder" label="sort order" group>
  {#snippet help()}
    List the columns to sort each file by. Put first the column that most of your queries filter on.
    A pipeline that sets <code>__destination.sortOrder</code> uses its own columns instead. A table that
    already has a sort order keeps it.
  {/snippet}
  <TokenListInput
    bind:values={
      () => d.sortOrder ?? [], (columns) => (d.sortOrder = columns.length > 0 ? columns : undefined)
    }
    placeholder="host"
  />
</Field>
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
    also adds the bloom filters that your pipelines name, and gives the sort order to a table that
    never had one. When off, an existing table gets no new columns, bloom filters or sort order, and
    the destination refuses to start while the record has a field the table lacks.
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
      () => d.maintainTable !== false, (on) => (d.maintainTable = on ? undefined : false)
    }
    ariaLabel="maintain table"
  />
</Field>
