<!--
  The Table section of a table destination's form: the shape of the table it
  writes. How a created table is partitioned, what it writes of an object's
  other keys, whether it creates a missing table, and whether it adds the
  record's new fields to the table as columns. The two switches are on unless
  the destination turns them off, so the config names one only when it is
  off. Mutates `value` in place.
-->
<script lang="ts" module>
  import type { OtherKeys, TableChanges } from './api';

  type TableShape = TableChanges & OtherKeys & { partitionBy?: string[] };

  /** Drives the header's marker: any setting inside away from its default. */
  export function tableModified(d: TableShape): boolean {
    return (
      (d.partitionBy?.length ?? 0) > 0 ||
      d.otherKeys !== undefined ||
      d.otherKeysColumn !== undefined ||
      d.autoCreate === false ||
      d.evolveSchema === false
    );
  }
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Advanced from './Advanced.svelte';
  import Field from './Field.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import Toggle from './Toggle.svelte';

  let {
    value: d,
    creates = true,
    partitionError = false,
    partition,
  }: {
    value: TableShape;
    /** Whether this destination can create its table at all: a Unity Catalog table must exist. */
    creates?: boolean;
    /** Whether `partition` shows a refusal, which opens the section. */
    partitionError?: boolean;
    /** The destination's own partition by field. */
    partition: Snippet;
  } = $props();

  /** On is the default, so on leaves the setting out of the config. */
  const set = (key: keyof TableChanges) => (on: boolean) => {
    if (on) delete d[key];
    else d[key] = false;
  };
</script>

<Advanced label="Table" modified={tableModified(d)} errors={partitionError ? 1 : 0}>
  {@render partition()}
  <OtherKeysField value={d} />
  {#if creates}
    <Field optional field="autoCreate" label="auto-create">
      {#snippet help()}
        Creates the table from the route's record when the table does not exist. When off, the
        destination refuses to start until the table exists.
      {/snippet}
      <Toggle
        bind:checked={() => d.autoCreate !== false, set('autoCreate')}
        ariaLabel="auto-create"
      />
    </Field>
  {/if}
  <Field optional field="evolveSchema" label="evolve schema">
    {#snippet help()}
      Adds a column to the table for each field of the record that the table lacks. When off, the
      table's columns are never changed, and the destination refuses to start while the record has a
      field the table lacks.
    {/snippet}
    <Toggle
      bind:checked={() => d.evolveSchema !== false, set('evolveSchema')}
      ariaLabel="evolve schema"
    />
  </Field>
</Advanced>
