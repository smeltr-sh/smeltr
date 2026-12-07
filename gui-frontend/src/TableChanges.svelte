<!--
  The Table changes section of a table destination's form: whether it creates
  a missing table, and whether it adds the record's new fields to the table
  as columns. Both are on unless the destination turns them off, so the
  config names one only when it is off. Mutates `value` in place.
-->
<script lang="ts" module>
  import type { TableChanges } from './api';

  /** Drives the header's marker: either setting turned off. */
  export function tableChangesModified(d: TableChanges): boolean {
    return d.autoCreate === false || d.evolveSchema === false;
  }
</script>

<script lang="ts">
  import Advanced from './Advanced.svelte';
  import Field from './Field.svelte';
  import Toggle from './Toggle.svelte';

  let {
    value: d,
    creates = true,
  }: {
    value: TableChanges;
    /** Whether this destination can create its table at all: a Unity Catalog table must exist. */
    creates?: boolean;
  } = $props();

  /** On is the default, so on leaves the setting out of the config. */
  const set = (key: keyof TableChanges) => (on: boolean) => {
    if (on) delete d[key];
    else d[key] = false;
  };
</script>

<Advanced label="Table changes" modified={tableChangesModified(d)}>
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
