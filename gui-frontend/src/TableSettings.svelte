<!--
  The Table section of a table destination's form: how a created table is
  partitioned, what the destination writes of an object's other keys, whether
  it creates a missing table, and whether it adds the record's new fields to
  the table as columns. The two switches are on unless the form turns them
  off, so the config names a switch only when it is off. Mutates `value` in
  place.
-->
<script lang="ts" module>
  import type { OtherKeys, TableChanges } from './api';

  type TableShape = TableChanges & OtherKeys & { partitionBy?: string[] };

  /** True when any setting inside is away from its default; it drives the header's marker. */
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
    partitionError = false,
    children,
  }: {
    value: TableShape;
    /** Whether `children` shows a refusal, which opens the section. */
    partitionError?: boolean;
    /** The destination's own partition by field. */
    children: Snippet;
  } = $props();
</script>

<Advanced label="Table" modified={tableModified(d)} errors={partitionError ? 1 : 0}>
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
      Adds a column to the table for each field of the record that the table lacks. When off, the
      table's columns are never changed, and the destination refuses to start while the record has a
      field the table lacks.
    {/snippet}
    <Toggle
      bind:checked={
        () => d.evolveSchema !== false, (on) => (d.evolveSchema = on ? undefined : false)
      }
      ariaLabel="evolve schema"
    />
  </Field>
</Advanced>
