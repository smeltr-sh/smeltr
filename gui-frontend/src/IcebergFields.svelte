<!--
  An Iceberg destination's form: its table and catalog (`IcebergTable`). Under
  Advanced: how a table it creates is shaped, how storage is signed in to and
  reached, and the delivery limits. Mutates `value` in place; the page's Save
  commits.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import TableSettings, { tableModified } from './TableSettings.svelte';
  import TableDelivery, { tableDeliveryModified } from './TableDelivery.svelte';
  import Field from './Field.svelte';
  import Toggle from './Toggle.svelte';
  import IcebergTable from './IcebergTable.svelte';
  import TlsFields from './TlsFields.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import {
    inS3Tables,
    partitionRefusal,
    regionRefusal,
    storageModified,
    type IcebergDestination,
  } from './iceberg';

  let { value: d }: { value: IcebergDestination } = $props();

  const partitionError = $derived(
    (d.partitionBy ?? []).map(partitionRefusal).find((r) => r !== undefined),
  );
</script>

<IcebergTable value={d} show="table" overriddenBy="__destination.table" />
<TlsFields value={d} farEnd="destination" />
<Advanced
  modified={tableModified(d) ||
    d.formatVersion !== undefined ||
    d.countDistinctValues === false ||
    storageModified(d) ||
    tableDeliveryModified(d)}
  errors={(partitionError !== undefined ? 1 : 0) + (regionRefusal(d) ? 1 : 0)}
>
  <TableSettings value={d} inS3Tables={inS3Tables(d)}>
    <Field optional field="partitionBy" label="partition by" group error={partitionError ?? null}>
      {#snippet help()}
        How a table it creates is partitioned: a column, or <code>year</code>, <code>month</code>,
        <code>day</code> or <code>hour</code> of one, or <code>bucket(n, column)</code> or
        <code>truncate(width, column)</code>. A table that exists keeps its own. Default none: an
        unpartitioned table.
      {/snippet}
      <TokenListInput
        bind:values={
          () => d.partitionBy ?? [],
          (terms) => {
            if (terms.length > 0) d.partitionBy = terms;
            else delete d.partitionBy;
          }
        }
        comma={false}
        placeholder="day(ts)"
      />
    </Field>
    <Field field="formatVersion" label="format version">
      {#snippet help()}
        Choose <code>3</code> only if every tool that reads the table supports Iceberg format
        version 3. Tables this destination creates take this version. Existing tables keep their
        own. In a version 3 table, a new column for a variant has Iceberg's <code>variant</code> type.
        In a version 2 table, it holds JSON text.
      {/snippet}
      <select
        value={d.formatVersion ?? 2}
        onchange={(e) => {
          if (e.currentTarget.value === '3') d.formatVersion = 3;
          else delete d.formatVersion;
        }}
      >
        <option value={2}>2</option>
        <option value={3}>3</option>
      </select>
    </Field>
  </TableSettings>
  <Field optional field="countDistinctValues" label="count distinct values">
    {#snippet help()}
      Leave this on to help query engines run joins faster. A distinct-value count estimates how
      many different values a column contains. A query engine can use the counts to choose the order
      in which it joins tables. Turn this off if no query engine uses them.
    {/snippet}
    <Toggle
      bind:checked={
        () => d.countDistinctValues !== false,
        (on) => (d.countDistinctValues = on ? undefined : false)
      }
      ariaLabel="count distinct values"
    />
  </Field>
  <IcebergTable value={d} show="advanced" />
  <TableDelivery value={d} calls="the store or the catalog" commit="a snapshot" />
</Advanced>
