<!--
  A Delta destination's form: where its table is and how its storage is signed
  in to (`DeltaTable`). Under Advanced: how a table it creates is shaped, where
  its storage is reached, and the delivery limits. Mutates `value` in place; the page's Save commits.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import TableSettings, { tableModified } from './TableSettings.svelte';
  import TableDelivery, { tableDeliveryModified } from './TableDelivery.svelte';
  import Field from './Field.svelte';
  import DeltaTable from './DeltaTable.svelte';
  import TlsFields from './TlsFields.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import {
    endpointRefusal,
    partitionRefusal,
    storageModified,
    type DeltaDestination,
  } from './delta';

  let { value: d }: { value: DeltaDestination } = $props();
</script>

<DeltaTable value={d} show="table" overriddenBy="__destination.table" />
<TlsFields value={d} farEnd="destination" />
<Advanced
  modified={tableModified(d) || storageModified(d) || tableDeliveryModified(d)}
  errors={(partitionRefusal(d.partitionBy ?? []) !== undefined ? 1 : 0) +
    (endpointRefusal(d) ? 1 : 0)}
>
  <TableSettings value={d}>
    <Field
      optional
      field="partitionBy"
      label="partition by"
      group
      error={partitionRefusal(d.partitionBy ?? []) ?? null}
    >
      {#snippet help()}
        The columns a table it creates is partitioned by, each a top-level column of the record. A
        table that exists keeps its own. Default none: an unpartitioned table.
      {/snippet}
      <TokenListInput
        bind:values={
          () => d.partitionBy ?? [],
          (columns) => {
            if (columns.length > 0) d.partitionBy = columns;
            else delete d.partitionBy;
          }
        }
        placeholder="host"
      />
    </Field>
  </TableSettings>
  <DeltaTable value={d} show="advanced" />
  <TableDelivery value={d} calls="the store" commit="a version to the table's log" />
</Advanced>
