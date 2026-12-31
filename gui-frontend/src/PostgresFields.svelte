<!--
  A PostgreSQL destination's form: where it connects, and the table it writes, which must exist.
  Under Advanced: what it writes of an object's other keys, and its delivery limits. Mutates
  `value` in place; the page's Save commits.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import Field from './Field.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import RequestDelivery, { requestDeliveryModified } from './RequestDelivery.svelte';
  import SqlConnectionFields from './SqlConnectionFields.svelte';
  import type { DestinationDto } from './api/types';

  let { value: d }: { value: Extract<DestinationDto, { type: 'postgres' }> } = $props();
</script>

<SqlConnectionFields value={d} defaultPort={5432} farEnd="destination">
  {#snippet userHelp()}
    Give this user INSERT on the table and USAGE on its schema, and nothing more. Each worker reads
    the table's columns and never changes them.
  {/snippet}
</SqlConnectionFields>
<Field required field="table" label="table">
  {#snippet help()}
    Create the table first. Each worker writes every field of a record to the column of the same
    name, and refuses a record with a field that has no column. Enter it as schema.table.
  {/snippet}
  <input type="text" bind:value={d.table} placeholder="public.access_log" />
</Field>
<Advanced
  label="Advanced"
  modified={d.otherKeys !== undefined ||
    d.otherKeysColumn !== undefined ||
    requestDeliveryModified(d, 'maxRequestBytes', 0)}
>
  <OtherKeysField value={d} each={false} />
  <RequestDelivery value={d} requests="Transactions" />
</Advanced>

<style>
  input {
    font-family: var(--mono);
  }
</style>
