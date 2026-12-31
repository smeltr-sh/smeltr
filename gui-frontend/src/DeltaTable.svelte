<!--
  Where a Delta source's or destination's table is, by its location or as a
  Unity Catalog table, and how its storage is signed in to. `show` picks the
  half: the table, or where its storage is reached, which sits under the form's
  Advanced. Mutates `value` in place; the page's Save commits.
-->
<script lang="ts">
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import UrlField from './UrlField.svelte';
  import ConnectorAccess from './ConnectorAccess.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import type { DeltaTable } from './api/types';
  import {
    TABLE_NAMINGS,
    catalogTableRefusal,
    clientIdRefusal,
    endpointRefusal,
    locationRefusal,
    namingOf,
    setNaming,
    workspaceRefusal,
    type TableNaming,
  } from './delta';

  let {
    value: d,
    show,
    overriddenBy,
  }: {
    value: DeltaTable;
    show: 'table' | 'advanced';
    /** The metadata field that names another table for a record, where one can. */
    overriddenBy?: string;
  } = $props();

  const naming = $derived(namingOf(d));

  /** An empty text box unsets the field rather than naming `""`. */
  const optional = (v: string) => (v.trim() === '' ? undefined : v);
</script>

{#if show === 'table'}
  <Field label="table named by">
    {#snippet help()}
      The table's location, or a Unity Catalog table, which gives the location and the storage
      credentials.
    {/snippet}
    <select value={naming} onchange={(e) => setNaming(d, e.currentTarget.value as TableNaming)}>
      {#each Object.entries(TABLE_NAMINGS) as [choice, label] (choice)}
        <option value={choice}>{label}</option>
      {/each}
    </select>
  </Field>
  <Nested>
    {#if d.unityCatalog}
      <UrlField
        required
        field="unityCatalog.workspace"
        label="workspace"
        bind:value={d.unityCatalog.workspace}
        sends
        error={workspaceRefusal(d.unityCatalog.workspace) ?? null}
        placeholder="https://dbc-1234.cloud.databricks.com"
      >
        {#snippet help()}
          The Databricks workspace's address, and nothing after its host.
        {/snippet}
      </UrlField>
      <Field
        required
        field="unityCatalog.table"
        label={overriddenBy ? 'default table' : 'table'}
        {overriddenBy}
        error={catalogTableRefusal(d.unityCatalog.table) ?? null}
      >
        {#snippet help()}
          Name the external table as catalog.schema.table, for example main.web.access_log.
        {/snippet}
        <input type="text" bind:value={d.unityCatalog.table} placeholder="main.web.access_log" />
      </Field>
      <Field optional field="region" label="region">
        {#snippet help()}
          The region of the table's S3 bucket.
        {/snippet}
        <input
          type="text"
          value={d.region ?? ''}
          oninput={(e) => (d.region = optional(e.currentTarget.value))}
          placeholder="us-west-2"
        />
      </Field>
      <Field
        required
        field="unityCatalog.clientId"
        label="client id"
        error={clientIdRefusal(d.unityCatalog.clientId) ?? null}
      >
        {#snippet help()}
          The OAuth client id of the service principal it signs in as.
        {/snippet}
        <input type="text" bind:value={d.unityCatalog.clientId} />
      </Field>
      <Field required field="unityCatalog.clientSecret" label="client secret">
        {#snippet help()}
          The secret holding the service principal's OAuth secret.
        {/snippet}
        <SecretRefInput
          accepts={['text']}
          value={d.unityCatalog.clientSecret}
          label="client secret"
          onchange={(v) => {
            if (d.unityCatalog) d.unityCatalog.clientSecret = v ?? '';
          }}
        />
      </Field>
    {:else}
      <Field
        required
        field="location"
        label="location"
        error={locationRefusal(d.location ?? '') ?? null}
      >
        {#snippet help()}
          The table's location: s3://bucket/path, gs://bucket/path or
          abfss://container@account.dfs.core.windows.net/path.
        {/snippet}
        <input type="text" bind:value={d.location} placeholder="s3://lake/tables/access_log" />
      </Field>
    {/if}
  </Nested>
  {#if naming === 'location'}
    <ConnectorAccess store="s3" value={d} show="credential" />
  {/if}
{:else if naming === 'unityCatalog'}
  <UrlField
    field="endpoint"
    label="endpoint"
    bind:value={d.endpoint}
    sends
    optional
    error={endpointRefusal(d) ?? null}
    placeholder="https://s3.amazonaws.com"
  >
    {#snippet help()}
      An S3-compatible service's address. Left empty, AWS.
    {/snippet}
  </UrlField>
{:else}
  <ConnectorAccess store="s3" value={d} show="advanced" errors={{ endpoint: endpointRefusal(d) }} />
{/if}

<style>
  input,
  select {
    font-family: var(--mono);
  }
</style>
