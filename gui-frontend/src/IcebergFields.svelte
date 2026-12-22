<!--
  An Iceberg destination's form: the catalog and the table it writes, and how
  it signs in to the catalog. Under Advanced: how a table it creates is shaped,
  how storage is signed in to and reached, and the delivery limits. Mutates
  `value` in place; the page's Save commits.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import TableSettings, { tableModified } from './TableSettings.svelte';
  import TableDelivery, { tableDeliveryModified } from './TableDelivery.svelte';
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import UrlField from './UrlField.svelte';
  import TlsFields from './TlsFields.svelte';
  import ConnectorAccess from './ConnectorAccess.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import {
    SIGN_INS,
    SIGNING_NAMES,
    catalogRefusal,
    namespaceRefusal,
    partitionRefusal,
    regionRefusal,
    setSignIn,
    signInOf,
    signingNameRefusal,
    storageModified,
    type CatalogSignIn,
    type IcebergDestination,
  } from './iceberg';

  let { value: d }: { value: IcebergDestination } = $props();

  const signIn = $derived(signInOf(d));
  const partitionError = $derived(
    (d.partitionBy ?? []).map(partitionRefusal).find((r) => r !== undefined),
  );

  /** An empty text box unsets the field rather than naming `""`. */
  const optional = (v: string) => (v.trim() === '' ? undefined : v);
</script>

<UrlField
  required
  field="catalog"
  label="catalog"
  bind:value={d.catalog}
  sends
  error={catalogRefusal(d) ?? null}
  placeholder="https://polaris.example.com/api/catalog"
>
  {#snippet help()}
    The REST catalog's base address, before <code>/v1</code>.
  {/snippet}
</UrlField>
<Field optional field="warehouse" label="warehouse">
  {#snippet help()}
    The warehouse the catalog serves the table from.
  {/snippet}
  <input
    type="text"
    value={d.warehouse ?? ''}
    oninput={(e) => (d.warehouse = optional(e.currentTarget.value))}
    placeholder="the catalog's default"
  />
</Field>
<div class="pair">
  <Field required field="namespace" label="namespace" error={namespaceRefusal(d.namespace) ?? null}>
    {#snippet help()}
      The table's namespace, its levels joined by dots.
    {/snippet}
    <input type="text" bind:value={d.namespace} placeholder="analytics.web" />
  </Field>
  <Field required field="table" label="default table" overriddenBy="__destination.table">
    <input type="text" bind:value={d.table} placeholder="access_log" />
  </Field>
</div>
<Field label="catalog sign-in">
  {#snippet help()}
    What it signs in to the catalog with. AWS signatures sign every catalog call for Glue's Iceberg
    endpoint or S3 Tables, with the storage credential under Advanced, else each worker's
    credentials.
  {/snippet}
  <select value={signIn} onchange={(e) => setSignIn(d, e.currentTarget.value as CatalogSignIn)}>
    {#each Object.entries(SIGN_INS) as [choice, label] (choice)}
      <option value={choice}>{label}</option>
    {/each}
  </select>
</Field>
{#if signIn !== 'none'}
  <Nested>
    {#if signIn === 'token'}
      <Field required field="token" label="token">
        {#snippet help()}
          The secret holding a bearer token for the catalog.
        {/snippet}
        <SecretRefInput
          accepts={['text']}
          value={d.token}
          label="token"
          onchange={(v) => (d.token = v ?? '')}
        />
      </Field>
    {:else if signIn === 'client'}
      <Field required field="clientId" label="client id">
        {#snippet help()}
          The OAuth client it signs in to the catalog as.
        {/snippet}
        <input type="text" bind:value={d.clientId} />
      </Field>
      <Field required field="clientSecret" label="client secret">
        {#snippet help()}
          The secret holding the OAuth client's secret.
        {/snippet}
        <SecretRefInput
          accepts={['text']}
          value={d.clientSecret}
          label="client secret"
          onchange={(v) => (d.clientSecret = v ?? '')}
        />
      </Field>
      <UrlField
        field="tokenUrl"
        label="token URL"
        bind:value={d.tokenUrl}
        sends
        optional
        placeholder="https://auth.example.com/oauth2/token"
      >
        {#snippet help()}
          Where the client's token is obtained. Default: the catalog's own <code
            >/v1/oauth/tokens</code
          >.
        {/snippet}
      </UrlField>
      <Field optional field="scope" label="scope">
        {#snippet help()}
          The scope the client's token is asked for. Use the scope your catalog takes.
        {/snippet}
        <input
          type="text"
          value={d.scope ?? ''}
          oninput={(e) => (d.scope = optional(e.currentTarget.value))}
        />
      </Field>
    {:else if signIn === 'aws'}
      {@const known = (SIGNING_NAMES as readonly string[]).includes(d.signingName ?? '')}
      <Field
        field="signingName"
        label="signing service"
        error={signingNameRefusal(d) ?? regionRefusal(d) ?? null}
      >
        {#snippet help()}
          <code>glue</code> for Glue's Iceberg endpoint, <code>s3tables</code> for S3 Tables. Calls
          are signed for the region the catalog's AWS address names, else its <code>region</code>.
        {/snippet}
        <select value={d.signingName} onchange={(e) => (d.signingName = e.currentTarget.value)}>
          {#each SIGNING_NAMES as name (name)}
            <option value={name}>{name}</option>
          {/each}
          {#if !known}<option value={d.signingName}>{d.signingName}</option>{/if}
        </select>
      </Field>
    {/if}
  </Nested>
{/if}
<TlsFields value={d} farEnd="destination" />
<Advanced
  modified={tableModified(d) ||
    d.formatVersion !== undefined ||
    storageModified(d) ||
    tableDeliveryModified(d)}
  errors={(partitionError !== undefined ? 1 : 0) + (regionRefusal(d) ? 1 : 0)}
>
  <TableSettings value={d}>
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
  <ConnectorAccess store="iceberg" value={d} show="credential" />
  <ConnectorAccess
    store="iceberg"
    value={d}
    show="advanced"
    errors={{ region: regionRefusal(d) }}
  />
  <TableDelivery value={d} calls="the store or the catalog" commit="a snapshot" />
</Advanced>

<style>
  /* The namespace beside the table it holds. */
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }

  code {
    font-family: var(--mono);
    font-size: 0.9em;
  }

  input,
  select {
    font-family: var(--mono);
  }
</style>
