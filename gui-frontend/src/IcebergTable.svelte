<!--
  Where an Iceberg source's or destination's table is and how its catalog is
  signed in to. `show` picks the half: the table, or how its storage is signed
  in to and reached, which sits under the form's Advanced. Mutates `value` in
  place; the page's Save commits.
-->
<script lang="ts">
  import Field from './Field.svelte';
  import Nested from './Nested.svelte';
  import UrlField from './UrlField.svelte';
  import ConnectorAccess from './ConnectorAccess.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import type { IcebergTable } from './api/types';
  import {
    SIGN_INS,
    SIGNING_NAMES,
    catalogRefusal,
    namespaceRefusal,
    regionRefusal,
    setSignIn,
    signInOf,
    signingNameRefusal,
    type CatalogSignIn,
  } from './iceberg';

  let {
    value: d,
    show,
    overriddenBy,
  }: {
    value: IcebergTable;
    show: 'table' | 'advanced';
    /** The metadata field that names another table for a record, where one can. */
    overriddenBy?: string;
  } = $props();

  const signIn = $derived(signInOf(d));

  /** An empty text box unsets the field rather than naming `""`. */
  const optional = (v: string) => (v.trim() === '' ? undefined : v);
</script>

{#if show === 'table'}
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
    <Field
      required
      field="namespace"
      label="namespace"
      error={namespaceRefusal(d.namespace) ?? null}
    >
      {#snippet help()}
        The table's namespace, its levels joined by dots.
      {/snippet}
      <input type="text" bind:value={d.namespace} placeholder="analytics.web" />
    </Field>
    <Field required field="table" label={overriddenBy ? 'default table' : 'table'} {overriddenBy}>
      <input type="text" bind:value={d.table} placeholder="access_log" />
    </Field>
  </div>
  <Field label="catalog sign-in">
    {#snippet help()}
      What it signs in to the catalog with. AWS signatures sign every catalog call for Glue's
      Iceberg endpoint or S3 Tables, with the storage credential under Advanced, else each worker's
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
            <code>glue</code> for Glue's Iceberg endpoint, <code>s3tables</code> for S3 Tables.
            Calls are signed for the region the catalog's AWS address names, else its
            <code>region</code>.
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
{:else}
  <ConnectorAccess store="iceberg" value={d} show="credential" />
  <ConnectorAccess
    store="iceberg"
    value={d}
    show="advanced"
    errors={{ region: regionRefusal(d) }}
  />
{/if}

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
