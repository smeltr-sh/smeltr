<!--
  Where an SQL source or destination connects, and as whom: its server, database, user, password
  and TLS. Mutates `value` in place.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import Nested from './Nested.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import TlsFields from './TlsFields.svelte';
  import type { SqlConnection } from './api';

  let {
    value,
    defaultPort,
    farEnd,
    fingerprints = true,
    userHelp,
  }: {
    value: SqlConnection;
    /** The port the database listens on when none is named. */
    defaultPort: number;
    farEnd: 'source' | 'destination';
    /** Whether the connector can check a server's fingerprint. */
    fingerprints?: boolean;
    /** What the user may do there. */
    userHelp: Snippet;
  } = $props();
</script>

<div class="pair">
  <Field required field="host" label="host">
    <input type="text" bind:value={value.host} placeholder="db.internal" />
  </Field>
  <Field optional field="port" label="port">
    <LimitedInput
      value={value.port}
      limit={{ min: 1, max: 65535, default: defaultPort }}
      onchange={(n) => (value.port = n)}
    />
  </Field>
</div>
<div class="pair">
  <Field required field="database" label="database">
    <input type="text" bind:value={value.database} />
  </Field>
  <Field required field="user" label="user" help={userHelp}>
    <input type="text" bind:value={value.user} />
  </Field>
</div>
<Field optional field="password" label="password" group>
  <SecretRefInput
    accepts={['text']}
    value={value.password}
    label="password"
    onchange={(v) => (value.password = v === '' ? undefined : v)}
  />
</Field>
<Field field="tls" label="TLS">
  <select
    value={value.tls ?? 'require'}
    onchange={(e) => {
      const v = e.currentTarget.value as 'require' | 'disable';
      value.tls = v === 'require' ? undefined : v;
      if (v === 'disable') {
        value.certificate = undefined;
        value.trustedAuthorities = undefined;
        value.trustedFingerprints = undefined;
        value.trustPublic = undefined;
      }
    }}
  >
    <option value="require">require &mdash; encrypted, the server verified</option>
    <option value="disable">disable &mdash; everything in the clear, the password too</option>
  </select>
</Field>
{#if (value.tls ?? 'require') === 'require'}
  <Nested>
    <TlsFields {value} {farEnd} {fingerprints} />
  </Nested>
{/if}

<style>
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }

  input,
  select {
    font-family: var(--mono);
  }
</style>
