<!--
  Picks a certificate from the list on Admin -> Certificates by name. Its add
  link opens the upload there and comes back here once it is added. The note
  reads the newest version's leaf beside the name: the one a worker presents.
-->
<script module lang="ts">
  /** What a certificate is picked for: a server's, a client's, or signing for IAM Roles Anywhere. */
  export type Use = 'server' | 'client' | 'signing';

  /** Why a worker refuses a certificate for each use, shown when one is picked anyway. */
  const REFUSED: Record<Use, string> = {
    server:
      'This certificate cannot be used for a server: its Extended Key Usage or Key Usage does not permit server authentication.',
    client:
      "This certificate cannot be used as a client's: its Extended Key Usage or Key Usage does not permit client authentication.",
    signing:
      'This certificate cannot sign: its Key Usage leaves out Digital Signature, which IAM Roles Anywhere requires.',
  };
</script>

<script lang="ts">
  import type { Snippet } from 'svelte';
  import Field from './Field.svelte';
  import { reported } from './errors.svelte';
  import { listCertificates, type CertificateDto } from './api';
  import { holdsSomewhere } from './access';
  import { expiry } from './time';

  let {
    value = $bindable(),
    label = 'Certificate',
    note,
    help,
    field,
    warning = null,
    optional = false,
    required = false,
    usableAs,
  }: {
    value: string | undefined;
    label?: string;
    /** What the chosen certificate must carry, for the page that knows. */
    note?: Snippet;
    help?: Snippet | string;
    /** The setting's name in the file, for its save errors (`Field`). */
    field?: string;
    /** What to say under the field while nothing is chosen, for a choice that should not stay empty. */
    warning?: string | null;
    /** Offers "none", for a choice that may present nothing. */
    optional?: boolean;
    /** Set where the save refuses the picker left empty: the field then shows a `*` after its name and is marked
     * required to assistive technology, as `Field`'s `required` does. */
    required?: boolean;
    /** What the certificate is used for. Every certificate is offered; one a worker would refuse for that use shows
     * why under the field. */
    usableAs: Use;
  } = $props();

  /** `undefined` until the list arrives, so a name it does not hold is not offered as missing before then. */
  let certificates: CertificateDto[] | undefined = $state();
  if (holdsSomewhere('editor'))
    listCertificates()
      .then((listed) => (certificates = listed))
      .catch(reported);

  const usable = (c: CertificateDto) =>
    ({ server: c.forServers, client: c.forClients, signing: c.forSigning })[usableAs];
  const entry = $derived(certificates?.find((c) => c.name === value));
  const chosen = $derived(entry?.chain[0]);
  const refused = $derived(entry && !usable(entry) ? REFUSED[usableAs] : null);
</script>

{#snippet shownNote()}
  {#if chosen}
    {chosen.names.join(', ') || chosen.subject} · {expiry(chosen.notAfterMillis)}
  {:else if note}
    {@render note()}
  {/if}
  {#if chosen || note}&mdash;{/if}
  <a href="#/admin/certificates/new">add a certificate</a>
{/snippet}

<Field {label} {help} {field} {optional} {required} {warning} error={refused} note={shownNote}>
  <select bind:value>
    {#if optional}
      <option value={undefined}>none</option>
    {:else}
      <option value={undefined} disabled>choose one</option>
    {/if}
    {#each certificates ?? [] as c (c.name)}
      <option value={c.name}>{c.name}</option>
    {/each}
    {#if value !== undefined && certificates && !entry}
      <option {value}>{value} (not listed)</option>
    {/if}
  </select>
</Field>

<style>
  select {
    width: 100%;
  }
</style>
