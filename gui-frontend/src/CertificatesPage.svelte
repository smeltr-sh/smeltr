<!--
  The certificate list: each a chain and its private key, kept by the leader
  as a leader-stored secret is. The leader serves a copy of one; a key is
  never shown again once uploaded.

  Opened at #/admin/certificates/new by a chooser's add link, it starts on the
  upload and goes back to that chooser once the certificate is added.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import KeyTypeField from './KeyTypeField.svelte';
  import { Busy } from './busy.svelte';
  import { Load } from './load.svelte';
  import Button, { BUSY, INCOMPLETE } from './Button.svelte';
  import { untrack } from 'svelte';
  import SectionShell from './SectionShell.svelte';
  import PageHeader from './PageHeader.svelte';
  import Field from './Field.svelte';
  import Dialog from './Dialog.svelte';
  import Segmented from './Segmented.svelte';
  import { ask } from './Confirm.svelte';
  import SortButton from './SortButton.svelte';
  import CopyButton from './CopyButton.svelte';
  import { TableSort } from './sort.svelte';
  import {
    listCertificates,
    createCertificate,
    issueCertificate,
    ISSUED_VALIDITY_DAYS,
    replaceCertificate,
    deleteSecret,
    currentVersion,
    type CertificateDto,
    type KeyType,
    DEFAULT_KEY_TYPE,
  } from './api/secrets';
  import { OWN_CERTIFICATE } from './api/leader';
  import { shownFingerprint } from './api/schemas';
  import { ago, expiringSoon, expiry } from './time';

  let { adding: startAdding = false }: { adding?: boolean } = $props();

  let certificates: CertificateDto[] = $state([]);
  const pageLoad = new Load();

  async function load() {
    await pageLoad.run(async () => {
      certificates = await listCertificates();
    });
  }
  load();

  /** The certificate being uploaded or replaced; `name` is null while adding a new one. */
  let editing = $state<{ name: string | null } | null>(
    untrack(() => (startAdding ? { name: null } : null)),
  );
  let newName = $state('');
  let newDescription = $state('');
  let pem = $state('');
  let privateKey = $state('');
  const saving = new Busy();
  /** How a new certificate arrives: pasted, or issued by this leader. */
  let origin = $state<'upload' | 'issued'>('upload');
  const ORIGINS = [
    { value: 'upload' as const, label: 'Upload' },
    { value: 'issued' as const, label: 'Issued by this leader' },
  ];
  let issuedNames = $state('');
  let validityDays = $state(365);
  let keyType = $state<KeyType>(DEFAULT_KEY_TYPE);
  const namesAsked = $derived(
    issuedNames
      .split(/[\s,]+/)
      .map((n) => n.trim())
      .filter((n) => n !== ''),
  );

  function open(name: string | null) {
    editing = { name };
    newName = '';
    newDescription = '';
    pem = '';
    privateKey = '';
    origin = 'upload';
    issuedNames = '';
    validityDays = 365;
    keyType = DEFAULT_KEY_TYPE;
  }

  const nameProblem = (name: string): string | null =>
    certificates.some((c) => c.name === name.trim()) ? `${name.trim()} is taken` : null;

  const issuing = $derived(editing?.name === null && origin === 'issued');

  const canSave = $derived(
    !saving.on &&
      (issuing ? namesAsked.length > 0 : pem.trim() !== '' && privateKey.trim() !== '') &&
      (editing?.name != null || (newName.trim() !== '' && nameProblem(newName) === null)),
  );

  /** Refused while the upload is in flight: closing then would hide whether it landed. */
  function cancel() {
    if (saving.on) return;
    editing = null;
    if (startAdding) history.back();
  }

  async function save() {
    if (!canSave || !editing) return;
    const replacing = editing.name;
    await saving.run(async () => {
      const res = issuing
        ? await issueCertificate(
            newName.trim(),
            newDescription.trim(),
            namesAsked,
            validityDays,
            keyType,
          )
        : replacing === null
          ? await createCertificate(newName.trim(), newDescription.trim(), pem, privateKey)
          : await replaceCertificate(replacing, pem, privateKey);
      if (!res.ok) return;
      editing = null;
      privateKey = '';
      if (startAdding) {
        history.back();
        return;
      }
      await load();
    });
  }

  async function remove(c: CertificateDto) {
    const yes = await ask({
      title: 'delete certificate',
      body: `Delete ${c.name}. Every version and its private key go with it.`,
      action: 'Delete',
      danger: true,
    });
    if (!yes) return;
    const res = await deleteSecret(c.name);
    if (res.ok) await load();
  }

  const leaf = (c: CertificateDto) => c.chain[0];

  /** What the newest version can be used for, as its Extended Key Usage and Key Usage permit. */
  const purpose = (c: CertificateDto) =>
    c.forServers && c.forClients
      ? 'Server and client'
      : c.forServers
        ? 'Server'
        : c.forClients
          ? 'Client'
          : 'Neither';
  const sort = new TableSort<'name' | 'names' | 'purpose' | 'expires' | 'setAt'>();
  let sorted = $derived(
    sort.apply(certificates, {
      name: (c) => c.name,
      names: (c) => leaf(c)?.names.join(', '),
      purpose: (c) => (leaf(c) ? purpose(c) : undefined),
      expires: (c) => leaf(c)?.notAfterMillis,
      setAt: (c) => currentVersion(c)?.setAt,
    }),
  );
</script>

<SectionShell>
  <PageHeader title="Certificates">
    {#snippet help()}
      Certificates for the leader and workers. Used by sources and destinations. Server certificates
      can be used by the leader and receiver sources. Client certificates can be used by pull
      sources and destinations. A certificate must have either or both to be usable.
    {/snippet}
  </PageHeader>

  <div class="toolbar">
    <Button
      type="button"
      class="primary"
      onclick={() => open(null)}
      disabled={editing !== null ? 'Finish the certificate you are editing first.' : ''}
    >
      + Add certificate
    </Button>
  </div>

  <Dialog
    open={editing !== null}
    title={editing?.name ? `replace ${editing.name}` : 'new certificate'}
    oncancel={cancel}
    onsubmit={save}
  >
    <div class="form-body">
      {#if editing?.name === null}
        <Segmented label="How it arrives" options={ORIGINS} bind:value={origin} />
        <Field required label="Name" error={nameProblem(newName)}>
          <input bind:value={newName} placeholder="receiver-tls" class="mono" />
        </Field>
      {/if}
      {#if issuing}
        <Field
          required
          label="Issued for"
          help="DNS names and IP addresses, one per line. This leader signs it with its own authority, which whatever connects to it must trust. The leader renews it on its own before it expires, and workers use the new version from their next heartbeat."
        >
          <textarea
            bind:value={issuedNames}
            rows="3"
            spellcheck="false"
            placeholder={'receiver.example.com\n10.0.0.7'}></textarea>
        </Field>
        <Field
          label="Valid for"
          help="Each renewal is valid for the same length of time. A certificate never outlasts this leader's authority: if the authority expires first, so does the certificate."
        >
          <select bind:value={validityDays}>
            {#each ISSUED_VALIDITY_DAYS as days}
              <option value={days}
                >{days < 365
                  ? `${days} days`
                  : days === 365
                    ? '1 year'
                    : `${days / 365} years`}</option
              >
            {/each}
          </select>
        </Field>
        <Advanced modified={keyType !== DEFAULT_KEY_TYPE}>
          <KeyTypeField bind:value={keyType}>
            {#snippet help()}
              ECDSA P-384 is the default. Keep it unless a client of this certificate needs another
              type:
              <ul>
                <li>ECDSA P-256: a client does not accept P-384.</li>
                <li>RSA 3072: a client accepts only RSA.</li>
                <li>
                  ML-DSA-87: you need a post-quantum signature (FIPS 204). Every client must accept
                  ML-DSA-87.
                </li>
              </ul>
            {/snippet}
          </KeyTypeField>
        </Advanced>
      {:else}
        <Field
          required
          label="Certificate"
          help="PEM, the full chain. For a private authority, end it with the root."
        >
          <textarea bind:value={pem} rows="5" spellcheck="false"></textarea>
        </Field>
        <Field required label="Private key" help="PEM. Stored encrypted and never shown again.">
          <textarea bind:value={privateKey} rows="5" spellcheck="false"></textarea>
        </Field>
      {/if}
      {#if editing?.name === null}
        <Field
          optional
          label="Description"
          help="A note shown under the certificate's name in the list, to say what it is for."
        >
          <input bind:value={newDescription} />
        </Field>
      {/if}
    </div>
    {#snippet actions()}
      <Button type="button" onclick={cancel} disabled={saving.on ? BUSY : ''}>Cancel</Button>
      <Button
        type="submit"
        class="primary"
        disabled={saving.on ? BUSY : !canSave ? INCOMPLETE : ''}
      >
        {saving.on ? 'Saving…' : editing?.name ? 'Replace' : 'Add'}
      </Button>
    {/snippet}
  </Dialog>

  {#if pageLoad.loading}
    <p class="dim">Loading…</p>
  {:else if pageLoad.loadFailed}
    <!-- The error bar says why. -->
  {:else if certificates.length === 0}
    <p class="dim">No certificates yet.</p>
  {:else}
    <div class="table-wrap">
      <table class="readings">
        <thead>
          <tr>
            <th aria-sort={sort.aria('name')}><SortButton {sort} key="name">Name</SortButton></th>
            <th aria-sort={sort.aria('names')}
              ><SortButton {sort} key="names">Serves</SortButton></th
            >
            <th aria-sort={sort.aria('purpose')}
              ><SortButton {sort} key="purpose">Usable as</SortButton></th
            >
            <th aria-sort={sort.aria('expires')}
              ><SortButton {sort} key="expires">Expires</SortButton></th
            >
            <th aria-sort={sort.aria('setAt')}
              ><SortButton {sort} key="setAt">Last set</SortButton></th
            >
            <th></th>
          </tr>
        </thead>
        <tbody>
          {#each sorted as c (c.name)}
            {@const current = currentVersion(c)}
            <tr>
              <td>
                <span class="mono">{c.name}</span>
                {#if c.served}<span class="badge" title="The certificate this leader serves."
                    >in use by the leader</span
                  >{/if}
                {#if c.kept === 'issued'}<span
                    class="badge"
                    title="Issued by this leader, which renews it on its own, so it has no Replace button. To use your own certificate, add one under another name."
                    >issued</span
                  >{/if}
                {#if c.kept === 'acme'}<span
                    class="badge"
                    title="Ordered over ACME by this leader, which renews it on its own, so it has no Replace button. To use your own certificate, add one under another name."
                    >ACME</span
                  >{/if}
                {#if c.description}<small class="note">{c.description}</small>{/if}
              </td>
              <td class="mono" data-label="Serves">{leaf(c)?.names.join(', ') || '--'}</td>
              <td class="one-line" data-label="Usable as">{leaf(c) ? purpose(c) : '--'}</td>
              <td class="one-line" class:soon={leaf(c) && expiringSoon(leaf(c))}>
                {leaf(c) ? expiry(leaf(c).notAfterMillis) : '--'}
              </td>
              <td class="dim one-line" data-label="Last set"
                >{current ? ago(current.setAt / 1000) : '--'}</td
              >
              <td class="row-actions">
                {#if leaf(c)}
                  <CopyButton
                    text={shownFingerprint(leaf(c).fingerprint)}
                    title={shownFingerprint(leaf(c).fingerprint)}
                    label="Copy fingerprint"
                  />
                {/if}
                {#if !c.kept}
                  <button type="button" onclick={() => open(c.name)}>Replace</button>
                {/if}
                {#if c.name !== OWN_CERTIFICATE}
                  <button type="button" onclick={() => remove(c)}>Delete</button>
                {/if}
              </td>
            </tr>
          {/each}
        </tbody>
      </table>
    </div>
  {/if}
</SectionShell>

<style>
  .toolbar {
    display: flex;
    gap: 0.6rem;
    align-items: center;
    margin: 1.2rem 0;
  }

  .form-body {
    display: grid;
    gap: 0.7rem;
  }

  .form-body input,
  .form-body textarea {
    width: 100%;
  }

  .form-body textarea {
    font-family: var(--mono);
    font-size: var(--text-note);
  }

  tbody tr:last-child td {
    border-bottom: none;
  }

  .one-line {
    white-space: nowrap;
  }

  .note {
    display: block;
    color: var(--dim);
    font-size: var(--text-note);
    font-weight: 400;
    line-height: 1.4;
  }

  .soon {
    color: var(--warn);
  }

  .badge {
    margin-left: 0.4rem;
    padding: 0 0.4rem;
    border: 1px solid var(--border);
    border-radius: 0.6rem;
    font-size: var(--text-micro);
    color: var(--dim);
  }
</style>
