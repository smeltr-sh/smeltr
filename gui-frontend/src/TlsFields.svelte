<!--
  The TLS a connector speaks of its own: the certificate it presents, from the
  list on Admin -> Certificates, and the authorities and fingerprints it
  verifies the far end against. A source or destination presents it as a client
  and trusts the public roots beside them unless told not to; a receiver serves
  it and admits a sender by them alone.

  The fields are the connector's own (`TlsDto`), so `value` is the connector.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import CertificatePicker from './CertificatePicker.svelte';
  import Field from './Field.svelte';
  import InlineError from './InlineError.svelte';
  import Toggle from './Toggle.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import {
    describeCertificates,
    errorMessage,
    type DescribedCertificate,
    type TlsDto,
    shownFingerprint,
  } from './api';
  import { tlsSet } from './http';
  import { expiry } from './time';

  let {
    value,
    /** `source` or `destination` -- what the far end is, in the words the page already uses. `sender` is a
     * receiver's far end: it connects in, so the certificate is what the receiver serves rather than presents. */
    farEnd,
    /** Set for a Kafka connector, whose TLS cannot sign with an ML-DSA key. */
    kafka = false,
    /** Whether the connector can check a fingerprint. A Kafka or MySQL client library checks a server by its
     * authorities alone. */
    fingerprints = !kafka,
  }: {
    value: TlsDto;
    farEnd: 'source' | 'destination' | 'sender';
    kafka?: boolean;
    fingerprints?: boolean;
  } = $props();

  const serves = $derived(farEnd === 'sender');

  // The leader reads the PEM: parsing X.509 in the browser would be a second implementation of what `leader::tls`
  // already does, and the two would drift. A field nobody has pasted into asks nothing.
  type Described = { certificates: DescribedCertificate[] } | { error: string } | null;

  /** Keyed by the PEM itself, so an edit that changes nothing asks nothing. */
  let described = $state<Record<string, Described>>({});

  $effect(() => {
    const text = (value.trustedAuthorities ?? '').trim();
    if (text === '' || text in described) return;
    described[text] = null;
    describeCertificates(text)
      .then((res) => (described[text] = res))
      .catch((e) => (described[text] = { error: errorMessage(e) }));
  });

  const readBack = $derived.by((): Described => {
    const text = (value.trustedAuthorities ?? '').trim();
    return text === '' ? null : (described[text] ?? null);
  });

  /** An empty list unsets the field rather than naming `[]`. */
  function listed(values: string[]): string[] | undefined {
    return values.length > 0 ? values : undefined;
  }

  /** An empty text box unsets the field rather than naming `""`. */
  function optional(text: string): string | undefined {
    return text.trim() === '' ? undefined : text;
  }
</script>

{#snippet certificates()}
  <CertificatePicker
    bind:value={value.certificate}
    label={serves ? 'server certificate' : 'client certificate'}
    usableAs={serves ? 'server' : kafka ? 'kafka' : 'client'}
    field="certificate"
    optional
    warning={serves && value.certificate === undefined
      ? 'With none, traffic is received unencrypted. Strongly recommended to choose a certificate.'
      : null}
  >
    {#snippet help()}
      {#if serves}
        The certificate this receiver serves TLS with, chosen from the list on
        <a href="#/admin/certificates">Admin &rarr; Certificates</a>. Workers serve its newest
        version.
      {:else}
        The certificate this worker presents to the {farEnd}, chosen from the list on
        <a href="#/admin/certificates">Admin &rarr; Certificates</a>. Needed only when the {farEnd} requires
        a client certificate. Workers use its newest version.
        {#if kafka}Kafka sources and destinations cannot use an ML-DSA-87 certificate.{/if}
      {/if}
    {/snippet}
  </CertificatePicker>

  <Field optional field="trustedAuthorities" label="trusted authorities">
    {#snippet help()}
      {#if serves}
        Paste the certificate of an authority to admit the senders whose certificates it issued, or
        a sender's own certificate to admit that sender. With any, every sender must present a
        certificate. PEM, one or more certificates.
      {:else}
        Use this when no public authority issued the {farEnd}'s certificate, or when trust public
        roots is off. Paste the certificate of the authority that did issue it{#if fingerprints}, or
          the {farEnd}'s own certificate{/if}. PEM, one or more certificates.
      {/if}
    {/snippet}
    <textarea
      rows="4"
      spellcheck="false"
      value={value.trustedAuthorities ?? ''}
      oninput={(e) => (value.trustedAuthorities = optional(e.currentTarget.value))}></textarea>
  </Field>
  {#if readBack && 'error' in readBack}
    <div class="read-back bad"><InlineError message={readBack.error} /></div>
  {:else if readBack}
    {#each readBack.certificates as cert, i (cert.fingerprint + i)}
      <p class="read-back">
        <span class="subject">{cert.subject}</span>
        <span class="sep">&middot;</span>
        <span>{expiry(cert.notAfterMillis)}</span>
        <span class="sep">&middot;</span>
        <span class="mono">{shownFingerprint(cert.fingerprint).slice(0, 19)}&hellip;</span>
      </p>
    {/each}
  {/if}
  {#if fingerprints}
    <Field optional field="trustedFingerprints" label="trusted fingerprints">
      {#snippet help()}
        {#if serves}
          Add the fingerprint of a sender's own certificate to admit that sender, whoever issued the
          certificate. With any, every sender must present a certificate.
        {:else}
          Add the fingerprint of the {farEnd}'s own certificate to trust that certificate, whoever
          issued it.
        {/if}
        Write it as <code>sha-256:AB:CD:…</code> or <code>sha-1:…</code>. An expired certificate is
        refused.
        {#if !serves}So is one that names another host.{/if}
      {/snippet}
      <TokenListInput
        bind:values={
          () => value.trustedFingerprints ?? [], (v) => (value.trustedFingerprints = listed(v))
        }
        placeholder="sha-256:AB:CD:…"
      />
    </Field>
  {/if}
{/snippet}
{#if serves}
  {@render certificates()}
  <Field optional field="senderNames" label="sender names">
    {#snippet help()}
      Admit only senders whose certificate is issued to one of these hosts.
      <code>*.example.com</code> stands for any one host in example.com.
    {/snippet}
    <TokenListInput
      bind:values={() => value.senderNames ?? [], (v) => (value.senderNames = listed(v))}
      placeholder="host.example.com"
    />
  </Field>
{:else}
  <Advanced label="Advanced TLS" modified={tlsSet(value)}>
    {@render certificates()}
    <Field field="trustPublic" label="trust public roots">
      {#snippet help()}
        Turn this off to accept only what you trust above. On, this worker also trusts the public
        roots: Mozilla's and its host's own.
      {/snippet}
      <Toggle
        bind:checked={
          () => value.trustPublic !== false, (on) => (value.trustPublic = on ? undefined : false)
        }
        ariaLabel="trust public roots"
      />
    </Field>
  </Advanced>
{/if}

<style>
  textarea {
    width: 100%;
    font-family: var(--mono);
    font-size: 0.78rem;
    line-height: 1.45;
    resize: vertical;
  }

  /* What the leader read back out of the PEM above it, tied to that field by the bar down its
     left edge rather than by position alone. */
  .read-back {
    display: flex;
    flex-wrap: wrap;
    align-items: baseline;
    gap: 0.4rem;
    margin: -0.4rem 0 0;
    border-left: 3px solid var(--accent);
    border-radius: var(--radius);
    padding: 0.25rem 0.5rem;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .read-back.bad {
    border-left-color: var(--error);
    color: var(--error);
  }

  .read-back .subject {
    font-weight: 600;
    color: var(--ink);
  }

  .read-back .sep {
    opacity: 0.5;
  }
</style>
