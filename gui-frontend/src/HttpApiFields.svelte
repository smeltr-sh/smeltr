<!--
  An HTTP API source's own fields: what it asks, how it signs in, and where its records are in the answer.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import ApiAdvanced, { pollModified } from './ApiAdvanced.svelte';
  import EncodingField from './EncodingField.svelte';
  import Field from './Field.svelte';
  import FramingField from './FramingField.svelte';
  import JsonField from './JsonField.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import Nested from './Nested.svelte';
  import PropsEditor from './PropsEditor.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import UrlField from './UrlField.svelte';
  import {
    headerRefusal,
    headerValueRefusal,
    httpSignIn,
    type HttpApiSource,
    type HttpSignIn,
  } from './http';

  let { source }: { source: HttpApiSource } = $props();
  let how = $derived(httpSignIn(source));
  /** Whether a setting under Advanced is off its default, for the Advanced header's marker. */
  let modified = $derived(
    pollModified(source) ||
      (source.sinceOverlapSecs ?? 0) !== 0 ||
      source.keyId !== undefined ||
      source.scope !== undefined ||
      (source.encoding ?? 'auto') !== 'auto',
  );

  /** Switching keeps only what both ways take, so the load never sees a secret beside a key. */
  function setHttpSignIn(s: HttpApiSource, how: HttpSignIn) {
    if (how === 'none') {
      for (const k of [
        'clientId',
        'clientSecret',
        'privateKey',
        'keyId',
        'tokenUrl',
        'issuer',
        'scope',
      ] as const)
        delete s[k];
      return;
    }
    s.clientId ??= '';
    if (s.tokenUrl === undefined && s.issuer === undefined) s.tokenUrl = '';
    if (how === 'secret') {
      delete s.privateKey;
      delete s.keyId;
      s.clientSecret ??= '';
    } else {
      delete s.clientSecret;
      s.privateKey ??= '';
    }
  }
  /** Where an HTTP API source's token comes from: a token URL given, or the issuer's discovery. */
  type TokenFrom = 'url' | 'issuer';
  const tokenFrom = (s: HttpApiSource): TokenFrom => (s.issuer !== undefined ? 'issuer' : 'url');
  function setTokenFrom(s: HttpApiSource, from: TokenFrom) {
    if (from === 'issuer') {
      delete s.tokenUrl;
      s.issuer ??= '';
    } else {
      delete s.issuer;
      s.tokenUrl ??= '';
    }
  }
</script>

<UrlField
  required
  field="url"
  label="url"
  bind:value={source.url}
  sends={Object.keys(source.credentials ?? {}).length > 0 || how !== 'none'}
  placeholder="https://api.example.com/v1/events"
>
  {#snippet help()}
    The whole address it asks, with any fixed query parameters.
  {/snippet}
</UrlField>
<Field field="method" label="method">
  {#snippet help()}
    How it asks: a GET, or a POST of a fixed JSON body, for an API that is asked by what it is sent.
  {/snippet}
  <select
    value={source.method ?? 'GET'}
    onchange={(e) => {
      const post = e.currentTarget.value === 'POST';
      source.method = post ? 'POST' : undefined;
      if (!post) source.body = undefined;
    }}
  >
    <option value="GET">GET</option>
    <option value="POST">POST</option>
  </select>
</Field>
{#if source.method === 'POST'}
  <Nested>
    <JsonField
      optional
      field="body"
      label="body"
      value={source.body}
      set={(v) => {
        source.body = v;
      }}
      placeholder={'{"batchSize": 1000}'}
    >
      {#snippet help()}
        The JSON every request sends. Empty sends nothing.
      {/snippet}
    </JsonField>
  </Nested>
{/if}
<PropsEditor
  value={source}
  literalKey="headers"
  accepts={['text']}
  labels={{
    literal: 'headers',
    credentials: 'credentials',
    noun: 'header',
    literalName: 'Accept',
    literalValue: 'application/json',
    credentialName: 'Authorization',
  }}
  refusal={(key, _credential, val) =>
    headerRefusal(key, source) ?? (val === undefined ? undefined : headerValueRefusal(val))}
>
  {#snippet literalHelp()}
    Sent with every request, by name and value, committed to the config repo.
  {/snippet}
  {#snippet credentialsHelp()}
    A header whose value is secret, such as <code>Authorization</code>: the secret holds its whole
    value, <code>Bearer &lt;token&gt;</code> included. The value never reaches git.
  {/snippet}
</PropsEditor>
<!-- How an HTTP API source signs in as an OAuth app: which client, its proof, and where its token comes from. -->
<Field label="sign in">
  {#snippet help()}
    Signs in as an OAuth app for a token sent on every request. A private key never leaves smeltr; a
    secret is sent to the provider.
  {/snippet}
  <select value={how} onchange={(e) => setHttpSignIn(source, e.currentTarget.value as HttpSignIn)}>
    <option value="none">none</option>
    <option value="secret">client secret</option>
    <option value="key">private key</option>
  </select>
</Field>
{#if how !== 'none'}
  {@const from = tokenFrom(source)}
  <Nested>
    <Field required field="clientId" label="client id">
      {#snippet help()}
        The OAuth client it signs in as.
      {/snippet}
      <input
        type="text"
        value={source.clientId ?? ''}
        oninput={(e) => {
          source.clientId = e.currentTarget.value.trim();
        }}
        placeholder="0oa1b2c3d4"
      />
    </Field>
    {#if how === 'secret'}
      <Field required field="clientSecret" label="client secret">
        {#snippet help()}
          Where the OAuth client's secret lives. The value never reaches git.
        {/snippet}
        <SecretRefInput
          accepts={['text']}
          value={source.clientSecret}
          label="client secret"
          onchange={(v) => {
            source.clientSecret = v ?? '';
          }}
        />
      </Field>
    {:else}
      <Field required field="privateKey" label="private key">
        {#snippet help()}
          Where the client's RSA private key lives, as PEM PKCS#8, which begins
          <code>BEGIN PRIVATE KEY</code>.
        {/snippet}
        <SecretRefInput
          value={source.privateKey}
          label="private key"
          accepts={['private-key']}
          onchange={(v) => {
            source.privateKey = v ?? '';
          }}
        />
      </Field>
    {/if}
    <Field label="token from">
      {#snippet help()}
        A token URL is used as given. An issuer is asked where its token endpoint is, and how it
        takes a secret.
      {/snippet}
      <select
        value={from}
        onchange={(e) => setTokenFrom(source, e.currentTarget.value as TokenFrom)}
      >
        <option value="url">token URL</option>
        <option value="issuer">issuer's discovery</option>
      </select>
    </Field>
    <Nested>
      {#if from === 'url'}
        <UrlField
          required
          field="tokenUrl"
          label="token URL"
          bind:value={source.tokenUrl}
          sends={true}
          placeholder="https://auth.example.com/oauth2/token"
        >
          {#snippet help()}
            Where the client's token is obtained.
          {/snippet}
        </UrlField>
      {:else}
        <UrlField
          required
          field="issuer"
          label="issuer"
          bind:value={source.issuer}
          sends={false}
          placeholder="https://login.example.com/realms/acme"
        >
          {#snippet help()}
            The OpenID issuer, exactly as the provider writes it.
          {/snippet}
        </UrlField>
      {/if}
    </Nested>
  </Nested>
{/if}
<FramingField {source} kindDefault="object" />
<Field field="followLinks" label="pages">
  {#snippet help()}
    Whether a poll follows each answer's <code>Link: rel="next"</code> to the next page, on the same host
    only.
  {/snippet}
  <select
    value={source.followLinks ? 'follow' : 'one'}
    onchange={(e) => (source.followLinks = e.currentTarget.value === 'follow' || undefined)}
  >
    <option value="one">one page per poll</option>
    <option value="follow">follow next links</option>
  </select>
</Field>
<Field optional field="sinceParam" label="since parameter">
  {#snippet help()}
    The query parameter that asks for what happened since a time. Each poll sends it the start of
    the last poll every destination took. Empty reads everything every poll.
  {/snippet}
  <input
    type="text"
    value={source.sinceParam ?? ''}
    oninput={(e) => {
      source.sinceParam = e.currentTarget.value.trim() || undefined;
      if (source.sinceParam === undefined) {
        source.sinceOverlapSecs = undefined;
        source.start = undefined;
      }
    }}
    placeholder="since"
  />
</Field>
<Advanced label="Advanced" {modified}>
  {#if how !== 'none'}
    {#if how === 'key'}
      <Field optional field="keyId" label="key id">
        {#snippet help()}
          The <code>kid</code> naming the private key, for a client with several keys.
        {/snippet}
        <input
          type="text"
          value={source.keyId ?? ''}
          oninput={(e) => {
            source.keyId = e.currentTarget.value.trim() || undefined;
          }}
        />
      </Field>
    {/if}
    <Field optional field="scope" label="scope">
      {#snippet help()}
        The scope the client's token is asked for.
      {/snippet}
      <input
        type="text"
        value={source.scope ?? ''}
        oninput={(e) => {
          source.scope = e.currentTarget.value.trim() || undefined;
        }}
        placeholder="read:events"
      />
    </Field>
  {/if}
  {#if source.sinceParam !== undefined}
    <Field optional field="sinceOverlapSecs" label="overlap seconds">
      {#snippet help()}
        How far before the last poll's start the since parameter asks from, for an API that records
        events late. What falls in the overlap is read twice.
      {/snippet}
      <LimitedInput
        value={source.sinceOverlapSecs}
        limit={{ min: 0, default: 0 }}
        onchange={(n) => (source.sinceOverlapSecs = n)}
      />
    </Field>
  {/if}
  <ApiAdvanced {source} />
  <EncodingField {source} />
</Advanced>

<style>
  input,
  select {
    font-family: var(--mono);
  }
</style>
