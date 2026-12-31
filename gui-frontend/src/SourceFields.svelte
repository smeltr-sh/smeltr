<!--
  One source's form, by its type: every field it takes but its id. The Routes page draws it in each source's settings
  and in its add source dialog.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import ApiAdvanced, { pollModified } from './ApiAdvanced.svelte';
  import EncodingField from './EncodingField.svelte';
  import FramingField from './FramingField.svelte';
  import HttpApiFields from './HttpApiFields.svelte';
  import ReceiverFields from './ReceiverFields.svelte';
  import TableSourceFields from './TableSourceFields.svelte';
  import TlsFields from './TlsFields.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import Field from './Field.svelte';
  import { docsOfType, provideDocs } from './docs.svelte';
  import Nested from './Nested.svelte';
  import StartAt from './StartAt.svelte';
  import UrlField from './UrlField.svelte';
  import KafkaPropsEditor from './KafkaPropsEditor.svelte';
  import KafkaSecurity from './KafkaSecurity.svelte';
  import SecretRefInput from './SecretRefInput.svelte';
  import ConnectorAccess, { accessModified } from './ConnectorAccess.svelte';
  import ListingFields, { listingModified } from './ListingFields.svelte';
  import SqlSourceFields from './SqlSourceFields.svelte';
  import AvroRead from './AvroRead.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import {
    currentScope,
    SHARED_SCOPE,
    LIMITS,
    type SourceDto,
    type KafkaFacts,
    type FramingSettings,
  } from './api';
  import { tlsSet } from './http';
  import { brokersWarning, setByHand } from './kafka';
  import TimePicker from './TimePicker.svelte';
  import { exactBytes } from './bytes';
  import {
    DEFAULT_LEVEL,
    LEVELS,
    readLevel,
    LISTED,
    LISTING_STORE,
    OBJECT_STORE,
    isListing,
    isObjectSource,
    isReceiver,
    isSql,
    isTable,
    isStream,
    type ListingSource,
    type ObjectSource,
    type ReceiverSource,
    type StreamSource,
    typeOf,
  } from './sources';

  let {
    source,
    kafka,
    startMoves = () => false,
    readAt,
    onsaved,
  }: {
    source: SourceDto;
    /** What this leader's build can do with a Kafka client. */
    kafka: KafkaFacts;
    /** Whether a stream source's start differs from the saved one, so deploying it moves the source. */
    startMoves?: (s: StreamSource) => boolean;
    /** The commit the sources were read at, for a database source's sample. */
    readAt?: string | null;
    /** Told the commit a database source's sample was saved at. */
    onsaved?: (commit: string) => void;
  } = $props();

  provideDocs(() => docsOfType('source', typeOf(source)));

  /** Drives the Advanced header's marker (STYLE_GUIDE, "Advanced
   * settings"): a collapsed section must say when it hides a live
   * setting. */
  function streamModified(s: StreamSource): boolean {
    return (
      (s.type === 'kafka' && (setByHand(s) || (s.groupId ?? '') !== '')) ||
      (s.type === 'eventHubs' && accessModified('eventHubs', s)) ||
      (s.encoding ?? 'auto') !== 'auto'
    );
  }

  /** As `streamModified`, for a listing source. */
  function listingSourceModified(s: ListingSource): boolean {
    return (
      accessModified(LISTING_STORE[s.type], s) ||
      listingModified(s, LISTED[s.type].readWhen) ||
      framingSet(s) ||
      (s.encoding ?? 'auto') !== 'auto'
    );
  }

  /** How an Okta source signs in: as a service app or with an API token. */
  type OktaSignIn = 'serviceApp' | 'token';
  const oktaSignIn = (s: Extract<SourceDto, { type: 'oktaLogs' }>): OktaSignIn =>
    s.token !== undefined ? 'token' : 'serviceApp';
  /** Switching keeps nothing of the other way, which the load refuses beside it. */
  function setOktaSignIn(s: SourceDto, how: OktaSignIn) {
    if (s.type !== 'oktaLogs') return;
    if (how === 'token') {
      delete s.clientId;
      delete s.privateKey;
      delete s.keyId;
      s.token = '';
    } else {
      delete s.token;
      s.clientId = '';
      s.privateKey = '';
    }
  }

  /** Whether any of a source's framing settings is set. */
  const framingSet = (s: FramingSettings) =>
    [s.framing, s.lineBreaker, s.lengthPrefix, s.fixedBytes].some((v) => v !== undefined);

  /** As `streamModified`, for an object source. */
  function objectsModified(s: ObjectSource): boolean {
    return (
      accessModified(OBJECT_STORE[s.type], s) ||
      (s.type === 'gcsPubSub' && s.pubsubEndpoint !== undefined) ||
      (s.type === 'azureBlobQueue' &&
        (s.maxDeliveries ?? LIMITS.maxDeliveries.default) !== LIMITS.maxDeliveries.default) ||
      framingSet(s) ||
      (s.encoding ?? 'auto') !== 'auto' ||
      (s.visibilitySecs ?? LIMITS.visibilitySecs.default) !== LIMITS.visibilitySecs.default
    );
  }

  /** The consumer group a Kafka source with a blank group id reads as. */
  function defaultGroupId(): string {
    const scope = currentScope();
    return scope === SHARED_SCOPE ? 'smeltr.<worker group>' : `smeltr.${scope}`;
  }

  const stopKind = (s: SourceDto): string => (isStream(s) ? (s.stop?.type ?? 'never') : 'never');

  /** `never` is the default, so choosing it writes nothing. A time stops at
   * now. */
  function setStop(source: SourceDto, kind: string) {
    if (!isStream(source)) return;
    if (kind === 'never') source.stop = undefined;
    else source.stop = { type: 'timestamp', millis: Date.now() };
  }
</script>

<!-- How an object or listing source reads what it reads, and cuts text into records: each names it the same way. -->
{#snippet objectFramingField(source: ObjectSource | ListingSource)}
  <!-- An Avro file is its own records: the load refuses a framing beside it. -->
  {#if source.format !== 'avro'}
    <FramingField {source} />
  {/if}
{/snippet}

<!-- A listing source's own fields: where it lists, how it signs in, and what it does with what it reads. -->
{#snippet listingFields(source: ListingSource)}
  {@const store = LISTING_STORE[source.type]}
  {@const listed = LISTED[source.type]}
  {#if source.type === 'azureBlobList'}
    <Field required field="account" label="account">
      {#snippet help()}
        The storage account holding the container.
      {/snippet}
      <input type="text" bind:value={source.account} />
    </Field>
    <Field required field="container" label="container">
      {#snippet help()}
        The container's name, alone.
      {/snippet}
      <input type="text" bind:value={source.container} />
    </Field>
  {:else if source.type === 'sftp'}
    <ConnectorAccess {store} value={source} show="credential" />
    <Field optional field="directory" label="directory">
      {#snippet help()}
        The directory it reads: absolute, or under the user's home directory. Empty is the home
        directory.
      {/snippet}
      <input
        type="text"
        value={source.directory ?? ''}
        oninput={(e) => {
          if (source.type === 'sftp') source.directory = e.currentTarget.value || undefined;
        }}
        placeholder="the user's home"
      />
    </Field>
  {:else}
    <Field required field="bucket" label="bucket">
      {#snippet help()}
        The bucket's name, alone.
      {/snippet}
      <input type="text" bind:value={source.bucket} />
    </Field>
  {/if}
  {#if source.type !== 'sftp'}
    <ConnectorAccess {store} value={source} show="credential" />
  {/if}
  <ListingFields
    value={source}
    noun={listed.noun}
    within={listed.within}
    readWhen={listed.readWhen}
    inRanges={listed.inRanges}
    show="main"
  />
  <AvroRead value={source} stream={false} />
  {#if source.type !== 'sftp'}
    <TlsFields value={source} farEnd="source" />
  {/if}
  <Advanced label="Advanced" modified={listingSourceModified(source)}>
    <ConnectorAccess {store} value={source} show="advanced" />
    <ListingFields
      value={source}
      noun={listed.noun}
      within={listed.within}
      readWhen={listed.readWhen}
      inRanges={listed.inRanges}
      show="advanced"
    />
    {@render objectFramingField(source)}
    <EncodingField {source} />
  </Advanced>
{/snippet}

<!-- An Okta source's own fields: which org, and how it signs in. -->
{#snippet oktaFields(source: Extract<SourceDto, { type: 'oktaLogs' }>)}
  {@const how = oktaSignIn(source)}
  <UrlField
    required
    field="org"
    label="org"
    bind:value={source.org}
    sends
    placeholder="https://acme.okta.com"
  >
    {#snippet help()}
      The address your users sign in at, or the org's custom domain.
    {/snippet}
  </UrlField>
  <Field label="sign in">
    {#snippet help()}
      Use a service app. Recommended because it keeps working after the person who set it up leaves.
      Use an API token for quick tests.
    {/snippet}
    <select
      value={how}
      onchange={(e) => setOktaSignIn(source, e.currentTarget.value as OktaSignIn)}
    >
      <option value="serviceApp">as a service app</option>
      <option value="token">with an API token</option>
    </select>
  </Field>
  <Nested>
    {#if how === 'serviceApp'}
      <Field required field="clientId" label="client id">
        {#snippet help()}
          The client id of an API Services app granted the <code>okta.logs.read</code> scope and the Read-only
          Administrator role.
        {/snippet}
        <input
          type="text"
          value={source.clientId ?? ''}
          oninput={(e) => {
            source.clientId = e.currentTarget.value.trim();
          }}
          placeholder="0oa1b2c3d4e5f6g7h8i9"
        />
      </Field>
      <Field required field="privateKey" label="private key">
        {#snippet help()}
          Where the app's private key lives: an RSA key as PEM PKCS#8, which begins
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
    {:else}
      <Field required field="token" label="token">
        {#snippet help()}
          Where an API token lives, created by an admin who can read the System Log.
        {/snippet}
        <SecretRefInput
          accepts={['text']}
          value={source.token}
          label="token"
          onchange={(v) => {
            source.token = v ?? '';
          }}
        />
      </Field>
    {/if}
  </Nested>
  <Advanced label="Advanced" modified={source.keyId !== undefined || pollModified(source)}>
    {#if how === 'serviceApp'}
      <Field optional field="keyId" label="key id">
        {#snippet help()}
          The key's KID in Okta. Needed only when the app has more than one active key.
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
    <ApiAdvanced {source} />
  </Advanced>
{/snippet}

<!-- A Kafka source's own fields: where its brokers are, what it reads and as which group. -->
{#snippet kafkaFields(source: Extract<SourceDto, { type: 'kafka' }>)}
  <Field
    required
    field="brokers"
    label="brokers"
    warning={brokersWarning(source.brokers, source) ?? null}
  >
    <input type="text" bind:value={source.brokers} placeholder="host:9092,host2:9092" />
  </Field>
  <Field required field="topics" label="topics">
    {#snippet help()}
      Every topic this consumer group reads. Add a second source only when the brokers, group id or
      start position differ.
    {/snippet}
    <TokenListInput bind:values={source.topics} placeholder="topic-name" />
  </Field>
{/snippet}

<!-- An Event Hubs source's own fields, which loading turns into a Kafka source's. -->
{#snippet eventHubsFields(source: Extract<SourceDto, { type: 'eventHubs' }>)}
  <Field required field="namespace" label="namespace">
    {#snippet help()}
      The Event Hubs namespace: its name in Azure's public cloud, or its host name in another cloud.
    {/snippet}
    <input type="text" bind:value={source.namespace} placeholder="namespace" />
  </Field>
  <Field required field="eventHubs" label="event hubs">
    {#snippet help()}
      Every event hub this consumer group reads.
    {/snippet}
    <TokenListInput bind:values={source.eventHubs} placeholder="event-hub" />
  </Field>
  <Field required field="consumerGroup" label="consumer group">
    {#snippet help()}
      The consumer group this source reads as. Its committed offsets are kept under this name, so a
      new group reads again from <em>start at</em>.
    {/snippet}
    <input type="text" bind:value={source.consumerGroup} />
  </Field>
  <ConnectorAccess
    store="eventHubs"
    value={source}
    show="credential"
    help={{
      connectionString:
        "Where the namespace's connection string lives, with the Listen right. Use the namespace's, not one that ends in EntityPath=.",
    }}
  />
{/snippet}

{#snippet moves()}Deploying this moves the source to the new position, so records are skipped or
  read again.{/snippet}

<!-- Where a stream source starts and stops reading. -->
{#snippet positions(source: StreamSource)}
  <div class="start">
    <StartAt
      bind:start={source.start}
      label="start at"
      fallback="earliest"
      note={startMoves(source) ? moves : undefined}
    />
  </div>

  <div class="pair">
    <Field label="stop at">
      {#snippet help()}
        Each partition stops reading at this point and goes idle.
      {/snippet}
      <select value={stopKind(source)} onchange={(e) => setStop(source, e.currentTarget.value)}>
        <option value="never">never</option>
        <option value="timestamp">at a time</option>
      </select>
    </Field>
    {#if source.stop?.type === 'timestamp'}
      <Field
        required
        label="until"
        help="Each partition stops before its first record whose Kafka timestamp is this time or later. A time written in the record's data is not used."
      >
        <TimePicker
          value={source.stop.millis}
          onchange={(millis) => (source.stop = { type: 'timestamp', millis })}
        />
      </Field>
    {/if}
  </div>
{/snippet}

<!-- A Kafka source's TLS and security. -->
{#snippet kafkaSecurity(source: Extract<SourceDto, { type: 'kafka' }>)}
  <TlsFields value={source} farEnd="source" kafka />

  <div class="section">
    <div class="section-head uppercase-label">security</div>
    <KafkaSecurity value={source} mechanisms={kafka.mechanisms} hasTls={tlsSet(source)} />
  </div>
{/snippet}

<!-- A source's own fields, below its id: the same in its row and in the add dialog. -->
{#snippet fields(source: SourceDto)}
  {#if isStream(source)}
    {#if source.type === 'kafka'}
      {@render kafkaFields(source)}
    {:else}
      {@render eventHubsFields(source)}
    {/if}
    {@render positions(source)}
    <AvroRead value={source} stream />
    {#if source.type === 'kafka'}
      {@render kafkaSecurity(source)}
    {/if}
    <Advanced label="Advanced" modified={streamModified(source)}>
      {#if source.type === 'eventHubs'}
        <ConnectorAccess store="eventHubs" value={source} show="advanced" />
      {/if}
      {#if source.type === 'kafka'}
        <Field optional field="groupId" label="group id">
          {#snippet help()}
            Leave it blank unless this source needs offsets of its own. Blank reads as its worker
            group's consumer group, <code>{defaultGroupId()}</code>, so every worker group reads
            every record and rebalances only among its own workers.
          {/snippet}
          <input type="text" bind:value={source.groupId} placeholder={defaultGroupId()} />
        </Field>
      {/if}
      <EncodingField {source} />
      {#if source.type === 'kafka'}
        <KafkaPropsEditor value={source} {kafka} hasTls={tlsSet(source)} />
      {/if}
    </Advanced>
  {:else if isObjectSource(source)}
    {@const store = OBJECT_STORE[source.type]}
    {@const limit = source.type === 'gcsPubSub' ? LIMITS.ackDeadlineSecs : LIMITS.visibilitySecs}
    {#if source.type === 'gcsPubSub'}
      <Field required field="subscription" label="subscription">
        {#snippet help()}
          The Pub/Sub subscription on the topic a bucket's notifications go to, named in full. Give
          it a dead-letter policy: a message whose object cannot be read ends only through it.
        {/snippet}
        <input
          type="text"
          bind:value={source.subscription}
          placeholder="projects/project/subscriptions/subscription"
        />
      </Field>
    {:else}
      <UrlField
        required
        field="queueUrl"
        label="queue URL"
        bind:value={source.queueUrl}
        sends
        placeholder={source.type === 's3Sqs'
          ? 'https://sqs.region.amazonaws.com/account/queue'
          : 'https://account.queue.core.windows.net/queue'}
      >
        {#snippet help()}
          {#if source.type === 's3Sqs'}
            The SQS queue S3 announces new objects on, from any bucket.
          {:else}
            The Storage queue Event Grid sends <code>BlobCreated</code> events to.
          {/if}
        {/snippet}
      </UrlField>
    {/if}
    {#if source.type === 'azureBlobQueue'}
      <Field required field="account" label="account">
        {#snippet help()}
          The storage account holding the blobs. A blob in another account is refused.
        {/snippet}
        <input type="text" bind:value={source.account} />
      </Field>
    {/if}
    <ConnectorAccess {store} value={source} show="credential" />
    <AvroRead value={source} stream={false} />
    <TlsFields value={source} farEnd="source" />
    <Advanced label="Advanced" modified={objectsModified(source)}>
      {#if source.type === 'gcsPubSub'}
        <UrlField
          field="pubsubEndpoint"
          label="Pub/Sub endpoint"
          bind:value={
            () => source.pubsubEndpoint,
            (v) => {
              if (source.type === 'gcsPubSub') source.pubsubEndpoint = v?.trim() || undefined;
            }
          }
          sends
          optional
          placeholder="https://pubsub.googleapis.com"
        >
          {#snippet help()}
            Another Pub/Sub address, such as an emulator's. Left empty, Google's.
          {/snippet}
        </UrlField>
      {/if}
      <ConnectorAccess {store} value={source} show="advanced" />
      {@render objectFramingField(source)}
      <EncodingField {source} />
      <Field optional field="visibilitySecs" label="visibility seconds">
        {#snippet help()}
          How long a received message stays hidden from every other worker. A worker that dies
          holding one hands it on after this long. At most {limit.max}.
        {/snippet}
        <LimitedInput
          value={source.visibilitySecs}
          {limit}
          onchange={(n) => (source.visibilitySecs = n)}
        />
      </Field>
      {#if source.type === 'azureBlobQueue'}
        <Field optional field="maxDeliveries" label="max deliveries">
          {#snippet help()}
            Times a message is received before it is moved to the queue named after this one with
            <code>-poison</code> added.
          {/snippet}
          <LimitedInput
            value={source.maxDeliveries}
            limit={LIMITS.maxDeliveries}
            onchange={(n) => source.type === 'azureBlobQueue' && (source.maxDeliveries = n)}
          />
        </Field>
      {/if}
    </Advanced>
  {:else if isListing(source)}
    {@render listingFields(source)}
  {:else if source.type === 'httpApi'}
    <HttpApiFields {source} />
  {:else if source.type === 'oktaLogs'}
    {@render oktaFields(source)}
  {:else if isTable(source)}
    <TableSourceFields {source} />
  {:else if isSql(source)}
    <SqlSourceFields {source} {readAt} {onsaved} />
  {:else if isReceiver(source)}
    <ReceiverFields {source} />
  {:else if source.type === 'metrics'}
    <Field required field="bucketSeconds" label="bucket seconds">
      {#snippet help()}
        How many seconds of each worker's own metrics go into one row.
      {/snippet}
      <LimitedInput
        value={source.bucketSeconds}
        required
        limit={{ min: 1 }}
        onchange={(n) => source.type === 'metrics' && (source.bucketSeconds = n)}
      />
    </Field>
  {:else}
    <Field field="minLevel" label="min level">
      {#snippet help()}
        The lowest level this source reads. It reads only the log lines its worker keeps (Admin ›
        System › Logging), and never reads trace, which would feed its own reading back into it.
      {/snippet}
      <select
        value={readLevel(source.minLevel)}
        onchange={(e) => {
          // Absent is the default, so choosing it writes nothing: a file states what an author
          // decided, and `info` here is what they left alone.
          const picked = e.currentTarget.value;
          if (source.type === 'logs')
            source.minLevel = picked === DEFAULT_LEVEL ? undefined : picked;
        }}
      >
        {#each LEVELS as level (level)}
          <option value={level}>{level}</option>
        {/each}
      </select>
    </Field>
  {/if}
{/snippet}

{@render fields(source)}

<style>
  /* A choice and the value it asks for, side by side: the value has no
     meaning without the choice above it. */
  .pair {
    display: flex;
    gap: 0.8rem;
    align-items: flex-start;
  }

  .pair > :global(*) {
    flex: 1;
  }

  /* A group of fields that answer one question. */
  .section {
    border-top: 1px solid var(--border);
    padding-top: 0.6rem;
  }

  .section-head {
    margin-bottom: 0.5rem;
  }

  input,
  select,
  .start :global(:is(input, select)) {
    font-family: var(--mono);
  }

  /* Only so the rule above reaches the shared editor's controls: it lays out as if it were not there. */
  .start {
    display: contents;
  }
</style>
