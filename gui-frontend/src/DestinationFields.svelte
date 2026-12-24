<!--
  One destination's form, by its type: every field it takes but its id. The Destinations page draws it in each row
  and in its add dialog (`NewDestination`), which the Routes page opens too.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import KafkaSecurity from './KafkaSecurity.svelte';
  import { brokersWarning, SECTION_PROPS } from './kafka';
  import SecretRefInput from './SecretRefInput.svelte';
  import ConnectorAccess, { accessModified } from './ConnectorAccess.svelte';
  import Advanced from './Advanced.svelte';
  import Help from './Help.svelte';
  import Field from './Field.svelte';
  import { docsOfType, provideDocs } from './docs.svelte';
  import CompressionLevel from './CompressionLevel.svelte';
  import Nested from './Nested.svelte';
  import UrlField from './UrlField.svelte';
  import KafkaPropsEditor from './KafkaPropsEditor.svelte';
  import PropsEditor from './PropsEditor.svelte';
  import ZoneUrls from './ZoneUrls.svelte';
  import RequestDelivery, { requestDeliveryModified } from './RequestDelivery.svelte';
  import RequestCompression, { compressionModified } from './RequestCompression.svelte';
  import Toggle from './Toggle.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import {
    batchedFormat,
    headerRefusal,
    headerValueRefusal,
    setBatched,
    setSingle,
    tlsRefusal,
    tlsSet,
    type HttpBatched,
  } from './http';
  import TlsFields from './TlsFields.svelte';
  import IcebergFields from './IcebergFields.svelte';
  import DeltaFields from './DeltaFields.svelte';
  import PostgresFields from './PostgresFields.svelte';
  import OtherKeysField from './OtherKeysField.svelte';
  import SchemaRegistryFields from './SchemaRegistryFields.svelte';
  import {
    LIMITS,
    type DestinationDto,
    type BulkAction,
    type Compression,
    type OtlpSignal,
    type Acks,
    type KafkaFacts,
    type Newlines,
    COMPRESSIONS,
    ACKS,
    STORAGE_CLASSES,
    SFTP_MIN_STALL_AFTER,
  } from './api';
  import LimitedInput from './LimitedInput.svelte';
  import { exactBytes } from './bytes';
  import {
    fileCompression,
    httpModified,
    isCloud,
    logAnalyticsModified,
    isObjectStore,
    objectModified,
    prefixOf,
    OBJECT_PREFIX,
    sendsCredential,
    setFormat,
    type Formatted,
  } from './destinations';

  let {
    destination,
    kafka,
  }: {
    destination: DestinationDto;
    /** What this leader's build can do with a Kafka client. */
    kafka: KafkaFacts;
  } = $props();

  provideDocs(() => docsOfType('destination', destination.type));

  /** Properties set by hand: the security section's own are its business,
   * and Advanced's marker speaks only for what Advanced hides. */
  function hasProps(d: DestinationDto): boolean {
    if (d.type !== 'kafka') return false;
    const byHand = (m: Record<string, unknown> | undefined) =>
      Object.keys(m ?? {}).filter((k) => !SECTION_PROPS.includes(k)).length > 0;
    return byHand(d.properties) || byHand(d.credentials);
  }

  /** Drives the Advanced header's marker (STYLE_GUIDE, "Advanced
   * settings"): a collapsed section must say when it hides a live
   * setting. */
  function kafkaModified(d: DestinationDto): boolean {
    if (d.type !== 'kafka') return false;
    return (
      hasProps(d) ||
      (d.compression ?? 'zstd') !== 'zstd' ||
      d.compressionLevel !== undefined ||
      (d.acks ?? 'all') !== 'all' ||
      d.idempotent === true ||
      (d.stallAfterSecs ?? LIMITS.stallAfterSecs.default) !== LIMITS.stallAfterSecs.default
    );
  }

  function eventHubsModified(d: DestinationDto): boolean {
    if (d.type !== 'eventHubs') return false;
    return (
      accessModified('eventHubs', d) ||
      (d.compression ?? 'none') !== 'none' ||
      d.compressionLevel !== undefined ||
      (d.stallAfterSecs ?? LIMITS.stallAfterSecs.default) !== LIMITS.stallAfterSecs.default
    );
  }

  function elasticModified(d: DestinationDto): boolean {
    if (d.type !== 'elasticsearch') return false;
    return (
      d.idField !== undefined ||
      compressionModified(d) ||
      d.zoneUrls !== undefined ||
      d.sniff === true ||
      (d.templatePriority ?? LIMITS.templatePriority.default) !== LIMITS.templatePriority.default ||
      requestDeliveryModified(d, 'maxBulkBytes', LIMITS.maxBulkBytes.default)
    );
  }

  /** Turns off creating data streams, with the settings that only what it creates has. */
  function stopCreating(d: Extract<DestinationDto, { type: 'elasticsearch' }>) {
    delete d.autoCreate;
    delete d.componentTemplates;
    delete d.templatePriority;
  }

  function splunkModified(d: DestinationDto): boolean {
    if (d.type !== 'splunkHec') return false;
    return (
      compressionModified(d) ||
      d.zoneUrls !== undefined ||
      requestDeliveryModified(d, 'maxRequestBytes', LIMITS.maxRequestBytes.default)
    );
  }

  const STREAM_FORMATS = ['json', 'text', 'bytes'] as const;
  /** A Kafka or Event Hubs destination's: Avro registers its schema in a schema registry. */
  const AVRO_STREAM_FORMATS = [...STREAM_FORMATS, 'avro'] as const;
  const OBJECT_FORMATS = ['ndjson', 'json', 'parquet', 'avro', 'csv', 'text', 'bytes'] as const;

  /** An empty text box unsets the field rather than naming `""`. */
  function optional(value: string): string | undefined {
    return value.trim() === '' ? undefined : value;
  }
</script>

{#snippet zoneHelp()}
  A worker in one of these zones sends here instead of to <code>url</code>. Any other worker sends
  to <code>url</code>.
{/snippet}

{#snippet fields(destination: DestinationDto)}
  {#if destination.type === 'kafka'}
    <Field
      required
      field="brokers"
      label="brokers"
      warning={brokersWarning(destination.brokers, destination) ?? null}
    >
      <input type="text" bind:value={destination.brokers} placeholder="host:9092,host2:9092" />
    </Field>
    <Field required field="defaultTopic" label="default topic" overriddenBy="__destination.topic">
      <input type="text" bind:value={destination.defaultTopic} />
    </Field>
    {@render formatFields(destination, AVRO_STREAM_FORMATS, 'json', streamFormatHelp)}
    <TlsFields value={destination} farEnd="destination" kafka />
    <div class="section">
      <div class="section-head uppercase-label">security</div>
      <KafkaSecurity
        value={destination}
        mechanisms={kafka.mechanisms}
        hasTls={tlsSet(destination)}
      />
    </div>
    <Advanced label="Delivery and client properties" modified={kafkaModified(destination)}>
      <Field field="compression" label="compression">
        {#snippet help()}
          Compresses each batch sent to the brokers, saving broker bandwidth for some CPU on the
          worker.
        {/snippet}
        <select
          value={destination.compression ?? 'zstd'}
          onchange={(e) => {
            if (destination.type === 'kafka') {
              destination.compression = e.currentTarget.value as Compression;
              delete destination.compressionLevel;
            }
          }}
        >
          {#each COMPRESSIONS as codec (codec)}
            <option value={codec}>{codec}</option>
          {/each}
        </select>
      </Field>
      <CompressionLevel
        value={destination}
        codec={destination.compression ?? 'zstd'}
        by="librdkafka"
      />
      <Field optional field="acks" label="acks">
        {#snippet help()}
          How many replicas must hold a batch before it counts as delivered. Choose all unless you
          accept losing records: with none or one, a broker that fails can lose records Smeltr
          already counted as delivered.
        {/snippet}
        <select
          value={destination.idempotent ? 'all' : (destination.acks ?? 'all')}
          disabled={destination.idempotent === true}
          onchange={(e) => {
            if (destination.type !== 'kafka') return;
            const v = e.currentTarget.value as Acks;
            if (v === 'all') delete destination.acks;
            else destination.acks = v;
          }}
        >
          {#each ACKS as acks (acks)}
            <option value={acks}>{acks}</option>
          {/each}
        </select>
      </Field>
      <Field optional field="idempotent" label="idempotent">
        {#snippet help()}
          Keeps each partition's records in order, and stops the client's own retries from writing a
          record twice. Needs acks all, and sends at most five requests at a time to each broker,
          which slows delivery to a distant broker.
        {/snippet}
        <Toggle
          bind:checked={
            () => destination.type === 'kafka' && destination.idempotent === true,
            (on) => {
              if (destination.type !== 'kafka') return;
              if (on) {
                destination.idempotent = true;
                delete destination.acks;
              } else delete destination.idempotent;
            }
          }
          ariaLabel="idempotent"
        />
      </Field>
      <Field optional field="stallAfterSecs" label="stall after (seconds)">
        {#snippet help()}
          How long one batch may take to deliver before this destination counts as stalled.
        {/snippet}
        <LimitedInput
          value={destination.stallAfterSecs}
          limit={LIMITS.stallAfterSecs}
          onchange={(n) => destination.type === 'kafka' && (destination.stallAfterSecs = n)}
        />
      </Field>
      <KafkaPropsEditor value={destination} {kafka} hasTls={tlsSet(destination)} />
    </Advanced>
  {:else if destination.type === 'eventHubs'}
    <Field required field="namespace" label="namespace">
      {#snippet help()}
        The Event Hubs namespace: its name in Azure's public cloud, or its host name in another
        cloud.
      {/snippet}
      <input type="text" bind:value={destination.namespace} placeholder="namespace" />
    </Field>
    <Field
      required
      field="defaultEventHub"
      label="default event hub"
      overriddenBy="__destination.topic"
    >
      <input type="text" bind:value={destination.defaultEventHub} />
    </Field>
    <ConnectorAccess
      store="eventHubs"
      value={destination}
      show="credential"
      help={{
        connectionString: "Where the namespace's connection string lives, with the Send right.",
      }}
    />
    {@render formatFields(destination, AVRO_STREAM_FORMATS, 'json', streamFormatHelp)}
    <Advanced label="Delivery" modified={eventHubsModified(destination)}>
      <ConnectorAccess store="eventHubs" value={destination} show="advanced" />
      <Field field="compression" label="compression">
        {#snippet help()}
          How each batch is compressed. gzip is recommended on the Premium and Dedicated tiers.
          Other tiers do not support it. See Microsoft's
          <a
            class="link"
            href="https://learn.microsoft.com/azure/event-hubs/azure-event-hubs-apache-kafka-overview#compression"
            target="_blank"
            rel="noreferrer">Kafka compression for Event Hubs</a
          >.
        {/snippet}
        <select
          value={destination.compression ?? 'none'}
          onchange={(e) => {
            if (destination.type === 'eventHubs') {
              destination.compression = e.currentTarget.value as 'none' | 'gzip';
              delete destination.compressionLevel;
            }
          }}
        >
          <option value="none">none</option>
          <option value="gzip">gzip</option>
        </select>
      </Field>
      <CompressionLevel
        value={destination}
        codec={destination.compression ?? 'none'}
        by="librdkafka"
      />
      <Field optional field="stallAfterSecs" label="stall after (seconds)">
        {#snippet help()}
          How long one batch may take to deliver before this destination counts as stalled.
        {/snippet}
        <LimitedInput
          value={destination.stallAfterSecs}
          limit={LIMITS.stallAfterSecs}
          onchange={(n) => destination.type === 'eventHubs' && (destination.stallAfterSecs = n)}
        />
      </Field>
    </Advanced>
  {:else if destination.type === 'logAnalytics'}
    {@const l = destination}
    <UrlField
      required
      field="endpoint"
      label="endpoint"
      bind:value={l.endpoint}
      sends
      error={tlsRefusal(l.endpoint, l) ?? null}
      placeholder={'https://{name}.{region}.ingest.monitor.azure.com'}
    >
      {#snippet help()}
        The rule's logs ingestion endpoint, or the data collection endpoint linked to it.
      {/snippet}
    </UrlField>
    <Field required field="ruleId" label="rule id">
      {#snippet help()}
        The rule's immutable id, from its JSON view in the Azure portal.
      {/snippet}
      <input type="text" bind:value={l.ruleId} placeholder="dcr-0123456789abcdef0123456789abcdef" />
    </Field>
    <Field required field="stream" label="stream">
      {#snippet help()}
        The rule's stream the rows go to, such as <code>Custom-Events_CL</code>.
      {/snippet}
      <input type="text" bind:value={l.stream} placeholder="Custom-Events_CL" />
    </Field>
    <ConnectorAccess store="logAnalytics" value={l} show="credential" />
    <Advanced label="Advanced" modified={logAnalyticsModified(l)}>
      <TlsFields value={l} farEnd="destination" />
      <ConnectorAccess store="logAnalytics" value={l} show="advanced" />
      <RequestDelivery value={l} sizeLimit={LIMITS.logAnalyticsRequestBytes}>
        {#snippet sizeHelp()}
          A request is sent as soon as it reaches this size. The service refuses a request over {exactBytes(
            LIMITS.logAnalyticsRequestBytes.default,
          )}.
        {/snippet}
      </RequestDelivery>
    </Advanced>
  {:else if destination.type === 'elasticsearch'}
    <UrlField
      required
      field="url"
      label="url"
      bind:value={destination.url}
      sends={sendsCredential(destination)}
      placeholder="https://es.internal:9200"
    />
    <Field required field="defaultIndex" label="default index" overriddenBy="__destination.index">
      <input type="text" bind:value={destination.defaultIndex} />
    </Field>
    <TlsFields value={destination} farEnd="destination" />
    <ConnectorAccess store="elasticsearch" value={destination} show="credential" />
    <Field field="action" label="bulk action">
      {#snippet help()}
        What happens when a document arrives with an id already in the index.
      {/snippet}
      <select
        value={destination.action ?? 'create'}
        onchange={(e) => {
          if (destination.type !== 'elasticsearch') return;
          destination.action = e.currentTarget.value as BulkAction;
          // A data stream takes no `index`.
          if (destination.action === 'index') stopCreating(destination);
        }}
      >
        <option value="create">create &mdash; keep the first copy</option>
        <option value="index">index &mdash; replace it with the new copy</option>
      </select>
    </Field>
    {#if (destination.action ?? 'create') === 'create'}
      <Field optional field="autoCreate" label="auto-create">
        {#snippet help()}
          Turn this on to have the destination create each data stream that does not exist yet, and
          an index template for it. After that, change them in Elasticsearch. The destination adds
          your pipelines' new fields to the data streams it created. It changes no other index or
          data stream. The credential needs the <code>manage_index_templates</code> cluster
          privilege, and the <code>manage</code> and <code>create_doc</code> privileges on the data
          streams. To write to an existing index too, it needs <code>view_index_metadata</code> and
          <code>create_doc</code> on that index.
        {/snippet}
        <Toggle
          bind:checked={
            () => destination.type === 'elasticsearch' && destination.autoCreate === true,
            (on) => {
              if (destination.type !== 'elasticsearch') return;
              if (on) destination.autoCreate = true;
              else stopCreating(destination);
            }
          }
          ariaLabel="auto-create"
        />
      </Field>
    {/if}
    {#if destination.autoCreate}
      <Field optional field="componentTemplates" label="component templates" group>
        {#snippet help()}
          Name the component templates that every data stream the destination creates uses, such as
          one that sets your ILM policy. Create them in Elasticsearch first. Where two set the same
          thing, the later one wins. Each one wins over the field types from your pipelines.
        {/snippet}
        <TokenListInput
          bind:values={
            () => (destination.type === 'elasticsearch' && destination.componentTemplates) || [],
            (names) => {
              if (destination.type !== 'elasticsearch') return;
              if (names.length > 0) destination.componentTemplates = names;
              else delete destination.componentTemplates;
            }
          }
          placeholder="logs-ilm"
        />
      </Field>
    {/if}
    <Advanced label="Advanced" modified={elasticModified(destination)}>
      <Field optional field="idField" label="ID field">
        {#snippet help()}
          The row field each document's ID is read from. Left empty, the ID is read from
          <code>__destination.id</code>, the field a pipeline sets. A row with no ID gets one
          Elasticsearch generates.
        {/snippet}
        <input
          type="text"
          value={destination.idField ?? ''}
          oninput={(e) => {
            if (destination.type === 'elasticsearch')
              destination.idField = optional(e.currentTarget.value);
          }}
          placeholder="__destination.id"
        />
      </Field>
      {#if destination.autoCreate}
        <Field optional field="templatePriority" label="template priority">
          {#snippet help()}
            Raise this above the priority of any other index template that matches a data stream's
            name. Elasticsearch applies the template with the highest priority.
          {/snippet}
          <LimitedInput
            value={destination.templatePriority}
            limit={LIMITS.templatePriority}
            onchange={(n) => {
              if (destination.type === 'elasticsearch') destination.templatePriority = n;
            }}
          />
        </Field>
      {/if}
      <RequestCompression value={destination} />
      <RequestDelivery
        value={destination}
        size="maxBulkBytes"
        sizeLabel="bulk size"
        sizeLimit={LIMITS.maxBulkBytes}
        requests="Bulk requests"
      >
        {#snippet sizeHelp()}
          A bulk request is sent as soon as it reaches this size. Keep it under the largest request
          the cluster takes:
          <a
            class="link"
            href="https://www.elastic.co/guide/en/elasticsearch/reference/current/modules-network.html#http-settings"
            target="_blank"
            rel="noreferrer">Elastic's HTTP settings</a
          >.
        {/snippet}
      </RequestDelivery>
      <ZoneUrls
        value={destination}
        sends={sendsCredential(destination)}
        placeholder="https://es-a.internal:9200"
        help={zoneHelp}
      />
      <Field field="sniff" label="sniff nodes">
        {#snippet help()}
          Learns the cluster's nodes from <code>url</code> and spreads requests across them,
          preferring this worker's zone. Every node must be reachable from the workers, and the
          credential needs the <code>monitor</code> cluster privilege.
        {/snippet}
        <Toggle
          bind:checked={
            () => destination.type === 'elasticsearch' && destination.sniff === true,
            (on) => {
              if (destination.type !== 'elasticsearch') return;
              if (on) destination.sniff = true;
              else {
                delete destination.sniff;
                delete destination.zoneAttribute;
              }
            }
          }
          ariaLabel="sniff nodes"
        />
      </Field>
      {#if destination.sniff}
        <Field optional field="zoneAttribute" label="zone attribute">
          {#snippet help()}
            The node attribute that names a node's zone, set on each node as
            <code>node.attr.&lt;name&gt;</code>.
          {/snippet}
          <input
            type="text"
            placeholder="zone"
            value={destination.zoneAttribute ?? ''}
            oninput={(e) => {
              if (destination.type === 'elasticsearch')
                destination.zoneAttribute = optional(e.currentTarget.value);
            }}
          />
        </Field>
      {/if}
    </Advanced>
  {:else if destination.type === 'splunkHec'}
    <UrlField
      required
      field="url"
      label="url"
      bind:value={destination.url}
      sends={sendsCredential(destination)}
      placeholder="https://splunk.internal:8088"
    >
      {#snippet help()}
        The collector's base address, without <code>/services/collector</code>.
      {/snippet}
    </UrlField>
    <Field required field="token" label="token">
      {#snippet help()}
        The secret holding the HEC token.
      {/snippet}
      <SecretRefInput
        accepts={['text']}
        value={destination.token}
        label="token"
        onchange={(v) => {
          if (destination.type === 'splunkHec') destination.token = v ?? '';
        }}
      />
    </Field>
    <Field field="endpoint" label="endpoint">
      {#snippet help()}
        <code>event</code>: each row is one event, filed under its own top-level
        <code>_time</code>, <code>host</code>, <code>source</code> and
        <code>sourcetype</code>; the fields below fill any it lacks. <code>raw</code>: each row is
        one line of text, filed under the fields below.
      {/snippet}
      <select
        value={destination.endpoint ?? 'event'}
        onchange={(e) => {
          if (destination.type !== 'splunkHec') return;
          destination.endpoint = e.currentTarget.value === 'raw' ? 'raw' : undefined;
          // The event endpoint takes no bytes.
          if (destination.endpoint === undefined && destination.format === 'bytes') {
            delete destination.format;
            delete destination.field;
          }
        }}
      >
        <option value="event">event &mdash; read from the document</option>
        <option value="raw">raw &mdash; one line per row</option>
      </select>
    </Field>
    {@render formatFields(
      destination,
      destination.endpoint === 'raw' ? STREAM_FORMATS : ['json', 'text'],
      'json',
      streamFormatHelp,
    )}
    {@const toEvent = (destination.endpoint ?? 'event') === 'event'}
    {#each ['index', 'sourcetype', 'source', 'host'] as const as key (key)}
      {#snippet keyHelp()}
        {#if toEvent}
          Every record gets this <code>{key}</code> by default. A record's own <code>{key}</code> overwrites
          it. Leave it blank to send none.
        {:else}
          Every record gets this <code>{key}</code>. Leave it blank to omit it from the request.
        {/if}
      {/snippet}
      <Field
        optional
        field={key}
        label={key}
        overriddenBy={key === 'index' ? '__destination.index' : undefined}
        help={key !== 'index' ? keyHelp : undefined}
      >
        <input
          type="text"
          value={destination[key] ?? ''}
          oninput={(e) => {
            if (destination.type === 'splunkHec')
              destination[key] = optional(e.currentTarget.value);
          }}
          placeholder={key === 'index' ? "the token's default" : ''}
        />
      </Field>
    {/each}
    <Field field="acknowledgement" label="delivered when">
      {#snippet help()}
        <em>indexed</em> needs the token's indexer acknowledgement on; <em>received</em>
        needs it off. Under <em>received</em>, smeltr does not send a batch again once Splunk
        accepts it.
      {/snippet}
      <select
        value={destination.acknowledgement ?? 'indexer'}
        onchange={(e) => {
          if (destination.type === 'splunkHec')
            destination.acknowledgement =
              e.currentTarget.value === 'receipt' ? 'receipt' : undefined;
        }}
      >
        <option value="indexer">indexed &mdash; at-least-once</option>
        <option value="receipt">received &mdash; may lose events</option>
      </select>
    </Field>
    <TlsFields value={destination} farEnd="destination" />
    <Advanced label="Advanced" modified={splunkModified(destination)}>
      <RequestCompression value={destination} />
      <RequestDelivery
        value={destination}
        sizeLimit={LIMITS.maxRequestBytes}
        including="its acknowledgement included"
      >
        {#snippet sizeHelp()}
          A request is sent as soon as it reaches this size. Keep it under the largest request the
          collector takes:
          <a
            class="link"
            href="https://docs.splunk.com/Documentation/Splunk/latest/Data/UsetheHTTPEventCollector"
            target="_blank"
            rel="noreferrer">Splunk's HTTP Event Collector</a
          >.
        {/snippet}
      </RequestDelivery>
      <ZoneUrls
        value={destination}
        sends={sendsCredential(destination)}
        placeholder="https://splunk-a.internal:8088"
        help={zoneHelp}
      />
    </Advanced>
  {:else if destination.type === 'http' || destination.type === 'prometheus' || destination.type === 'otlp'}
    {@const h = destination}
    <UrlField
      required
      field="url"
      label="url"
      bind:value={h.url}
      sends={sendsCredential(h)}
      error={tlsRefusal(h.url, h) ?? null}
      placeholder={h.type === 'prometheus'
        ? 'https://prometheus.internal/api/v1/write'
        : h.type === 'otlp'
          ? 'https://otel-collector.internal:4318'
          : 'https://collector.internal/ingest'}
    />
    {#if h.type === 'otlp'}
      <Field field="signal" label="signal">
        {#snippet help()}
          The one signal this destination sends. Each record goes as a log record, a metric data
          point or a span to that signal's path after the url. To send more than one signal, add a
          destination for each.
        {/snippet}
        <select
          value={h.signal ?? 'logs'}
          onchange={(e) => {
            if (h.type !== 'otlp') return;
            const v = e.currentTarget.value as OtlpSignal;
            if (v === 'logs') delete h.signal;
            else h.signal = v;
          }}
        >
          <option value="logs">logs (/v1/logs)</option>
          <option value="metrics">metrics (/v1/metrics)</option>
          <option value="traces">traces (/v1/traces)</option>
        </select>
      </Field>
    {/if}
    {#if h.type === 'prometheus'}
      <Field field="version" label="remote_write version">
        {#snippet help()}
          2.0 also sends each series' metadata and start time. The store must take 2.0; see
          Prometheus's <a
            class="link"
            href="https://prometheus.io/docs/specs/prw/remote_write_spec_2_0/"
            target="_blank"
            rel="noreferrer">remote_write spec</a
          >.
        {/snippet}
        <select
          value={h.version ?? '1.0'}
          onchange={(e) => {
            if (e.currentTarget.value === '2.0') h.version = '2.0';
            else delete h.version;
          }}
        >
          <option value="1.0">1.0</option>
          <option value="2.0">2.0</option>
        </select>
      </Field>
    {/if}
    {#if h.type === 'http'}
      <Field field="body" label="requests">
        <select
          value={h.body === 'single' ? 'single' : 'batched'}
          onchange={(e) => setSingle(h, e.currentTarget.value === 'single')}
        >
          <option value="batched">batched &mdash; many records per request</option>
          <option value="single">single &mdash; one record per request</option>
        </select>
      </Field>
      {#if h.body === 'single'}
        {@render formatFields(h, STREAM_FORMATS, 'json', streamFormatHelp)}
      {:else}
        <Field field="format" label="format" help={batchedHelp}>
          <select
            value={batchedFormat(h)}
            onchange={(e) => setBatched(h, e.currentTarget.value as HttpBatched)}
          >
            <option value="ndjson">ndjson &mdash; one JSON record per line</option>
            <option value="jsonArray">json array &mdash; one array of records</option>
            <option value="text">text &mdash; one field's text per line</option>
            <option value="textArray">text array &mdash; one array of strings</option>
            <option value="bytes">bytes &mdash; one field's bytes per line, as base64</option>
            <option value="bytesArray">bytes array &mdash; one array of base64 strings</option>
          </select>
        </Field>
        {#if h.format === 'text' || h.format === 'bytes'}
          {@const fieldDefault = h.format === 'text' ? '_raw' : '__source.bytes'}
          <Nested>
            <Field optional field="field" label={`${h.format} field`}>
              <input
                type="text"
                value={h.field ?? ''}
                oninput={(e) => (h.field = optional(e.currentTarget.value))}
                placeholder={fieldDefault}
              />
            </Field>
            {#if batchedFormat(h) === 'text'}
              {@render newlinesField(h)}
            {/if}
          </Nested>
        {/if}
      {/if}
    {/if}
    <PropsEditor
      value={h}
      literalKey="headers"
      accepts={['text']}
      labels={{
        literal: 'headers',
        credentials: 'credentials',
        noun: 'header',
        literalName: 'X-Source',
        literalValue: 'smeltr',
        credentialName: 'Authorization',
      }}
      refusal={(key, _credential, val) =>
        headerRefusal(key, h) ?? (val === undefined ? undefined : headerValueRefusal(val))}
    >
      {#snippet literalHelp()}
        Sent with every request, by name and value, committed to the config repo.
      {/snippet}
      {#snippet credentialsHelp()}
        A header whose value is secret, such as <code>Authorization</code>: the secret holds its
        whole value, <code>Bearer &lt;token&gt;</code> included. The value never reaches git.
      {/snippet}
    </PropsEditor>
    <Advanced label="Advanced" modified={httpModified(h)}>
      <TlsFields value={h} farEnd="destination" />
      {#if h.type === 'http' || h.type === 'otlp'}
        <RequestCompression value={h} />
      {/if}
      <RequestDelivery
        value={h}
        sizeLimit={h.type === 'http' ? LIMITS.httpRequestBytes : LIMITS.maxRequestBytes}
      >
        {#snippet sizeHelp()}
          A request is sent as soon as it reaches this size. Keep it under the largest body the
          service accepts, or it refuses the request.
        {/snippet}
      </RequestDelivery>
      <ZoneUrls
        value={h}
        sends={sendsCredential(h)}
        placeholder={h.type === 'prometheus'
          ? 'https://prometheus-a.internal/api/v1/write'
          : h.type === 'otlp'
            ? 'https://otel-collector-a.internal:4318'
            : 'https://collector-a.internal/ingest'}
        help={zoneHelp}
      />
    </Advanced>
  {:else if destination.type === 'iceberg'}
    <IcebergFields value={destination} />
  {:else if destination.type === 'delta'}
    <DeltaFields value={destination} />
  {:else if destination.type === 'postgres'}
    <PostgresFields value={destination} />
  {:else if isObjectStore(destination)}
    {@const o = destination}
    {#if o.type === 'azureBlob'}
      <Field required field="account" label="account">
        <input type="text" bind:value={o.account} />
      </Field>
      <Field required field="container" label="container">
        <input type="text" bind:value={o.container} />
      </Field>
    {:else if o.type === 'sftp'}
      <ConnectorAccess store={o.type} value={o} show="credential" />
      <Field optional field="directory" label="directory">
        {#snippet help()}
          The directory it writes into: absolute, or under the user's home directory. Empty is the
          home directory. It must exist; the folders a prefix names under it are made as needed.
        {/snippet}
        <input
          type="text"
          value={o.directory ?? ''}
          oninput={(e) => {
            if (o.type === 'sftp') o.directory = optional(e.currentTarget.value);
          }}
          placeholder="the user's home"
        />
      </Field>
    {:else}
      <Field required field="bucket" label="bucket">
        <input type="text" bind:value={o.bucket} />
      </Field>
    {/if}
    {#if o.type !== 'sftp'}
      <ConnectorAccess store={o.type} value={o} show="credential" />
    {/if}
    <Field optional field="prefix" label="prefix" overriddenBy="__destination.prefix">
      {#snippet help()}
        What {o.type === 'sftp' ? 'file paths' : 'object keys'} start with.
        <code>%Y %m %d %H %M</code>
        are the write time, UTC.
      {/snippet}
      <input
        type="text"
        value={prefixOf(o)}
        oninput={(e) => {
          const v = e.currentTarget.value;
          if (v === OBJECT_PREFIX) delete o.prefix;
          else o.prefix = v;
        }}
      />
    </Field>
    {@render formatFields(o, OBJECT_FORMATS, 'ndjson', objectFormatHelp)}
    {#if o.format === 'text' || o.format === 'bytes'}
      <Nested>
        {@render newlinesField(o)}
      </Nested>
    {/if}
    {#if o.format === 'parquet'}
      <Nested>
        <Field field="variant" label="variant">
          {#snippet help()}
            <code>json</code>: JSON <code>string</code>. <code>native</code>: native
            <code>variant</code>.
          {/snippet}
          <select
            value={o.variant ?? 'json'}
            onchange={(e) => {
              const v = e.currentTarget.value;
              if (v === 'native') o.variant = v;
              else delete o.variant;
            }}
          >
            <option value="json">json</option>
            <option value="native">native</option>
          </select>
        </Field>
        <OtherKeysField value={o} />
      </Nested>
    {/if}
    {#if isCloud(o)}
      <TlsFields value={o} farEnd="destination" />
    {/if}
    <Advanced
      label={o.type === 'sftp' ? 'Delivery' : 'Endpoint and delivery'}
      modified={objectModified(o)}
    >
      <ConnectorAccess store={o.type} value={o} show="advanced" />
      {#if o.type === 's3'}
        <Field optional field="kmsKeyId" label="KMS key id">
          {#snippet help()}
            The KMS key each object is encrypted under. Left empty, the bucket's default encryption.
          {/snippet}
          <input
            type="text"
            value={o.kmsKeyId ?? ''}
            oninput={(e) => (o.kmsKeyId = optional(e.currentTarget.value))}
            placeholder="the bucket's default"
          />
        </Field>
      {/if}
      <Field field="compression" label="compression">
        {#snippet help()}
          How each file is compressed. The file name's extension shows the compression. Parquet and
          Avro compress inside the file, so they keep their <code>.parquet</code> and
          <code>.avro</code> extensions. For Parquet, zstd is strongly recommended for its balance of
          compression ratio and speed.
        {/snippet}
        <select
          value={fileCompression(o)}
          onchange={(e) => {
            o.compression = e.currentTarget.value as Compression;
            delete o.compressionLevel;
          }}
        >
          {#each COMPRESSIONS.filter((c) => o.format !== 'avro' || c !== 'lz4') as codec (codec)}
            <option value={codec}
              >{o.format === 'avro' && codec === 'gzip' ? 'gzip (deflate)' : codec}</option
            >
          {/each}
        </select>
      </Field>
      <CompressionLevel
        value={o}
        codec={fileCompression(o)}
        by={o.format === 'parquet' ? 'parquet' : 'smeltr'}
      />
      {#if isCloud(o)}
        <Field field="storageClass" label="storage class">
          {#snippet help()}
            What each object is stored as, among the cloud's own classes; Azure calls it the access
            tier. The bucket default is whatever the bucket itself sets.
          {/snippet}
          <select
            value={o.storageClass ?? ''}
            onchange={(e) => {
              if (isCloud(o)) o.storageClass = optional(e.currentTarget.value);
            }}
          >
            <option value="">bucket default</option>
            {#each STORAGE_CLASSES[o.type] as c (c)}
              <option value={c}>{c}</option>
            {/each}
          </select>
        </Field>
      {/if}
      <Field optional field="inFlight" label="parts uploading at once">
        {#snippet help()}
          How many parts of one file upload at once.
        {/snippet}
        <LimitedInput
          value={o.inFlight}
          limit={LIMITS.inFlight}
          onchange={(n) => (o.inFlight = n)}
        />
      </Field>
      <Field optional field="maxObjectBytes" label="largest file">
        {#snippet help()}
          The largest file this destination writes, compressed. Set it to what the tools that read
          the files handle best.
        {/snippet}
        <LimitedInput
          bytes
          value={o.maxObjectBytes}
          limit={LIMITS.maxObjectBytes}
          onchange={(n) => (o.maxObjectBytes = n)}
        />
      </Field>
      <Field optional field="stallAfterSecs" label="stall after (seconds)">
        {#snippet help()}
          How long one store call, or one finishing of the files, may take before it counts as a
          stall. {#if o.type === 'sftp'}At least {SFTP_MIN_STALL_AFTER} on SFTP, so a sign-in finishes
            within it.{/if}
        {/snippet}
        <LimitedInput
          value={o.stallAfterSecs}
          limit={o.type === 'sftp'
            ? { ...LIMITS.stallAfterSecs, min: SFTP_MIN_STALL_AFTER }
            : LIMITS.stallAfterSecs}
          onchange={(n) => (o.stallAfterSecs = n)}
        />
      </Field>
      <Field
        optional
        field="fileIntervalSecs"
        label="file interval (seconds)"
        warning={(o.fileIntervalSecs ?? LIMITS.fileIntervalSecs.default) >
        LIMITS.fileIntervalSecs.default
          ? `Sources feeding this destination are held open for up to ${o.fileIntervalSecs} seconds.`
          : null}
      >
        {#snippet help()}
          The longest time records wait before they are written. A longer wait makes larger files.
          Records are acknowledged only once they are written, so every source feeding this
          destination is held open for up to this long, and after a crash reads up to this long of
          records again.
        {/snippet}
        <LimitedInput
          value={o.fileIntervalSecs}
          limit={LIMITS.fileIntervalSecs}
          onchange={(n) => (o.fileIntervalSecs = n)}
        />
      </Field>
    </Advanced>
  {/if}
{/snippet}

<!-- What a row written as one line does when it holds a line break. -->
{#snippet newlinesField(d: { newlines?: Newlines })}
  <Field field="newlines" label="newlines">
    {#snippet help()}
      <code>escape</code>: keeps each row on one line by writing a newline as <code>\n</code>, a
      carriage return as <code>\r</code> and a backslash as <code>\\</code>. <code>refuse</code>:
      refuses a row that holds a line break.
    {/snippet}
    <select
      value={d.newlines ?? 'escape'}
      onchange={(e) => {
        if (e.currentTarget.value === 'refuse') d.newlines = 'refuse';
        else delete d.newlines;
      }}
    >
      <option value="escape">escape</option>
      <option value="refuse">refuse</option>
    </select>
  </Field>
{/snippet}

{#snippet formatFields(
  d: Formatted,
  formats: readonly string[],
  fallback: string,
  help: Snippet<[readonly string[]]>,
)}
  {#snippet formatHelp()}{@render help(formats)}{/snippet}
  <Field field="format" label="format" help={formatHelp}>
    <select
      value={d.format ?? fallback}
      onchange={(e) =>
        setFormat(
          d,
          e.currentTarget.value,
          fallback,
          formats === OBJECT_FORMATS ? 'file' : 'stream',
        )}
    >
      {#each formats as f (f)}<option value={f}>{f}</option>{/each}
    </select>
  </Field>
  {#if d.format === 'avro' && d.schemaRegistry}
    <Nested>
      <SchemaRegistryFields registry={d.schemaRegistry} />
      <OtherKeysField value={d} />
    </Nested>
  {:else if d.format === 'avro' || d.format === 'csv'}
    <Nested>
      <OtherKeysField value={d} />
    </Nested>
  {/if}
  {#if d.format === 'text' || d.format === 'bytes'}
    {@const fieldDefault = d.format === 'text' ? '_raw' : '__source.bytes'}
    <Nested>
      <Field optional field="field" label={`${d.format} field`}>
        <input
          type="text"
          value={d.field ?? ''}
          oninput={(e) => (d.field = optional(e.currentTarget.value))}
          placeholder={fieldDefault}
        />
      </Field>
    </Nested>
  {/if}
{/snippet}

{#snippet streamFormatHelp(formats: readonly string[])}
  <code>json</code>: the record as JSON.<br />
  <code>text</code>: one field's text.
  {#if formats.includes('bytes')}<br /><code>bytes</code>: one field's bytes, once per record; by
    default <code>__source.bytes</code>, each source record's payload as read.{/if}
  {#if formats.includes('avro')}<br /><code>avro</code>: the record as Avro, its schema registered
    in the schema registry.{/if}
{/snippet}

{#snippet batchedHelp()}
  <code>ndjson</code>: one JSON record per line.<br />
  <code>json array</code>: one JSON array of records.<br />
  <code>text</code>: one field's text per line, each line break in it written as
  <code>\n</code>.<br />
  <code>text array</code>: the same text as a JSON array of strings.<br />
  <code>bytes</code>: one field's bytes per line, as base64; by default
  <code>__source.bytes</code>, each source record's payload as read.<br />
  <code>bytes array</code>: the same bytes as a JSON array of base64 strings.
{/snippet}

{#snippet objectFormatHelp()}
  <code>ndjson</code>: one JSON document per line.<br />
  <code>json</code>: one JSON array.<br />
  <code>parquet</code>: one Parquet file, its columns typed as the pipelines write them.<br />
  <code>avro</code>: one Avro file, its fields typed as the pipelines write them.<br />
  <code>csv</code>: one CSV file, a header row of each column declared, then a row for each
  document.<br />
  <code>text</code>: one line per row, the bare text of one field.<br />
  <code>bytes</code>: one line per source record, the bytes of one field; by default
  <code>__source.bytes</code>, each source record's payload as read.
{/snippet}

{@render fields(destination)}

<style>
  /* A group of fields that answer one question. */
  .section {
    border-top: 1px solid var(--border);
    padding-top: 0.6rem;
  }

  .section-head {
    margin-bottom: 0.5rem;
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
