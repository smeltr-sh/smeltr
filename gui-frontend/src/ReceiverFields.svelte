<!--
  A receiver's own fields: where it listens, who it admits, and what each kind reads from a request.
-->
<script lang="ts">
  import Advanced from './Advanced.svelte';
  import EncodingField from './EncodingField.svelte';
  import Field from './Field.svelte';
  import FramingField from './FramingField.svelte';
  import LimitedInput from './LimitedInput.svelte';
  import ReceiverSourcetypes from './ReceiverSourcetypes.svelte';
  import ReceiverTokens from './ReceiverTokens.svelte';
  import TlsFields from './TlsFields.svelte';
  import Toggle from './Toggle.svelte';
  import TokenListInput from './TokenListInput.svelte';
  import { LIMITS, type OtlpSignal } from './api/types';
  import { tlsSet } from './http';
  import { setFraming, typeOf, type ReceiverSource } from './sources';
  import { validationContext } from './validation.svelte';

  let { source }: { source: ReceiverSource } = $props();

  /** Whether a TLS setting is off its default, for the TLS header's marker. */
  const receiverTlsModified = (s: ReceiverSource): boolean => overTcp(s) && tlsSet(s);

  /** As `receiverTlsModified`, for the limits. */
  function receiverLimitsModified(s: ReceiverSource): boolean {
    return (
      (s.maxRequestBytes ?? LIMITS.receiverRequestBytes.default) !==
        LIMITS.receiverRequestBytes.default ||
      (overTcp(s) &&
        (s.maxConnections !== undefined ||
          s.maxConnectionsPerSender !== undefined ||
          s.idleTimeoutSecs !== undefined))
    );
  }

  /** As `receiverTlsModified`, for the settings under Advanced. */
  function receiverModified(s: ReceiverSource): boolean {
    return (
      s.answerAfterDelivery === true ||
      ((s.type === 'socketReceiver' || s.type === 'httpReceiver') &&
        (s.encoding ?? 'auto') !== 'auto') ||
      (s.type === 'hecReceiver' && s.sourcetypes !== undefined)
    );
  }

  /** The fields each of a receiver's folds holds, by the names the leader's save errors use. */
  const RECEIVER_FOLDS = {
    tls: ['certificate', 'trustedAuthorities', 'senderFingerprints', 'senderNames', 'trustPublic'],
    limits: ['maxRequestBytes'],
    /** These settings are in Limits; their errors are counted there only over TCP. Over UDP they are not shown, so
     * their errors stay in the error bar. */
    connections: ['maxConnections', 'maxConnectionsPerSender', 'idleTimeoutSecs'],
    advanced: ['sourcetypes', 'answerAfterDelivery', 'encoding'],
  };

  const validation = validationContext();
  /** How many of `fields` the last save refused, so a fold folded again still says it holds an error. */
  function refused(fields: string[]): number {
    if (!validation) return 0;
    const id = validation.id();
    return fields.filter((f) => validation.validation.message(id, f) !== null).length;
  }

  /** Whether `s`'s senders connect over TCP, so it holds their connections to its connection limits. */
  function overTcp(s: ReceiverSource): boolean {
    return !(s.type === 'socketReceiver' && s.transport === 'udp');
  }
</script>

<Field required field="port" label="port">
  {#snippet help()}
    The port it listens on. Every worker of the group binds it, so no two receivers share one, but
    OTLP receivers of different signals may, and a UDP port is not the TCP port of that number.
  {/snippet}
  <LimitedInput
    value={source.port}
    limit={{ min: 1, max: 65535 }}
    required
    onchange={(n) => (source.port = n)}
  />
</Field>
{#if source.type === 'otlpReceiver'}
  <Field field="signal" label="signal">
    {#snippet help()}
      What it takes: log records, metric data points or spans, each a record. To take more than one,
      add a receiver for each on the same port.
    {/snippet}
    <select
      value={source.signal ?? 'logs'}
      onchange={(e) => {
        if (source.type !== 'otlpReceiver') return;
        const v = e.currentTarget.value as OtlpSignal;
        source.signal = v === 'logs' ? undefined : v;
      }}
    >
      <option value="logs">logs</option>
      <option value="metrics">metrics</option>
      <option value="traces">traces</option>
    </select>
  </Field>
{/if}
{#if source.type === 'socketReceiver'}
  <Field field="transport" label="transport">
    {#snippet help()}
      What senders send over. Over UDP each datagram is one {typeOf(source) === 'syslogReceiver'
        ? 'message'
        : 'record'}, without TLS. A UDP sender can't be slowed, so datagrams that arrive while the
      receiver can't take them are dropped.
    {/snippet}
    <select
      value={source.transport ?? 'tcp'}
      onchange={(e) => {
        if (source.type !== 'socketReceiver') return;
        const v = e.currentTarget.value as 'tcp' | 'udp';
        source.transport = v === 'tcp' ? undefined : v;
        // The load refuses TLS settings under UDP, which serves no TLS, and any framing but syslog's, which reads a
        // datagram as one message.
        if (v === 'udp') {
          source.certificate = undefined;
          source.trustedAuthorities = undefined;
          delete source.senderFingerprints;
          delete source.senderNames;
          source.maxConnections = undefined;
          source.maxConnectionsPerSender = undefined;
          source.idleTimeoutSecs = undefined;
          if (source.framing !== 'syslog') setFraming(source, 'lines');
          delete source.lineBreaker;
        }
      }}
    >
      <option value="tcp">tcp</option>
      <option value="udp">udp</option>
    </select>
  </Field>
  {#if source.type === 'socketReceiver' && source.transport !== 'udp'}
    <FramingField {source} />
  {/if}
{/if}
{#if source.type === 'httpReceiver'}
  <Field optional field="path" label="path">
    {#snippet help()}
      The path senders POST to. Empty is <code>/</code>.
    {/snippet}
    <input
      type="text"
      value={source.path ?? ''}
      oninput={(e) => {
        if (source.type !== 'httpReceiver') return;
        const v = e.currentTarget.value.trim();
        source.path = v === '' ? undefined : v;
      }}
      placeholder="/"
    />
  </Field>
{/if}
{#if source.type === 'socketReceiver'}
  <Field optional field="allowFrom" label="allow from">
    {#snippet help()}
      {#if source.transport === 'udp'}
        The networks a sender may send from, each a CIDR block. Over UDP only these networks admit a
        sender, and a UDP sender's address can be spoofed.
      {:else}
        The networks a sender may connect from, each a CIDR block. {typeOf(source) ===
        'syslogReceiver'
          ? 'Syslog carries'
          : 'What it receives carries'} no token, so the receiver needs these networks, trusted authorities,
        sender fingerprints, or a combination. With networks and trusted authorities or sender fingerprints,
        a sender must connect from a listed network and present a certificate.
      {/if}
    {/snippet}
    <TokenListInput
      bind:values={
        () => (source.type === 'socketReceiver' && source.allowFrom) || [],
        (cidrs) => {
          if (source.type !== 'socketReceiver') return;
          if (cidrs.length > 0) source.allowFrom = cidrs;
          else delete source.allowFrom;
        }
      }
      placeholder="10.0.0.0/8"
    />
  </Field>
{:else}
  <ReceiverTokens value={source} acknowledges={source.type === 'hecReceiver'}>
    {#snippet help()}
      {#if source.type === 'hecReceiver'}
        Each token a sender may present as <code>Authorization: Splunk &lt;token&gt;</code>, by
        name. Tick acknowledgement for a sender that asks after its requests by ackId.
      {:else if source.type === 's2sReceiver'}
        Each token a forwarder may present as its outputs.conf <code>token</code>, by name.
      {:else if source.type === 'elasticReceiver'}
        Each token a sender may present as <code>Authorization: Bearer &lt;token&gt;</code> or
        <code>ApiKey &lt;token&gt;</code>, or as a Basic password, by name.
      {:else}
        Each token a sender may present as <code>Authorization: Bearer &lt;token&gt;</code>, by
        name.
      {/if}
      With no token, the receiver needs trusted authorities a sender's certificate must chain to, or sender
      fingerprints.
    {/snippet}
  </ReceiverTokens>
{/if}
{#if source.type === 's2sReceiver'}
  <ReceiverSourcetypes value={source}>
    {#snippet help()}
      Where each sourcetype's records end. The first capture group is required and will be dropped.
      A sourcetype not named here is a record per line.
    {/snippet}
  </ReceiverSourcetypes>
{/if}
{#if source.type === 'httpReceiver'}
  <FramingField {source} kindDefault="object" />
{/if}
{#if overTcp(source)}
  <Advanced label="TLS" modified={receiverTlsModified(source)} errors={refused(RECEIVER_FOLDS.tls)}>
    <TlsFields value={source} farEnd="sender" />
  </Advanced>
{/if}
<Advanced
  label="Limits"
  modified={receiverLimitsModified(source)}
  errors={refused(RECEIVER_FOLDS.limits) +
    (overTcp(source) ? refused(RECEIVER_FOLDS.connections) : 0)}
>
  <Field
    optional
    field="maxRequestBytes"
    label={source.type === 'socketReceiver' ? 'message size' : 'request size'}
  >
    {#snippet help()}
      {#if source.type === 's2sReceiver'}
        The largest frame it reads, and the most one record holds.
      {:else if source.type === 'socketReceiver'}
        The largest message it keeps. A larger one is cut to this size.
      {:else}
        The largest request body it reads. A larger one is refused, and a body sent as gzip is held
        to it as it inflates.
      {/if}
    {/snippet}
    <LimitedInput
      bytes
      value={source.maxRequestBytes}
      limit={LIMITS.receiverRequestBytes}
      onchange={(n) => (source.maxRequestBytes = n)}
    />
  </Field>
  {#if overTcp(source)}
    <!-- How many connections a receiver holds open over TCP, and how long it keeps an idle one. -->
    <Field optional field="maxConnections" label="max connections">
      {#snippet help()}
        The most connections it holds open on each worker, at most
        {LIMITS.maxConnections.max.toLocaleString('en-US')}. When it holds that many, a new
        connection takes the place of the one idle longest, if that one has been idle a minute.
        Otherwise the new one is closed. Empty, it may hold as many as the worker's open-file limit
        leaves room for, shared with the worker's other receivers.
      {/snippet}
      <LimitedInput
        value={source.maxConnections}
        limit={LIMITS.maxConnections}
        placeholder="as the worker allows"
        onchange={(n) => (source.maxConnections = n)}
      />
    </Field>
    <Field optional field="maxConnectionsPerSender" label="max connections per sender">
      {#snippet help()}
        The most connections it holds from one address. Past it, a new connection takes the place of
        that address's connection idle longest, if that one has been idle a minute; otherwise the
        new one is closed. Empty, one sender may take them all. Behind a balancer or NAT every
        sender comes from one address, so this limits them all together: set it only against a
        sender that takes the room others need.
      {/snippet}
      <LimitedInput
        value={source.maxConnectionsPerSender}
        limit={{ min: 1, max: source.maxConnections ?? LIMITS.maxConnections.max }}
        placeholder="no limit"
        onchange={(n) => (source.maxConnectionsPerSender = n)}
      />
    </Field>
    <Field optional field="idleTimeoutSecs" label="idle timeout seconds">
      {#snippet help()}
        Closes a connection that sends nothing this long while the receiver waits on it. Empty, an
        idle connection stays open as long as there is room. Some senders lose the first message
        they write to a connection the receiver closed.
      {/snippet}
      <LimitedInput
        value={source.idleTimeoutSecs}
        limit={{ min: 1 }}
        placeholder="none"
        onchange={(n) => (source.idleTimeoutSecs = n)}
      />
    </Field>
  {/if}
</Advanced>
<!-- An S2S receiver's other settings are on the form above, so its Advanced fold would be empty. -->
{#if source.type !== 's2sReceiver'}
  <Advanced
    label="Advanced"
    modified={receiverModified(source)}
    errors={refused(RECEIVER_FOLDS.advanced)}
  >
    {#if source.type === 'hecReceiver'}
      <ReceiverSourcetypes value={source}>
        {#snippet help()}
          Where each raw request's records end, by its <code>sourcetype</code>. The first capture
          group is required and will be dropped. A sourcetype not named here is a record per line.
        {/snippet}
      </ReceiverSourcetypes>
    {/if}
    {#if source.type !== 'socketReceiver'}
      <Field field="answerAfterDelivery" label="answer after delivery">
        {#snippet help()}
          <p>
            Off, the default: a request is answered as soon as it is received, so the sender never
            waits on a destination. The records are lost if the worker crashes, or frees their
            memory in a long outage, before it delivers them.
          </p>
          <p>
            On: a request is answered only once every destination has its records, so a crash loses
            nothing. But a destination can hold records for minutes before it delivers them, and
            many senders give up sooner: they send the request again, the records arrive more than
            once, and the sender can fall behind.
          </p>
        {/snippet}
        <Toggle
          bind:checked={
            () => source.answerAfterDelivery === true,
            (on) => (source.answerAfterDelivery = on ? true : undefined)
          }
          ariaLabel="answer after delivery"
        />
      </Field>
    {/if}
    {#if source.type === 'socketReceiver' || source.type === 'httpReceiver'}
      <EncodingField {source} />
    {/if}
  </Advanced>
{/if}

<style>
  input,
  select {
    font-family: var(--mono);
  }
</style>
