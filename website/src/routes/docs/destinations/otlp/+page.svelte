<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import { DESTINATIONS } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Check protocol and access' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'records', title: 'Outgoing records' },
    { id: 'requests', title: 'Requests' },
    { id: 'answers', title: 'Responses and errors' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
  const carry = `resource = __source.resource;
scope = {name: __source.scope.name, version: __source.scope.version, attributes: __source.scope.attributes};`;
</script>

<GuideLayout
  title="OTLP destination"
  description="Smeltr exports logs, metrics or traces over OTLP/HTTP using protobuf. Configure the destination and verify the first write."
  {sections}
>
  <h1>OTLP</h1>
  <p class="lede">
    Smeltr exports logs, metrics or traces over OTLP/HTTP using protobuf. Create a separate
    destination for each signal you want to send.
  </p>

  <h2 id="before-you-start">Check protocol and access</h2>
  <ul>
    <li>
      Find the endpoint's OTLP/HTTP address, without a signal's path. A Collector's
      <a
        href="https://github.com/open-telemetry/opentelemetry-collector/blob/main/receiver/otlpreceiver/README.md"
        >OTLP receiver</a
      > listens on port 4318.
    </li>
    <li>Make sure the endpoint takes protobuf over HTTP. gRPC and OTLP/JSON are not sent.</li>
    <li>Allow workers to reach the endpoint.</li>
    <li>
      Store the full value of each sensitive header in a <a href="/docs/secrets">credential</a>. For
      <code>Authorization</code>, the credential holds <code>Bearer &lt;token&gt;</code>, prefix
      included.
    </li>
    <li>To send more than one signal, add a destination for each.</li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Set <code>url</code> to the base endpoint without a signal
    path. Select the <code>signal</code> that matches your records and configure any required headers.
  </p>
  <p>
    This example sends spans to a Collector. Store the complete <code>Authorization</code> header
    value in the <code>OTEL_TOKEN</code> credential.
  </p>
  <pre><code>{@html highlight(json(examples.otlpDestination))}</code></pre>
  <p>To pass a received record's resource and scope on, set them from <code>__source</code>:</p>
  <pre><code>{carry}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Send a test record for the selected signal. For the traces example, use a span with a
      recognizable name.
    </li>
    <li>
      Look for the record in the Collector’s debug exporter or the downstream backend. If <a
        href="/docs/logs-metrics#gui">Status</a
      >
      reports a stall, check the HTTP response code in the worker log.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Every record is refused</strong></dt>
    <dd>
      The refusal names the field at fault. A span needs a <code>traceId</code> and a
      <code>spanId</code>; a metric data point needs a <code>type</code>. A pipeline renames a
      record's own fields to them.
    </dd>
    <dt><strong>The endpoint answers 404</strong></dt>
    <dd>
      Give the endpoint's address without a signal's path; the destination adds the path itself.
    </dd>
    <dt><strong>The endpoint answers 415</strong></dt>
    <dd>The endpoint does not take OTLP/HTTP protobuf. Point it at its OTLP/HTTP port.</dd>
    <dt><strong>The endpoint answers 401 or 403</strong></dt>
    <dd>
      Check that the credential holds the header's whole value, prefix included, such as
      <code>Bearer &lt;token&gt;</code>.
    </dd>
    <dt><strong>Records arrive without their resource or scope</strong></dt>
    <dd>
      Set <code>resource</code> and <code>scope</code> from <code>__source</code> in the pipeline,
      as in the <a href="#example">example</a>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="otlp" />

  <h2 id="records">Outgoing records</h2>
  <p>
    Each record is one log record, metric data point or span, in the form the <a
      href="/docs/sources/otlp-receiver#records">OTLP receiver</a
    > of the same signal gives, so a record the receiver gave can be sent on as it is. Two fields of the
    record say what it came under:
  </p>
  <dl>
    <dt><code>resource</code></dt>
    <dd>
      An object of the resource's attributes, as the receiver's <code>__source.resource</code>.
    </dd>
    <dt><code>scope</code></dt>
    <dd>
      An object of the instrumentation scope's <code>name</code>, <code>version</code> and
      <code>attributes</code>, as the receiver's <code>__source.scope</code> fields.
    </dd>
  </dl>
  <p>
    A record without them goes under an empty resource or scope. A field OTLP has no place for is
    left out. A metric data point's <code>type</code> is its metric's: <code>gauge</code>,
    <code>sum</code>, <code>histogram</code>, <code>exponentialHistogram</code> or
    <code>summary</code>.
  </p>
  <p>
    A value keeps its record's type, so an attribute that was bytes is sent as its base64 text. A
    NaN or an infinity is null in a record, because JSON holds neither. In a list, a null is sent as
    NaN; a lone null is left unset.
  </p>
  <p>
    The destination refuses a record it cannot send as its signal, such as a span with no
    <code>traceId</code>, and names why.
    <a href="/docs/delivery#refused">Choose what happens to it →</a>
  </p>

  <h2 id="requests">Requests</h2>
  <p>
    Each request goes to the signal's path added to <code>url</code>: <code>/v1/logs</code>,
    <code>/v1/metrics</code> or <code>/v1/traces</code>. It groups records by resource, then by
    scope, and for metrics by metric, each group once, with its records in the order they came.
  </p>
  <p>
    The destination sends <code>inFlight</code> requests at once to start with, and more as its buffer
    allows, so records of one series or trace may arrive out of order.
  </p>

  <h2 id="answers">Responses and errors</h2>
  <p>
    It reads each answer as the <a href="/docs/destinations/http#answers">HTTP destination</a> does.
    A 2xx whose <code>partialSuccess</code> says the endpoint refused some of the request counts the
    request as delivered, and what was refused in
    <code>smeltr_destination_unwritten_total</code>, with the endpoint's message in the worker's
    log.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/otlp-receiver">OTLP receiver source</a></li>
    <li><a href="/docs/destinations/http">HTTP destination</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
