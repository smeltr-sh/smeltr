<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the OTLP exporter' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'paths', title: 'Supported endpoints' },
    { id: 'records', title: 'Incoming records' },
    { id: 'senders', title: 'Authenticate senders' },
    { id: 'answers', title: 'Responses and errors' },
    { id: 'health', title: 'Health check' },
    { id: 'clients', title: 'Supported clients' },
    { id: 'port', title: 'Open the listener port' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
  const curl = `curl -H "Authorization: Bearer $OTEL_TOKEN" \\
  -H "Content-Type: application/json" \\
  -d '{"resourceLogs":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"demo"}}]},
       "scopeLogs":[{"logRecords":[{"severityText":"INFO","body":{"stringValue":"hello"}}]}]}]}' \\
  https://workers.example.com:4318/v1/logs`;
  const otel = `receivers:
  otlp:
    protocols:
      grpc:
      http:

exporters:
  otlphttp:
    endpoint: https://workers.example.com:4318
    headers:
      Authorization: Bearer \${env:OTEL_TOKEN}

service:
  pipelines:
    logs:
      receivers: [otlp]
      exporters: [otlphttp]
    traces:
      receivers: [otlp]
      exporters: [otlphttp]`;
  const sdk = `export OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf
export OTEL_EXPORTER_OTLP_ENDPOINT=https://workers.example.com:4318
export OTEL_EXPORTER_OTLP_HEADERS="Authorization=Bearer%20$OTEL_TOKEN"`;
</script>

<GuideLayout
  title="OTLP receiver source"
  description="Smeltr accepts OTLP over gRPC or HTTP (protobuf or JSON). Configure the source and verify delivery."
  {sections}
>
  <h1>OTLP receiver</h1>
  <p class="lede">
    Smeltr accepts OTLP over gRPC or HTTP (protobuf or JSON). Each source handles one signal. You
    can share a port across sources for logs, traces and metrics. By default, Smeltr responds as
    soon as it receives the request. Enable <code>answerAfterDelivery</code> to wait for every destination
    to receive the records before responding.
  </p>
  <p>
    Use an OpenTelemetry SDK, Collector or other OTLP client. Each signal has its own record fields
    and pipelines. Every worker in the group listens on the configured port. Distribute traffic
    across workers using the sender or a load balancer.
  </p>

  <h2 id="before-you-start">Prepare the OTLP exporter</h2>
  <ul>
    <li>
      Reserve an unused port in the worker group. The one port takes both HTTP and gRPC. Point each
      sender at the port you pick.
    </li>
    <li>
      Require a token, a client certificate or both. See
      <a href="#senders">Authenticate senders</a>.
    </li>
    <li>Put each token in a <a href="/docs/secrets">credential</a>.</li>
    <li>
      Open the port on every worker, and give senders one address that reaches them all. See
      <a href="#port">Open the listener port</a>.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Select the signal and listener port. Point the matching exporter at the worker or load balancer
    and configure the same authentication on both sides.
  </p>
  <p>
    This example accepts logs on port 4318 using <a href="/docs/certificates#connectors"
      ><code>receiver-tls</code></a
    >. Set
    <code>OTEL_TOKEN</code> on each worker and configure the exporter with the same token.
  </p>
  <pre><code>{@html highlight(json(examples.otlpReceiverSource))}</code></pre>
  <ProductScreenshot
    source="otlp-receiver-source-form"
    height={2000}
    crop={{ x: 608, y: 424, width: 1664, height: 1152 }}
    alt="The OTLP receiver form in the add source dialog: id otel-logs, port 4318, signal logs, no tokens yet."
    caption="The same source in the add source dialog, before you add its token and certificate."
  />
  <p>To receive traces from the same senders, add a second source on the same port.</p>
  <pre><code>{@html highlight(json(examples.otlpTracesSource))}</code></pre>
  <p>A sender posts an export of logs like this:</p>
  <pre><code>{curl}</code></pre>

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Send a recognizable export for the selected signal. For the <a href="#example"
        >HTTP JSON example</a
      >, check for HTTP 200 and an empty JSON object.
    </li>
    <li>Look for the exported record at the destination attached to that signal’s route.</li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The sender cannot connect</strong></dt>
    <dd>
      Check that the port is open on every worker, that the sender's address reaches them, and that
      its endpoint names the receiver's port. A receiver with <code>trustedAuthorities</code> or
      <code>senderFingerprints</code>
      refuses a sender in the handshake if its certificate has expired, or if no authority there issued
      it and you neither pasted it nor named its fingerprint. With <code>senderNames</code>, it also
      refuses a sender whose certificate is issued to none of those names. A receiver with a Source
      error on the Issues page takes no connections until you fix the error, unless a receiver of
      another signal is open on its port.
    </dd>
    <dt><strong>Every export gets 401</strong></dt>
    <dd>
      Check that the sender presents <code>Authorization: Bearer &lt;token&gt;</code>, with a token
      one of the receiver's credentials holds.
    </dd>
    <dt><strong>Every export gets 404</strong></dt>
    <dd>
      No receiver on the port takes the signal it sends: add one for it, or stop sending it. Or the
      sender posts to a path other than its signal's, such as <code>/v1/logs</code>.
    </dd>
    <dt><strong>Every export gets 503</strong></dt>
    <dd>
      Check the source's status. A receiver with a Source error on the Issues page takes nothing
      until you fix the error. A blocked receiver takes nothing until its destinations take records
      again. A full one takes more with more workers.
    </dd>
    <dt><strong>The same records arrive twice</strong></dt>
    <dd>
      An exporter that hears no answer may send the export again. With <code
        >answerAfterDelivery</code
      > on, give the exporter a timeout longer than its destinations take to deliver.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="otlpReceiver" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    The resource and instrumentation scope a record came under are <code>__source</code> fields,
    which every record of that scope shares. <code>__source.remote</code> holds the IP address the export
    came from: the balancer's, when one is in front of the workers.
  </p>
  <FieldsTable names={kind(SOURCES, 'otlpReceiver').fields ?? []} />

  <h2 id="paths">Supported endpoints</h2>
  <dl>
    <dt>
      <strong>POST</strong> <code>/v1/logs</code>, <code>/v1/metrics</code>, <code>/v1/traces</code>
    </dt>
    <dd>
      OTLP over HTTP: the body is an <code>Export*ServiceRequest</code> of its signal, protobuf with
      <code>Content-Type: application/x-protobuf</code>, or OTLP's JSON with
      <code>Content-Type: application/json</code>. The receiver answers in the format the export was
      sent in, and inflates a body sent with <code>Content-Encoding: gzip</code>.
    </dd>
    <dt>
      <strong>POST</strong> <code>/opentelemetry.proto.collector.logs.v1.LogsService/Export</code>,
      and the <code>MetricsService</code> and <code>TraceService</code> methods
    </dt>
    <dd>
      OTLP over gRPC, over HTTP/2 in the clear or through TLS: one message per call, plain or
      gzipped as <code>grpc-encoding</code> names it.
    </dd>
    <dt><strong>GET</strong> <code>/health</code></dt>
    <dd>Says whether the port's receivers take exports. See <a href="#health">Health check</a>.</dd>
  </dl>
  <p>
    An export of a signal no receiver on the port takes is refused 404, or
    <code>UNIMPLEMENTED</code> over gRPC.
  </p>

  <h2 id="records">Incoming records</h2>
  <p>
    Each log record, metric data point or span of an export becomes one record, its fields typed as
    OTLP types them. A field it leaves unset is null. Times are datetimes, to the microsecond; IDs
    lowercase hex, and an ID that is all zero, or not 16 and 8 bytes long, is null; an enum is its
    number. <code>attributes</code> and the other variants keep each value's own type: a string, an
    int, a double, a bool, bytes, a list or a map. Read an attribute as text with
    <code>attributes["http.method"] as str</code>.
  </p>
  <h3>Logs</h3>
  <dl>
    <dt><code>time</code>, <code>observedTime</code></dt>
    <dd>When it happened, and when it was seen.</dd>
    <dt><code>severityNumber</code>, <code>severityText</code></dt>
    <dd>The severity as OTLP's number, 1 to 24, and as the sender's text.</dd>
    <dt><code>body</code>, <code>attributes</code></dt>
    <dd>Variants.</dd>
    <dt><code>traceId</code>, <code>spanId</code>, <code>flags</code></dt>
    <dd>The span it was written in.</dd>
    <dt><code>eventName</code>, <code>droppedAttributesCount</code></dt>
    <dd>As the log record gives them.</dd>
  </dl>
  <h3>Metrics</h3>
  <p>One record per data point, each with its metric's fields.</p>
  <dl>
    <dt><code>name</code>, <code>description</code>, <code>unit</code>, <code>metadata</code></dt>
    <dd>Its metric's.</dd>
    <dt><code>type</code></dt>
    <dd>
      <code>gauge</code>, <code>sum</code>, <code>histogram</code>,
      <code>exponentialHistogram</code> or <code>summary</code>.
    </dd>
    <dt><code>aggregationTemporality</code>, <code>isMonotonic</code></dt>
    <dd>1 for delta and 2 for cumulative, where its type has one; whether a sum only grows.</dd>
    <dt><code>startTime</code>, <code>time</code>, <code>attributes</code>, <code>flags</code></dt>
    <dd>The point's.</dd>
    <dt><code>value</code></dt>
    <dd>A gauge's or sum's number, an int or a double as it was sent.</dd>
    <dt><code>count</code>, <code>sum</code>, <code>min</code>, <code>max</code></dt>
    <dd>A histogram's, exponential histogram's or summary's. Counts are doubles.</dd>
    <dt><code>bucketCounts</code>, <code>explicitBounds</code></dt>
    <dd>
      A histogram's buckets: each one's count and each one's upper bound, both arrays of doubles.
    </dd>
    <dt>
      <code>scale</code>, <code>zeroCount</code>, <code>zeroThreshold</code>, <code>positive</code>,
      <code>negative</code>
    </dt>
    <dd>
      An exponential histogram's; <code>positive</code> and <code>negative</code> each hold
      <code>offset</code> and an array of doubles, <code>bucketCounts</code>.
    </dd>
    <dt><code>quantileValues</code></dt>
    <dd>A summary's, an array of <code>quantile</code> and <code>value</code>, both doubles.</dd>
    <dt><code>exemplars</code></dt>
    <dd>A variant list of the point's exemplars.</dd>
  </dl>
  <h3>Traces</h3>
  <dl>
    <dt>
      <code>traceId</code>, <code>spanId</code>, <code>parentSpanId</code>, <code>traceState</code>,
      <code>flags</code>
    </dt>
    <dd>Where the span sits in its trace.</dd>
    <dt><code>name</code>, <code>kind</code></dt>
    <dd>Its name, and OTLP's kind: 1 internal, 2 server, 3 client, 4 producer, 5 consumer.</dd>
    <dt><code>startTime</code>, <code>endTime</code></dt>
    <dd>When it started and ended.</dd>
    <dt><code>attributes</code>, <code>events</code>, <code>links</code></dt>
    <dd>
      Its attributes, and lists of its events, each with its <code>time</code>, <code>name</code>
      and
      <code>attributes</code>, and of the spans it links to.
    </dd>
    <dt><code>statusCode</code>, <code>statusMessage</code></dt>
    <dd>1 ok, 2 error, and why.</dd>
    <dt>
      <code>droppedAttributesCount</code>, <code>droppedEventsCount</code>,
      <code>droppedLinksCount</code>
    </dt>
    <dd>As the span gives them.</dd>
  </dl>

  <h2 id="senders">Authenticate senders</h2>
  <p>
    Anyone a receiver admits can put records into the worker group's pipelines, so a receiver needs
    <code>tokens</code>, a <code>certificate</code> with <code>trustedAuthorities</code> or
    <code>senderFingerprints</code>, or both. The leader refuses a receiver with neither.
  </p>
  <ul>
    <li>
      <strong>Tokens:</strong> a sender presents one as
      <code>Authorization: Bearer &lt;token&gt;</code>, set as a header on its exporter. The
      receiver refuses any other request before reading its body. Without a certificate, the token
      crosses the network in the clear, so use a token alone only behind a balancer that terminates
      TLS.
    </li>
    <li>
      <strong>Client certificates:</strong> with a
      <a href="/docs/certificates#connectors">certificate</a>, the receiver serves TLS with it. With
      <code>trustedAuthorities</code>
      or <code>senderFingerprints</code>, every connection, health checks included, must present a
      certificate that one of the authorities issued, or one that you pasted into
      <code>trustedAuthorities</code> or named by fingerprint.
    </li>
  </ul>
  <p>With both, a sender presents a certificate and a token.</p>

  <h2 id="answers">Responses and errors</h2>
  <p>
    The receiver answers success as soon as an export is received, so the exporter never waits on a
    destination. The records are lost if the worker crashes, or frees their memory in a long outage,
    before it delivers them. With
    <code>answerAfterDelivery</code> on, it answers success only once every destination has the
    export's records, so an exporter that retries an unanswered export loses nothing. Each refusal
    below carries an OTLP <code>Status</code>
    whose message says why. The receiver takes an export whole or refuses it whole. An export whose body
    does not read as an OTLP export of the receiver's signal is answered as success and becomes one record
    that is <code>Unparsable</code>, with the reason. Routes →
    <a href="/docs/routing/exceptions">Exceptions</a> → <code>Unparsable</code> decides what happens
    to it. Over gRPC, the same answers are
    <a href="#grpc">gRPC status codes</a>.
  </p>
  <dl>
    <dt><strong>200</strong></dt>
    <dd>
      The export is received. With <code>answerAfterDelivery</code> on, every destination has its
      records. The body is an empty
      <code>Export*ServiceResponse</code>, <code>{'{}'}</code> in JSON.
    </dd>
    <dt><strong>503</strong>, with <code>Retry-After</code></dt>
    <dd>
      The receiver is full, <a href="/docs/delivery#hold">blocked</a>, stopping or not open, or the
      sender took more than 30 seconds to send the whole body. It refuses a new export at once, and
      a stopping receiver answers every export it has. An exporter may send it again.
    </dd>
    <dt><strong>401</strong></dt>
    <dd>
      The request has no token, gives one other than as <code>Bearer &lt;token&gt;</code>, or gives
      one the receiver does not hold.
    </dd>
    <dt><strong>400</strong></dt>
    <dd>
      The body broke off, or does not decompress as its <code>Content-Encoding</code> says. An exporter
      may drop it.
    </dd>
    <dt><strong>413</strong></dt>
    <dd>
      The body, or what it inflates to, is larger than <code>maxRequestBytes</code>, or its records
      hold more decoded than a receiver holds at once. Send smaller exports.
    </dd>
    <dt><strong>404</strong></dt>
    <dd>No receiver on the port takes the export's signal. An exporter may drop it.</dd>
    <dt><strong>415</strong></dt>
    <dd>
      The body's <code>Content-Type</code> is neither <code>application/x-protobuf</code> nor
      <code>application/json</code>, or its <code>Content-Encoding</code> is other than
      <code>gzip</code> or <code>identity</code>.
    </dd>
  </dl>

  <h3 id="grpc">gRPC status codes</h3>
  <p>
    Over gRPC, an export is answered <code>OK</code> when HTTP would answer 200, with an empty
    <code>Export*ServiceResponse</code>. A refusal is <code>UNAVAILABLE</code> where HTTP says 503,
    which an exporter may send again; <code>UNAUTHENTICATED</code> where it says 401;
    <code>INVALID_ARGUMENT</code> where it says 400, 413 or 415, which an exporter may drop; and
    <code>UNIMPLEMENTED</code> where it says 404, and for a <code>grpc-encoding</code> other than
    <code>gzip</code> or <code>identity</code>. Its <code>grpc-message</code> says why. A request
    whose
    <code>content-type</code> is not <code>application/grpc</code> is a plain 415.
  </p>

  <h2 id="health">Health check</h2>
  <p>
    <code>GET /health</code> on the receiver's port answers 200 while every open receiver on it
    takes exports and 503 while one is full, blocked or stopping. It needs no token. Point a
    balancer's health check or a readiness probe at it, so a busy worker gets no exports until it
    can take them. With <code>trustedAuthorities</code> or <code>senderFingerprints</code>, it needs
    a client certificate like any other request.
  </p>

  <h2 id="clients">Supported clients</h2>
  <p>
    Any sender of OTLP works: over HTTP, as protobuf or JSON, or over gRPC, plain or gzipped. Over
    gRPC, a sender presents its token as the <code>authorization</code> metadata,
    <code>Bearer &lt;token&gt;</code>.
  </p>
  <ul>
    <li>The OpenTelemetry Collector's <code>otlphttp</code> and <code>otlp</code> exporters.</li>
    <li>OpenTelemetry SDKs, with their exporters on any OTLP protocol.</li>
    <li>
      Fluent Bit's <code>opentelemetry</code> output, and Vector's <code>opentelemetry</code> sink.
    </li>
  </ul>
  <p>
    This OpenTelemetry Collector configuration sends logs and traces to the port of the
    <a href="#example">example</a>'s two receivers, with
    <code>OTEL_TOKEN</code> set in the collector's environment:
  </p>
  <pre><code>{otel}</code></pre>
  <p>An SDK reads the same from its environment:</p>
  <pre><code>{sdk}</code></pre>

  <h2 id="port">Open the listener port</h2>
  <p>
    Every worker in the group listens on the receiver's <code>port</code>. Open that port to senders
    on each worker, and give senders one address that reaches them all, such as a balancer's. On a
    Unix host, an export sent while a worker deploys a new configuration waits, and the new
    configuration answers it.
  </p>
  <ul>
    <li>
      On Kubernetes, add a Service that sends to the port:
      <a href="/docs/enroll-worker/kubernetes#receiver">Expose a receiver</a>.
    </li>
    <li>
      On a host or in a container, open the host's firewall or publish the container's port:
      <a href="/docs/enroll-worker/host">Enroll a worker on a host</a>.
    </li>
  </ul>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/http-receiver">HTTP receiver source</a></li>
    <li><a href="/docs/sources/hec-receiver">HEC receiver source</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
    <li><a href="/docs/delivery">Delivery</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
