<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the webhook endpoint' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'senders', title: 'Authenticate senders' },
    { id: 'answers', title: 'Responses and errors' },
    { id: 'health', title: 'Health check' },
    { id: 'port', title: 'Open the listener port' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="HTTP receiver source"
  description="Smeltr accepts HTTP POST requests on a path you choose. Configure the source and verify delivery."
  {sections}
>
  <h1>HTTP receiver</h1>
  <p class="lede">
    Smeltr accepts HTTP POST requests on a path you choose. A successful response confirms receipt.
    Check the destination separately to confirm delivery.
  </p>
  <p>
    Use this receiver for webhooks, log shippers and scripts. Every worker in the group listens on
    the configured port. Distribute traffic across workers using the sender or a load balancer.
  </p>

  <h2 id="before-you-start">Prepare the webhook endpoint</h2>
  <ul>
    <li>Pick a port no other receiver of the worker group listens on.</li>
    <li>
      Require a token, a client certificate or both. See
      <a href="#senders">Authenticate senders</a>.
    </li>
    <li>Put each token in a <a href="/docs/secrets">credential</a>.</li>
    <li>
      Open the port on every worker of the group, and give senders one address that reaches them.
      See
      <a href="#port">Open the listener port</a>.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>. Set
    the port and path to match the webhook URL. Choose framing based on whether a request contains a
    single record or multiple lines.
  </p>
  <p>
    This example accepts one record per line at <code>/hooks/ci</code> on port 8088. Install
    <a href="/docs/certificates#connectors"><code>receiver-tls</code></a>
    and set <code>HOOK_TOKEN</code> on each worker.
  </p>
  <pre><code>{@html highlight(json(examples.httpReceiverSource))}</code></pre>
  <ProductScreenshot
    source="http-receiver-source-form"
    height={2000}
    crop={{ x: 608, y: 292, width: 1664, height: 1416 }}
    alt="The HTTP receiver form in the add source dialog: id ci-hooks, port 8088, path /hooks/ci, framing one per line, no tokens yet."
    caption="The same source in the add source dialog, before you add its token and certificate."
  />
  <p>A sender posts a file of lines like this:</p>
  <pre><code
      >curl --data-binary @build.log \
  -H "Authorization: Bearer $HOOK_TOKEN" \
  https://workers.example.com:8088/hooks/ci</code
    ></pre>

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Post a recognizable record to the configured path using the <a href="#example"
        >example request</a
      >. Check for HTTP 200.
    </li>
    <li>
      Find the record at the destination. For line framing, send two lines and confirm they arrive
      as separate records.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The sender cannot connect</strong></dt>
    <dd>
      Check that the port is open on every worker and that the sender's address reaches them. A
      receiver with <code>trustedAuthorities</code> or <code>senderFingerprints</code> refuses a
      sender in the handshake if its certificate has expired, or if no authority there issued it and
      you neither pasted it nor named its fingerprint. With <code>senderNames</code>, it also
      refuses a sender whose certificate is issued to none of those names. A receiver with a Source
      error on the Issues page takes no connections until you fix the error.
    </dd>
    <dt><strong>Every request is answered 401</strong></dt>
    <dd>
      Check that the sender presents <code>Authorization: Bearer &lt;token&gt;</code> with a token one
      of the receiver's credentials holds.
    </dd>
    <dt><strong>Every request is answered 503</strong></dt>
    <dd>
      Check the source's status. A blocked receiver takes nothing until its destinations take
      records again. A full one takes more with more workers.
    </dd>
    <dt><strong>The same records arrive twice</strong></dt>
    <dd>
      A sender that hears no answer may send the request again. With <code>answerAfterDelivery</code
      > on, give the sender a timeout longer than its destinations take to deliver.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="httpReceiver" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    Each record's <code>__source.bytes</code> is what the sender sent for it, and its
    <code>_raw</code> is that decoded as <code>encoding</code> says, or absent when
    <code>encoding</code> is <code>none</code>. <code>__source.remote</code> holds the IP address the
    request came from: the balancer's, when one is in front of the workers.
  </p>
  <FieldsTable names={kind(SOURCES, 'httpReceiver').fields ?? []} />

  <h2 id="senders">Authenticate senders</h2>
  <p>
    Whoever a receiver admits puts records into the worker group's pipelines, so a receiver needs
    <code>tokens</code>, a <code>certificate</code> with <code>trustedAuthorities</code> or
    <code>senderFingerprints</code>, or both. A receiver with neither is refused at load.
  </p>
  <ul>
    <li>
      <strong>Tokens:</strong> a sender presents one as
      <code>Authorization: Bearer &lt;token&gt;</code>. Any other request is refused 401 before any
      of its body is read. Without a certificate, the token crosses the network in the clear, which
      suits a receiver behind a balancer that ends TLS for it.
    </li>
    <li>
      <strong>Client certificates:</strong> under a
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
    The receiver answers 200 as soon as a request is received, so the sender never waits on a
    destination. The records are lost if the worker crashes, or frees their memory in a long outage,
    before it delivers them. With
    <code>answerAfterDelivery</code> on, it answers 200 only once every destination has the request's
    records, so a sender that retries an unanswered request loses nothing.
  </p>
  <dl>
    <dt><strong>200</strong></dt>
    <dd>
      The request is received. With <code>answerAfterDelivery</code> on, every destination has its records.
    </dd>
    <dt><strong>503</strong> with <code>Retry-After</code></dt>
    <dd>
      The receiver is full, <a href="/docs/delivery#hold">blocked</a>, or stopping. It answers a new
      request at once, and a stopping receiver answers every request it holds. A sender may send it
      again.
    </dd>
    <dt><strong>401</strong></dt>
    <dd>The request presents none of the receiver's tokens.</dd>
    <dt><strong>400</strong></dt>
    <dd>
      The body does not read as <code>framing</code> says, such as one that ends partway through a record.
      It is refused whole: none of its records is kept.
    </dd>
    <dt><strong>413</strong></dt>
    <dd>The body, or what it inflates to, is larger than <code>maxRequestBytes</code>.</dd>
    <dt><strong>415</strong></dt>
    <dd>
      The body uses a <code>Content-Encoding</code> other than <code>gzip</code> or
      <code>identity</code>. The receiver inflates a gzip body itself.
    </dd>
    <dt><strong>408</strong></dt>
    <dd>The sender did not send the whole body within 30 seconds.</dd>
  </dl>

  <h2 id="health">Health check</h2>
  <p>
    <code>GET /health</code> on the receiver's port answers 200 while the receiver takes requests
    and 503 while it is full, blocked or stopping. It needs no token, and says only whether the
    receiver takes requests. Point a balancer's health check or a readiness probe at it, so a busy
    worker gets no requests until it can take them. With <code>trustedAuthorities</code> or
    <code>senderFingerprints</code>, it needs a client certificate like any other request.
  </p>

  <h2 id="port">Open the listener port</h2>
  <p>
    Every worker of the group listens on the receiver's <code>port</code>. Open that port to senders
    on each worker, and give senders one address that reaches all of them, such as a balancer's. On
    a Unix host, a request sent while a worker deploys a new configuration waits for it and is
    answered by the new one.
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
    <li><a href="/docs/sources/http-api">HTTP API source</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
    <li><a href="/docs/delivery">Delivery</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
