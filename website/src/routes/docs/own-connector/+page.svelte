<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import WorkflowDiagram from '#lib/components/WorkflowDiagram.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import readEvents from '../../../../static/examples/own-connector/read_events.py?raw';
  import writeAlerts from '../../../../static/examples/own-connector/write_alerts.py?raw';
  const sections = [
    { id: 'no-program', title: 'When you need no program' },
    { id: 'example', title: 'The example' },
    { id: 'read', title: 'Read from the system' },
    { id: 'write', title: 'Write to the system' },
    { id: 'for-real', title: 'Run it for real' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'see-also', title: 'See also' },
  ];
</script>

<GuideLayout
  title="Connect a system with no connector"
  description="For a system smeltr has no connector for, run a small program that talks to the system and to smeltr over HTTP, and lose no record."
  {sections}
>
  <h1>Connect a system with no connector</h1>
  <p class="lede">
    Smeltr reads from the systems on its <a href="/docs/sources">Sources</a> list and writes to
    those on its <a href="/docs/destinations">Destinations</a> list. For any other system, run a small
    program of your own beside it. The program talks to the system in the system's own way, and to smeltr
    over HTTP. Smeltr does the rest: pipelines, routing, retries and delivery.
  </p>
  <WorkflowDiagram kind="ownConnector" />

  <h2 id="no-program">When you need no program</h2>
  <ul>
    <li>
      A system that can POST JSON or lines of text, such as a webhook: send it straight to an
      <a href="/docs/sources/http-receiver">HTTP receiver</a>.
    </li>
    <li>
      An API that answers a GET, or a POST of a fixed body, with JSON or lines of text: read it with
      the <a href="/docs/sources/http-api">HTTP API source</a>.
    </li>
    <li>
      A service that takes a POST of JSON or lines of text: send to it with the
      <a href="/docs/destinations/http">HTTP destination</a>.
    </li>
  </ul>

  <h2 id="example">The example</h2>
  <p>
    An app keeps its events in a SQLite database. Smeltr has no SQLite source, and you want the
    events in your pipelines. Your pipelines then send alerts to a second SQLite database, which
    your ticketing tool reads. Smeltr has no destination for that either.
  </p>
  <p>Two programs do this, one for each direction. Each uses only Python's standard library.</p>
  <ul>
    <li>
      <a href="/examples/own-connector/read_events.py" download>read_events.py</a> reads new rows and
      sends them to smeltr.
    </li>
    <li>
      <a href="/examples/own-connector/write_alerts.py" download>write_alerts.py</a> takes what smeltr
      sends and writes it.
    </li>
  </ul>

  <h2 id="read">Read from the system</h2>
  <h3 id="read-receiver">Add an HTTP receiver</h3>
  <ol>
    <li>
      On <strong>Sources</strong>, choose <strong>+ Add source</strong>, then
      <strong>HTTP receiver</strong>.
    </li>
    <li>
      Set <strong>id</strong> to <code>app-events</code>, <strong>port</strong> to
      <code>8088</code>, and <strong>framing</strong> to <code>lines</code>.
    </li>
    <li>Add a token, held in a <a href="/docs/secrets">credential</a>.</li>
    <li>Open <strong>Advanced</strong> and turn on <strong>answer after delivery</strong>.</li>
    <li>
      Route <code>app-events</code> to a pipeline whose first step is a
      <a href="/docs/parsers">JSON parser</a> on <code>_raw</code>, so each row's columns become
      fields.
    </li>
  </ol>

  <ProductScreenshot
    source="own-connector-receiver-form"
    width={3840}
    height={2160}
    crop={{ x: 1088, y: 208, width: 1664, height: 1744 }}
    alt="The new HTTP receiver form: id app-events, port 8088, the token reader held in app-events-token, framing lines, and answer after delivery on under Advanced."
    caption="The receiver, before you choose Add."
  />

  <h3 id="read-run">Run the program</h3>
  <pre><code
      >RECEIVER_URL=http://workers.example.com:8088/ TOKEN=&lt;the token&gt; python3 read_events.py app.db events</code
    ></pre>
  <pre><code>{readEvents}</code></pre>

  <h3 id="read-why">Why it loses no row</h3>
  <p>
    The program keeps its place in a file. Its place is the id of the last row smeltr answered 200
    for. With <strong>answer after delivery</strong> on, a 200 means every destination has the rows, so
    that is the only answer that moves the place.
  </p>
  <div class="table-scroll">
    <table>
      <thead
        ><tr><th scope="col">The receiver answers</th><th scope="col">The program</th></tr></thead
      >
      <tbody>
        <tr><th scope="row">200</th><td>saves its place past the rows it sent</td></tr>
        <tr
          ><th scope="row">503</th><td
            >waits as long as <code>Retry-After</code> says, then sends the same rows again</td
          ></tr
        >
        <tr
          ><th scope="row">400, 401 or 413</th><td
            >stops and prints the answer, since the same rows would get the same answer</td
          ></tr
        >
        <tr
          ><th scope="row">no answer, or anything else</th><td
            >waits 5 seconds, then sends the same rows again</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    If the program stops for any reason, it starts again from its saved place. Rows sent again after
    a lost answer arrive twice.
  </p>
  <p>
    It sends up to 500 rows in each request. A request larger than the receiver's
    <strong>request size</strong>, under <strong>Limits</strong>, is refused with a 413. Lower
    <code>ROWS_PER_REQUEST</code>, or raise <strong>request size</strong>.
  </p>
  <p>
    The program's timeout must be longer than your slowest destination takes to deliver, since the
    200 waits for it. The sample waits up to 5 minutes.
  </p>

  <h3 id="read-test">Test it</h3>
  <p>
    Add a row to the app's table. Then <a href="/docs/capture-sample">capture</a> from
    <code>app-events</code>, and the row arrives as a record.
  </p>

  <h2 id="write">Write to the system</h2>
  <h3 id="write-destination">Add an HTTP destination</h3>
  <ol>
    <li>
      Store <code>Bearer &lt;a token you choose&gt;</code> in a
      <a href="/docs/secrets">credential</a>.
    </li>
    <li>
      On <strong>Destinations</strong>, choose <strong>+ Add destination</strong>, then
      <strong>HTTP</strong>.
    </li>
    <li>
      Set <strong>id</strong> to <code>alerts</code> and <strong>url</strong> to the program's
      address, such as <code>http://localhost:8090/</code>.
    </li>
    <li>
      Under <strong>credentials</strong>, add the header <code>Authorization</code>, held in that
      credential.
    </li>
    <li>Deliver the alerts your pipelines make to <code>alerts</code>.</li>
  </ol>
  <ProductScreenshot
    source="own-connector-destination-form"
    width={3840}
    height={2160}
    crop={{ x: 1088, y: 480, width: 1664, height: 1202 }}
    alt="The new HTTP destination form: id alerts, url http://localhost:8090/, and the credential header Authorization held in alerts-authorization."
    caption="The destination, before you choose Add."
  />
  <p>
    The destination sends a credential only over HTTPS or to localhost. Run the program on the
    worker's host, or put it behind HTTPS.
  </p>

  <h3 id="write-run">Run the program</h3>
  <pre><code>TOKEN=&lt;the token you chose&gt; python3 write_alerts.py 8090 alerts.db</code></pre>
  <pre><code>{writeAlerts}</code></pre>

  <h3 id="write-why">Why it loses no record</h3>
  <p>
    Each request is lines of JSON, one record per line. The program answers 200 only once it has
    written every record of the request.
  </p>
  <div class="table-scroll">
    <table>
      <thead
        ><tr
          ><th scope="col">The program answers</th><th scope="col">when</th><th scope="col"
            >The destination</th
          ></tr
        ></thead
      >
      <tbody>
        <tr
          ><th scope="row">200</th><td>every record is written</td><td
            >counts every record of the request as delivered</td
          ></tr
        >
        <tr
          ><th scope="row">503</th><td>the database is busy</td><td
            >waits, then sends the request again</td
          ></tr
        >
        <tr
          ><th scope="row">400</th><td>a record is not JSON with an <code>id</code></td><td
            >splits the request until that record is alone, then refuses it.
            <a href="/docs/delivery#refused">Choose what happens to refused records →</a></td
          ></tr
        >
        <tr
          ><th scope="row">401</th><td>the token is wrong</td><td
            >refuses every record of the request</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    The destination also sends a request again when no answer comes, so a record can arrive twice.
    The program writes each record under its <code>id</code>, so a second copy replaces the first.
  </p>

  <h3 id="write-test">Test it</h3>
  <p>Send one record to <code>alerts</code>, then look for it in the table:</p>
  <pre><code>sqlite3 alerts.db "SELECT record FROM alerts"</code></pre>

  <h2 id="for-real">Run it for real</h2>
  <ul>
    <li>
      Smeltr does not start, stop or watch your programs. Run each as you run any service, so it
      starts again when it stops.
    </li>
    <li>
      Run one copy of the reader for each table. Two copies would each send every row, since they
      share no place.
    </li>
    <li>
      Every worker in the group sends to the destination's <strong>url</strong>. To run more than
      one copy of the writer, put a load balancer at that url.
    </li>
    <li>
      Give the receiver a <a href="/docs/certificates#connectors">certificate</a> when the reader sends
      over a network, so its token is not sent in the clear.
    </li>
  </ul>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The reader stops on 401.</strong></dt>
    <dd><code>TOKEN</code> is not one of the receiver's tokens.</dd>
    <dt><strong>The reader gets 503 again and again.</strong></dt>
    <dd>
      The receiver is full or <a href="/docs/delivery#hold">held</a>, because a destination is not
      taking records.
    </dd>
    <dt><strong>Records are refused with a 401.</strong></dt>
    <dd>The credential is not <code>Bearer </code> followed by the writer's <code>TOKEN</code>.</dd>
    <dt><strong>Records are refused as "not JSON with an id".</strong></dt>
    <dd>The records sent to <code>alerts</code> have no <code>id</code> field.</dd>
  </dl>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources/http-receiver">HTTP receiver</a>: every answer it gives</li>
    <li>
      <a href="/docs/destinations/http">HTTP destination</a>: every answer it reads, and its bodies
    </li>
    <li><a href="/docs/delivery">Delivery</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
