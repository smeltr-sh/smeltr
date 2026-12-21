<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import { DESTINATIONS } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Check the intake endpoint' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'how-it-works', title: 'Request bodies and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="HTTP destination"
  description="Smeltr sends records in HTTP POST requests. Configure the destination and verify the first write."
  {sections}
>
  <h1>HTTP</h1>
  <p class="lede">
    Smeltr sends records in HTTP POST requests. Match the request body and authentication headers to
    the receiving service before enabling the route.
  </p>

  <h2 id="before-you-start">Check the intake endpoint</h2>
  <ul>
    <li>Confirm the service’s intake URL and expected request body format.</li>
    <li>Allow workers to reach the service.</li>
    <li>
      Store the full value of each sensitive header in a <a href="/docs/secrets">credential</a>. For
      <code>Authorization</code>, the credential holds <code>Bearer &lt;token&gt;</code>, prefix
      included.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Enter the full intake URL. Choose NDJSON, a JSON array, text
    lines or one record per request to match the API. Keep sensitive header values in credentials.
  </p>
  <p>
    This example sends a JSON array per batch. Set <code>INTAKE_API_KEY</code> on each worker to the
    value the service expects in <code>DD-API-KEY</code>.
  </p>
  <pre><code>{@html highlight(json(examples.httpDestination))}</code></pre>
  <ProductScreenshot
    source="http-destination-form"
    height={2500}
    crop={{ x: 608, y: 646, width: 1664, height: 1208 }}
    alt="The HTTP form on the Destinations page: id intake, its URL, batched requests as a JSON array, and the header X-Source."
    caption="The Destinations page's HTTP form. Choose batched or one record per request, then the format. Credentials name a secret; Advanced holds the rest."
  />

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send a uniquely identifiable record and check the receiving service for its value.</li>
    <li>
      If delivery stalls, open <a href="/docs/logs-metrics#gui">Status</a> and check the HTTP status in
      the worker log. Compare the request body and headers with the service’s requirements.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The service answers 401 or 403</strong></dt>
    <dd>
      Check that the credential holds the header's whole value, prefix included, such as
      <code>Bearer &lt;token&gt;</code>.
    </dd>
    <dt><strong>The service answers 404 or 405</strong></dt>
    <dd>Give the service's intake URL, path included, not its base address.</dd>
    <dt><strong>The service answers a redirect</strong></dt>
    <dd>Give the URL the service redirects to.</dd>
    <dt><strong>The destination refuses to start, naming a credential</strong></dt>
    <dd>
      The credential's value holds a line break or another control character, often a trailing
      newline pasted from a file. Store it again without one.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="http" />

  <h2 id="how-it-works">Request bodies and retries</h2>
  <p>
    The destination sends every record to the one URL. It reads no <code>__destination</code> field.
  </p>
  <h3 id="bodies">Bodies</h3>
  <p>
    Choose a <code>body</code> and a <code>format</code> from these nine pairs. A batch takes
    <code>lines</code> or <code>jsonArray</code>; one record per request takes <code>single</code>.
  </p>
  <div class="table-scroll">
    <table>
      <thead
        ><tr
          ><th scope="col">body</th><th scope="col">format</th><th scope="col"
            >What the service receives</th
          ></tr
        ></thead
      >
      <tbody>
        <tr
          ><th scope="row">lines (default)</th><td>json (default)</td><td
            >NDJSON: one record per line, as <code>application/x-ndjson</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">jsonArray</th><td>json</td><td
            >One JSON array of records, as <code>application/json</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">lines</th><td>text</td><td
            >One field's text per line, as <code>text/plain</code>. Each record stays one line: with
            newlines escaped, a newline is written as <code>\n</code>, a carriage return as
            <code>\r</code> and a backslash as <code>\\</code>; with newlines refused, a record
            holding a line break is refused.</td
          ></tr
        >
        <tr
          ><th scope="row">jsonArray</th><td>text</td><td
            >One JSON array of one field's text, a string per record, as
            <code>application/json</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">lines</th><td>bytes</td><td
            >One field's bytes per line in base64, as <code>text/plain</code>. The field defaults to
            <code>__source.bytes</code>, each record's original bytes.</td
          ></tr
        >
        <tr
          ><th scope="row">jsonArray</th><td>bytes</td><td
            >One JSON array of one field's bytes, a base64 string per record, as
            <code>application/json</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">single</th><td>json</td><td
            >One record per request, as <code>application/json</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">single</th><td>text</td><td
            >One field's text per request, as <code>text/plain</code>.</td
          ></tr
        >
        <tr
          ><th scope="row">single</th><td>bytes</td><td
            >One field's bytes per request, as <code>application/octet-stream</code>. The field
            defaults to <code>__source.bytes</code>, each record's original bytes.</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    The destination writes bytes in a batch as base64, because bytes may hold line breaks and are
    not JSON text.
  </p>

  <h3 id="answers">Answers</h3>
  <div class="table-scroll">
    <table>
      <thead
        ><tr><th scope="col">The service answers</th><th scope="col">The destination</th></tr
        ></thead
      >
      <tbody>
        <tr
          ><th scope="row">2xx</th><td>counts every record the request carried as delivered.</td
          ></tr
        >
        <tr
          ><th scope="row">408, 429, 500, 502, 503, 504</th><td
            >backs off and sends the request again.</td
          ></tr
        >
        <tr
          ><th scope="row">400, 413, 422</th><td
            >splits the request in halves, and those halves again, until the service takes each
            part. A record the service refuses on its own is refused. <a
              href="/docs/delivery#refused">Choose what happens to refused records →</a
            ></td
          ></tr
        >
        <tr
          ><th scope="row">any other 4xx, such as 401 or 403</th><td
            >refuses every record the request carried, naming the status. <a
              href="/docs/delivery#refused">Choose what happens to refused records →</a
            ></td
          ></tr
        >
        <tr
          ><th scope="row">anything else, a redirect included</th><td
            >stalls, and reports the status and the start of the answer. It never follows a
            redirect.</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    A batch counts as delivered once every request carrying it gets a 2xx. A record resent after a
    failure can arrive twice. Under <code>single</code>, the destination sends a batch's records one
    after another. If a request stalls the destination, it sends the whole batch again.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
