<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Check pagination and authentication' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'start-and-stop', title: 'Choose the read range' },
    { id: 'how-it-works', title: 'Polling, pagination and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="HTTP API source"
  description="Smeltr polls an API with GET or a fixed JSON POST body. Configure the source and verify delivery."
  {sections}
>
  <h1>HTTP API</h1>
  <p class="lede">
    Smeltr polls an API with GET or a fixed JSON POST body. By default, each response becomes one
    record. Use line framing for text feeds or split JSON arrays in a pipeline.
  </p>
  <p>
    Use this source for a single endpoint and its pages. For the Okta System Log, use the <a
      href="/docs/sources/okta-logs">dedicated Okta source</a
    >.
  </p>

  <h2 id="before-you-start">Check pagination and authentication</h2>
  <ul>
    <li>
      Confirm the endpoint returns JSON or text for a GET request or a POST with a fixed body. For
      one record per line, set <code>framing</code> to <code>lines</code>.
    </li>
    <li>
      Check the pagination scheme. Smeltr can follow a <code>Link: rel="next"</code> header. If the API
      uses a different scheme, each poll reads only the first page.
    </li>
    <li>
      Identify the parameter that filters results by start time. Without a time filter, each poll
      can return records you have already processed.
    </li>
    <li>
      Put each secret header's whole value, such as <code>Bearer &lt;token&gt;</code>, in a
      <a href="/docs/secrets">credential</a>.
    </li>
    <li>Allow workers to reach the address.</li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Enter the URL and credential headers. Enable <code>followLinks</code> for next-page links and
    set <code>sinceParam</code> only if the API supports a time filter.
  </p>
  <p>
    This example polls <code>api.example.com</code> every minute with the <code>Authorization</code>
    value from <code>API_TOKEN</code>. The <code>since</code> parameter limits the time window.
    Parse the response with <code>json</code> and <a href="/docs/steps/unroll">unroll</a> the
    <code>data</code> array to emit one record per event.
  </p>
  <pre><code>{@html highlight(json(examples.httpApiSource))}</code></pre>
  <ProductScreenshot
    source="http-api-source-form"
    height={2300}
    crop={{ x: 608, y: 380, width: 1664, height: 1540 }}
    alt="The HTTP API form in the add source dialog: id events, the URL, pages follow next links, since parameter since."
    caption="The same source in the add source dialog, before you add its credential."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Identify a new event in the API response inside the configured time window. Wait one poll
      interval and look for its ID at the destination.
    </li>
    <li>
      If the event is missing, open <strong>Build → Routes</strong> and look up your source’s
      assigned worker in the <strong>worker</strong> column. Check that worker’s log for the API
      response. Compare the API’s pagination and time filter with <code>followLinks</code> and
      <code>sinceParam</code>.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <p>The worker log shows what the API answered.</p>
  <dl>
    <dt><strong>Refused the credentials (401 or 403)</strong></dt>
    <dd>
      Check that the credential holds the header's whole value, such as
      <code>Bearer &lt;token&gt;</code>, and that the token may read the address.
    </dd>
    <dt><strong>Answered 301 or 302, give the address it leads to</strong></dt>
    <dd>Set <code>url</code> to the address the log names.</dd>
    <dt><strong>The same records arrive on every poll</strong></dt>
    <dd>
      Set <code>sinceParam</code> to the API's query parameter for a start time, or accept that each poll
      reads everything.
    </dd>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Check that <code>framing</code> matches the answer, that the pipeline reads the answer with
      <code>json</code>, and that its <a href="/docs/steps/unroll">unroll</a> step names the array the
      events are in.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="httpApi" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    Each record's <code>__source.bytes</code> is what the API sent for it, and its
    <code>_raw</code> is that decoded as <code>encoding</code> says, or absent when
    <code>encoding</code> is <code>none</code>. <code>__source.url</code> holds the address of the page
    the source read it from.
  </p>
  <FieldsTable names={kind(SOURCES, 'httpApi').fields ?? []} />

  <h2 id="start-and-stop">Choose the read range</h2>
  <p>
    Without <code>sinceParam</code>, every poll asks for everything the API lists, so the source
    delivers the same records again on every poll. Leave the <code>sinceParam</code> parameter out
    of <code>url</code>; the source adds it whenever a poll asks from a time. A <code>start</code>
    of
    <code>new</code>
    needs <code>sinceParam</code>.
  </p>
  <p>
    With <code>sinceParam</code>, the first poll asks for everything, or with <code>start</code> set
    to <code>new</code>, for what happens from the first poll onward. Every later poll asks from the
    start of the last poll every destination took, less <code>sinceOverlapSecs</code>. A restarted
    worker resumes there, so it skips nothing. An API that records events late needs an overlap, and
    the events in the overlap arrive twice.
  </p>

  <h2 id="how-it-works">Polling, pagination and retries</h2>
  <p>
    One worker of the group is assigned the source, and the leader keeps how far it got. Each poll
    sends a GET, or a POST of <code>body</code>, to <code>url</code> with the committed headers and
    the credential headers. With
    <code>followLinks</code>, the source follows each answer's next link within the same poll, but
    only to the same scheme, host and port, because the credentials go with every request. A page
    that holds no records, or a link back to a page the poll already asked, ends the poll.
  </p>
  <p>
    The source holds each answer whole, up to 256 MiB, and asks for the next page only once every
    record of the last one is handed on. It follows no redirects. Each request has 120 seconds to
    connect and read its whole answer. A request that runs longer, or an answer larger than 256 MiB,
    fails.
  </p>
  <p>
    When the API answers 429 or 503, the source waits as long as its
    <code>Retry-After</code> asks, up to an hour. After any other failure it asks the same page again,
    waiting one second at first and up to five minutes.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/okta-logs">Okta System Log source</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
