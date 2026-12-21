<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the collector and token' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'how-it-works', title: 'Event formatting and delivery' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Splunk HEC destination"
  description="Smeltr sends events to Splunk through the HTTP Event Collector (HEC). Configure the destination and verify the first write."
  {sections}
>
  <h1>Splunk HEC</h1>
  <p class="lede">
    Smeltr sends events to Splunk through the HTTP Event Collector (HEC). The token determines which
    indexes the route can write to.
  </p>

  <h2 id="before-you-start">Prepare the collector and token</h2>
  <ul>
    <li>Create a HEC token in Splunk and allow it to write to the target indexes.</li>
    <li>Allow workers to reach the collector's port.</li>
    <li>
      Put the token alone, without the <code>Splunk</code> prefix, in a
      <a href="/docs/secrets">credential</a>.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Set <code>url</code> to the collector’s base address. Smeltr adds
    the endpoint path. Choose the index and sourcetype for incoming events.
  </p>
  <p>
    Set <code>SPLUNK_HEC_TOKEN</code> on each worker to the token alone. Leave out the
    <code>Splunk</code> prefix.
  </p>
  <pre><code>{@html highlight(json(examples.splunkDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send an event with a unique value through the route and search the target index for it.</li>
    <li>
      Inspect the event time, host, source and sourcetype. If the event is missing, widen the search
      time range and check the token’s allowed indexes.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The URL is refused</strong></dt>
    <dd>
      Give the base address, such as <code>https://splunk.example.com:8088</code>, not one ending in
      <code>/services/collector</code>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="splunkHec" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'splunkHec').reads ?? []} />

  <h2 id="how-it-works">Event formatting and delivery</h2>
  <h3 id="event-and-raw-endpoints">Event and raw endpoints</h3>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">endpoint</th><th scope="col">What Splunk receives</th></tr></thead>
      <tbody>
        <tr
          ><th scope="row">event (default)</th><td
            >Each record is the event of its own HEC envelope. A record's top-level
            <code>_time</code>, <code>host</code>, <code>source</code> and
            <code>sourcetype</code> file the event; the destination's settings fill in any it lacks.
            <code>_time</code>
            is Unix seconds or a datetime.</td
          ></tr
        >
        <tr
          ><th scope="row">raw</th><td
            >Each record is sent as one line of text. Every line gets the destination's host, source
            and sourcetype.</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    Both endpoints use the index you set on the destination. If you leave it blank, Splunk uses the
    HEC token’s default index. To send an individual record to a different index, set
    <code>__destination.index</code> in your pipeline. Make sure the token can write to that index.
  </p>
  <h3 id="acknowledgement">Acknowledgement</h3>
  <div class="table-scroll">
    <table>
      <thead
        ><tr
          ><th scope="col">acknowledgement</th><th scope="col">When a batch counts as delivered</th
          ></tr
        ></thead
      >
      <tbody>
        <tr
          ><th scope="row">indexer (default)</th><td
            >Once Splunk reports the events indexed. Turn on indexer acknowledgement for the token.
            A record resent after a failure can arrive more than once.</td
          ></tr
        >
        <tr
          ><th scope="row">receipt</th><td
            >Once Splunk accepts the request. Smeltr does not send it again. Turn indexer
            acknowledgement off for the token.</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    If the token's acknowledgement setting does not match, the destination refuses every record,
    saying which setting to change. If Splunk refuses one event in a request, only that event is
    refused.
    <a href="/docs/delivery#refused">Choose what happens to it →</a>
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
