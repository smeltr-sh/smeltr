<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the index and API key' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'how-it-works', title: 'Document IDs and bulk writes' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Elasticsearch destination"
  description="Smeltr writes one JSON document per record. Configure the destination and verify the first write."
  {sections}
>
  <h1>Elasticsearch</h1>
  <p class="lede">
    Smeltr writes one JSON document per record. It groups documents into Elasticsearch Bulk API
    requests, so check individual results when a batch succeeds but documents are missing.
  </p>

  <h2 id="before-you-start">Prepare the index and API key</h2>
  <ul>
    <li>
      Prepare the target index or data stream and its mappings, or let the account create them.
    </li>
    <li>
      Give an account permission to write there, and put its API key in a
      <a href="/docs/secrets">credential</a>.
    </li>
    <li>
      For a private CA or a client certificate, fill in the <a href="/docs/certificates#connectors"
        >TLS settings</a
      >.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Set <code>url</code> to your cluster and
    <code>defaultIndex</code> to the target index or data stream. Check that the fields your route produces
    match its mappings.
  </p>
  <p>Set <code>ELASTIC_AUTH</code> on each worker to the API key used by this example.</p>
  <pre><code>{@html highlight(json(examples.elasticDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send a record with a unique value in a searchable field. Wait for the index to refresh.</li>
    <li>
      Search the target index for the value and inspect the document fields. If the document is
      missing, check the worker log for individual indexing errors.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>401 or 403</strong></dt>
    <dd>
      Check the API key, that each worker has the secret, and permissions on the target index.
    </dd>
    <dt><strong>Documents are refused</strong></dt>
    <dd>
      Read the per-record error. Check mappings, field types, document ids and the refused-record
      answer before retrying.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="elasticsearch" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'elasticsearch').reads ?? []} />

  <h2 id="how-it-works">Document IDs and bulk writes</h2>
  <h3 id="duplicate-documents">Duplicate documents</h3>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Bulk action</th><th scope="col">Behavior</th></tr></thead>
      <tbody>
        <tr
          ><th scope="row">create (default)</th><td
            >Keeps the first document written with an ID. A resent copy is refused and counts as
            delivered. The only action a data stream accepts.</td
          ></tr
        >
        <tr
          ><th scope="row">index</th><td
            >Replaces the document with that ID. Two copies sent close together can be delivered in
            either order, so either can end up kept.</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    Each document's ID is read from the ID field: <code>__destination.id</code> unless you name
    another field, such as <code>event.id</code>. A record with no ID gets one Elasticsearch
    generates, so a record resent after a crash can create a second document. A
    <a
      href="https://www.elastic.co/docs/manage-data/data-store/data-streams/time-series-data-stream-tsds"
      >time series data stream</a
    > takes no ID of its own, so a record sent to one needs a null ID.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/elastic-receiver">Elasticsearch receiver source</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
