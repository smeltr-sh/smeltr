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
    { id: 'auto-create', title: 'Create data streams from your pipelines' },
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
      Prepare the target index or data stream and its mappings, or have the destination
      <a href="#auto-create">create data streams</a>.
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

  <h2 id="auto-create">Create data streams from your pipelines</h2>
  <p>
    Turn on <code>autoCreate</code> to have the destination create data streams. The first time a record
    goes to a name that does not exist, the destination creates a data stream with that name. Smeltr never
    deletes a data stream or the templates it was created from.
  </p>
  <p>Before you turn it on:</p>
  <ul>
    <li>
      Give the account the <code>manage_index_templates</code> cluster privilege, and the
      <code>manage</code> and <code>create_doc</code> privileges on the data streams. If the
      destination also writes to an existing index, give the account
      <code>view_index_metadata</code>
      and
      <code>create_doc</code> on that index.
    </li>
    <li>
      Check that each pipeline that writes here sets a time in <code>@timestamp</code>. If you send
      unmatched or unprocessable records here, their source must set it too.
    </li>
    <li>
      To set an ILM policy or other index settings, put them in a component template in
      Elasticsearch, and name it in <code>componentTemplates</code>.
    </li>
    <li>
      To choose a field's Elasticsearch type, set it in a <a href="/docs/schemas">schema</a> your pipeline
      produces.
    </li>
  </ul>
  <p>For each data stream, the destination creates:</p>
  <ul>
    <li>
      A component template, <code>smeltr-&lt;name&gt;</code>, which has the type of each field.
    </li>
    <li>
      An index template, <code>smeltr-&lt;name&gt;</code>, which lists that component template first
      and yours after it. Where two set the same thing, the later one wins.
    </li>
  </ul>
  <p>
    The destination writes the index template once, so you can change it in Elasticsearch
    afterwards. When a pipeline gains a field, the destination adds the field to its component
    template and to the data stream. It changes no index or data stream that it did not create.
  </p>
  <p>
    A field keeps its first type. If a pipeline later writes another type, the worker logs a warning
    and keeps sending. Elasticsearch refuses each document whose value does not fit the first type.
  </p>
  <p>
    If Elasticsearch refuses to add a new field, the worker logs a warning with the reason and keeps
    sending records.
  </p>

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
    <dt><strong>index template … applies to this name before smeltr's own template</strong></dt>
    <dd>
      Raise <code>templatePriority</code> above the other index template's priority, which the error
      gives. If the error asks you to raise the priority of <code>smeltr-&lt;name&gt;</code>, raise
      that template's priority in Elasticsearch instead. Until you do, the destination refuses every
      record for that name.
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
