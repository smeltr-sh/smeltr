<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Grant bucket access' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'how-it-works', title: 'Upload timing and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Google Cloud Storage destination"
  description="Smeltr batches records into objects in Google Cloud Storage. Configure the destination and verify the first write."
  {sections}
>
  <h1>Google Cloud Storage</h1>
  <p class="lede">
    Smeltr batches records into objects in Google Cloud Storage. You can use the worker’s
    Application Default Credentials or supply a service account key.
  </p>

  <h2 id="before-you-start">Grant bucket access</h2>
  <ul>
    <li>
      <a href="https://cloud.google.com/storage/docs/creating-buckets">Create the bucket</a>.
    </li>
    <li>
      Grant the service account permission to create objects in the bucket. The Storage Object
      Creator role includes this permission. See
      <a href="https://cloud.google.com/storage/docs/access-control/iam-roles"
        >Cloud Storage IAM roles</a
      >.
    </li>
    <li>
      If you omit the key, Smeltr uses the worker’s
      <a href="https://cloud.google.com/docs/authentication/application-default-credentials"
        >Application Default Credentials</a
      >. To use a
      <a href="https://cloud.google.com/iam/docs/keys-create-delete">service account key</a>, store
      the entire JSON file in a <a href="/docs/secrets">credential</a>.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Enter the bucket name and choose a prefix for the output
    objects. Check that the selected service account can create objects there.
  </p>
  <p>
    For key-based access, set <code>GCS_SERVICE_ACCOUNT_KEY</code> on each worker. Omit
    <code>serviceAccountKey</code> to use Application Default Credentials.
  </p>
  <pre><code>{@html highlight(json(examples.gcsDestination))}</code></pre>
  <ProductScreenshot
    source="gcs-destination-form"
    height={2500}
    crop={{ x: 608, y: 464, width: 1664, height: 1574 }}
    alt="The Google Cloud Storage form on the Destinations page: id archive, bucket acme-logs, format ndjson."
    caption="A Google Cloud Storage destination on the Destinations page, signed in with the host's Application Default Credentials."
  />

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Send a record with a unique value and allow up to <code>fileIntervalSecs</code> for the object to
      close.
    </li>
    <li>
      List the configured prefix in the bucket. Download the new object, decompress it if needed and
      check the value and record format.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Permission denied</strong></dt>
    <dd>Check that the service account may create objects in the bucket.</dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="gcs" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'gcs').reads ?? []} />

  <h2 id="how-it-works">Upload timing and retries</h2>
  <p>
    Smeltr names each object <code>&lt;prefix&gt;&lt;random id&gt;.&lt;extension&gt;</code>. It
    keeps one object open per prefix across batches. Parquet, Avro and CSV also use separate objects
    for different record types.
  </p>
  <p>Smeltr closes the object when any of these conditions applies.</p>
  <ul>
    <li>The size on disk reaches <code>maxObjectBytes</code>.</li>
    <li>The <code>fileIntervalSecs</code> interval ends.</li>
    <li>The destination reaches its share of worker memory.</li>
    <li>
      Opening another object would exceed the limit of 64. Smeltr closes the least recently written
      object first.
    </li>
  </ul>
  <p>
    Smeltr acknowledges a batch after writing every object that contains its records. If a write is
    retried after a failure, the new object has a different key. Check for duplicate records when
    recovering from failures.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/destinations/azure-blob">Azure Blob Storage destination</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
