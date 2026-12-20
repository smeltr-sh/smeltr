<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the container' },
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
  title="Azure Blob Storage destination"
  description="Smeltr groups records into blobs in Azure Blob Storage. Configure the destination and verify the first write."
  {sections}
>
  <h1>Azure Blob Storage</h1>
  <p class="lede">
    Smeltr groups records into blobs in Azure Blob Storage. Each worker needs permission to create
    blobs in the target container.
  </p>

  <h2 id="before-you-start">Prepare the container</h2>
  <ul>
    <li>
      <a href="https://learn.microsoft.com/azure/storage/blobs/storage-quickstart-blobs-portal"
        >Create the storage account and container</a
      >.
    </li>
    <li>
      Grant the chosen identity permission to write blobs in the container. A key, signature or
      client secret goes in a <a href="/docs/secrets">credential</a>.
      <ul>
        <li>
          the worker host's
          <a
            href="https://learn.microsoft.com/entra/identity/managed-identities-azure-resources/overview"
            >managed identity</a
          >, or a
          <a
            href="https://learn.microsoft.com/entra/identity-platform/howto-create-service-principal-portal"
            >service principal</a
          >, either given a role such as Storage Blob Data Contributor (see
          <a href="https://learn.microsoft.com/azure/storage/blobs/assign-azure-role-data-access"
            >assign a role for blob data</a
          >);
        </li>
        <li>
          an
          <a href="https://learn.microsoft.com/azure/storage/common/storage-account-keys-manage"
            >account key</a
          >; or
        </li>
        <li>
          a <a href="https://learn.microsoft.com/azure/storage/common/storage-sas-overview"
            >shared access signature</a
          > allowed to create and write blobs.
        </li>
      </ul>
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Set <code>account</code> and <code>container</code> to the storage
    account and container names. Choose a prefix so you can identify this route’s blobs.
  </p>
  <p>
    This example uses the worker’s managed identity. Grant that identity access on every worker that
    can run the route.
  </p>
  <pre><code>{@html highlight(json(examples.azureDestination))}</code></pre>
  <ProductScreenshot
    source="azure-blob-destination-form"
    height={2500}
    crop={{ x: 608, y: 396, width: 1664, height: 1708 }}
    alt="The Azure Blob Storage form on the Destinations page: id archive, account acmelogs, container events, format ndjson."
    caption="The same destination on the Destinations page."
  />

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Send a record with a unique value through the route. Allow up to <code>fileIntervalSecs</code> for
      the blob to close.
    </li>
    <li>
      List blobs under the configured prefix in the target container. Open the new blob and confirm
      the value appears in the expected format.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Authorization fails</strong></dt>
    <dd>
      Check that the identity has a role such as Storage Blob Data Contributor on the container, or
      that the SAS token allows creating and writing blobs.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="azureBlob" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'azureBlob').reads ?? []} />

  <h2 id="how-it-works">Upload timing and retries</h2>
  <p>
    Smeltr names each blob <code>&lt;prefix&gt;&lt;random id&gt;.&lt;extension&gt;</code>. It keeps
    one blob open per prefix across batches. Parquet, Avro and CSV also use separate blobs for
    different record types.
  </p>
  <p>Smeltr closes the blob when any of these conditions applies.</p>
  <ul>
    <li>The size on disk reaches <code>maxObjectBytes</code>.</li>
    <li>The <code>fileIntervalSecs</code> interval ends.</li>
    <li>The destination reaches its share of worker memory.</li>
    <li>
      Opening another blob would exceed the limit of 64. Smeltr closes the least recently written
      blob first.
    </li>
  </ul>
  <p>
    Smeltr acknowledges a batch after writing every blob that contains its records. If a write is
    retried after a failure, the new blob has a different key. Check for duplicate records when
    recovering from failures.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/destinations/gcs">Google Cloud Storage destination</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
