<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Connect the bucket to Pub/Sub' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Acknowledgements and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Google Cloud Storage via Pub/Sub source"
  description="Smeltr reads Cloud Storage objects from Pub/Sub notifications. Configure the source and verify delivery."
  {sections}
>
  <h1>Google Cloud Storage via Pub/Sub</h1>
  <p class="lede">
    Smeltr reads Cloud Storage objects from Pub/Sub notifications. It acknowledges each message
    after delivering all records from the corresponding object.
  </p>
  <p>
    A subscription can receive notifications from several buckets. Grant read access to each bucket
    that publishes to the topic.
  </p>

  <h2 id="before-you-start">Connect the bucket to Pub/Sub</h2>
  <ul>
    <li>
      <a href="https://cloud.google.com/storage/docs/reporting-changes"
        >Configure Pub/Sub notifications</a
      >
      for the bucket to a topic. Either payload format works, and you may limit the event type to
      <code>OBJECT_FINALIZE</code>.
    </li>
    <li>
      <a href="https://cloud.google.com/pubsub/docs/create-subscription"
        >Create a pull subscription</a
      >
      on the topic. Configure a
      <a href="https://cloud.google.com/pubsub/docs/handling-failures">dead-letter topic</a> for invalid
      notifications and unreadable objects so these messages stop returning. Exactly-once delivery is
      optional.
    </li>
    <li>
      Grant the service account the Pub/Sub Subscriber role on the subscription and the Storage
      Object Viewer role on the buckets. See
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

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>. Set
    <code>subscription</code> to the pull subscription for the bucket’s notifications. Check that the
    same identity can consume messages and read the objects.
  </p>
  <p>
    Set <code>GCS_SERVICE_ACCOUNT_KEY</code> on each worker to the service account key. This example reads
    one record per line.
  </p>
  <pre><code>{@html highlight(json(examples.gcsPubSubSource))}</code></pre>
  <ProductScreenshot
    source="gcs-pubsub-source-form"
    height={2600}
    crop={{ x: 608, y: 446, width: 1664, height: 1708 }}
    alt="The Google Cloud Storage via Pub/Sub form in the add source dialog: id bucket-logs, its subscription, framing lines."
    caption="A Google Cloud Storage via Pub/Sub source in the add source dialog, signed in with the host's Application Default Credentials."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Upload an object containing a unique line to the monitored bucket. Check that the object
      matches any notification filters.
    </li>
    <li>
      Find the line at the destination. On an otherwise idle subscription, the unacknowledged
      message count should return to zero after delivery.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Check that the bucket has a notification configuration for this topic, that Cloud Storage's
      service agent may publish to the topic, and that the subscription is on the same topic.
    </dd>
    <dt><strong>The same object is read again and again</strong></dt>
    <dd>
      The source cannot read the object at the generation announced: check Storage Object Viewer on
      its bucket and the worker log for the reason. A dead-letter topic stops the repeats.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="gcsPubSub" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 'gcsPubSub').fields ?? []} />

  <h2 id="how-it-works">Acknowledgements and retries</h2>
  <p>
    The source reads a notification from its message's attributes, so both payload formats read the
    same. It reads the object generation an <code>OBJECT_FINALIZE</code> notification names. The source
    acknowledges a notification of any other event, such as a deleted object, without reading anything.
    A message that is not a Cloud Storage notification stays on the subscription, like one whose object
    the source cannot read.
  </p>
  <p>
    The source decompresses a gzip, zstd, framed snappy or framed lz4 object first and reads any
    other as it is.
  </p>
  <p>
    The source extends a message's ack deadline while it reads the message's objects and Smeltr
    delivers them, and acknowledges the message once Smeltr commits every record of every object it
    names. It never acknowledges a message whose object it cannot read.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/destinations/gcs">Google Cloud Storage destination</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
