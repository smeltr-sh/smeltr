<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Choose bucket permissions' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Listing and delivery' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Google Cloud Storage source"
  description="Smeltr polls a Google Cloud Storage prefix for new or changed objects. Configure the source and verify delivery."
  {sections}
>
  <h1>Google Cloud Storage</h1>
  <p class="lede">
    Smeltr polls a Google Cloud Storage prefix for new or changed objects. One worker per group
    reads the objects and splits them into records.
  </p>
  <p>
    If you can enable bucket notifications, <a href="/docs/sources/gcs-pubsub"
      >Google Cloud Storage via Pub/Sub</a
    > lets workers share the load without listing the bucket.
  </p>

  <h2 id="before-you-start">Choose bucket permissions</h2>
  <p>
    <strong>The example moves objects after delivery.</strong> To leave the originals in place, set
    <code>afterCommit</code>
    to <code>keep</code>. If you use <code>move</code>, choose a <code>movePrefix</code> outside the input
    prefix.
  </p>
  <ul>
    <li>
      For <code>keep</code>, grant Storage Object Viewer so the service account can list and read
      objects.
    </li>
    <li>
      For <code>delete</code> or <code>move</code>, grant Storage Object User. Both actions require
      delete permission. A move also requires create permission because Smeltr copies each object
      before deleting the original. See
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
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Enter the bucket and input prefix. Choose the record framing and grant the service account the
    permissions required by your cleanup policy.
  </p>
  <p>
    This example uses Application Default Credentials. Smeltr reads one record per line under <code
      >app/</code
    >
    and moves each object to <code>done/</code> after delivery.
  </p>
  <pre><code>{@html highlight(json(examples.gcsListSource))}</code></pre>
  <ProductScreenshot
    source="gcs-list-source-form"
    height={2800}
    crop={{ x: 608, y: 282, width: 1664, height: 2236 }}
    alt="The GCS listing form in the add source dialog: id bucket-export, bucket acme-logs, prefix app/, after commit move to done/, framing lines."
    caption="The same source in the add source dialog, as it is added."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Upload a test object containing a unique line under the input prefix. Allow one poll interval
      for discovery.
    </li>
    <li>
      Find the line at the destination. Check the worker column on Routes for the assigned worker.
    </li>
    <li>
      Check the object after delivery. With <code>keep</code>, it stays in place and the worker
      column shows the ledger count. With <code>move</code>, look under <code>movePrefix</code>.
      With <code>delete</code>, confirm the original is gone.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Check that the object's name starts with <code>prefix</code>, and that the poll interval has
      passed. With <code>start</code> <code>new</code>, the source does not read what was there when
      it first started until it changes. If a listing fails, check the assigned worker’s log for the
      cause, such as a missing role.
    </dd>
    <dt>
      <strong
        >listing takes longer than the source's poll interval, so new objects or files are read late</strong
      >
    </dt>
    <dd>
      Raise <code>listConnections</code>. If the objects may be read later, raise
      <code>pollIntervalSecs</code>
      instead. You can also list less with a longer <code>prefix</code>, or with
      <code>afterCommit</code>
      set to <code>delete</code> or <code>move</code>. After either change, the source can read
      again an object it has already read.
      <a href="/docs/sources/gcs-pubsub">Google Cloud Storage via Pub/Sub</a> does not list the bucket.
    </dd>
    <dt><strong>The worker column is empty</strong></dt>
    <dd>
      Check that at least one worker in the group is running the deployment that includes this
      source.
    </dd>
    <dt><strong>The worker column says last heard</strong></dt>
    <dd>
      Check that the worker is running and can reach the leader. After three missed heartbeats,
      another worker running this source can take over.
    </dd>
    <dt><strong>An object stays under the prefix</strong></dt>
    <dd>
      The source could not read it or could not delete it: check the role on the bucket and the
      worker log for the reason.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="gcsList" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 'gcsList').fields ?? []} />

  <h2 id="how-it-works">Listing and delivery</h2>
  <p>
    Every <code>pollIntervalSecs</code>, counted from the start of the last listing, the source
    lists the objects whose names start with <code>prefix</code>. It reads each object the listing
    finds new, or changed since it last read it, and reads a changed object again whole. Unless
    <code>readWhen</code> says to wait, it reads an object as soon as a listing shows it. An empty object
    holds no record, and the source does not read it. The source decompresses a gzip, zstd, framed snappy
    or framed lz4 object first and reads any other as it is.
  </p>
  <p>
    Normally, only one worker in the group reads this source. If the leader misses three heartbeats
    from that worker, the next worker in the group to report this source can take over. It resumes
    from the last progress the leader saved, so you may receive duplicate records.
  </p>
  <p>
    With <code>afterCommit</code> <code>keep</code>, the progress is a <strong>ledger</strong>: each
    object read, by name and ETag. When an object's ETag changes, the source reads the object again,
    whole. The assigned worker records an object in it once Smeltr delivers every record of the
    object and reports it to the leader on its heartbeats, so the next assigned worker reads only
    what is not in it. An object that leaves the bucket leaves the ledger. Every listing walks the
    whole prefix, so a large prefix costs a full listing each poll.
  </p>
  <p>
    With <code>delete</code> or <code>move</code>, the bucket itself says what is still to read and
    there is no ledger. Once Smeltr delivers every record of an object, the source deletes it, or
    copies it to <code>movePrefix</code> in place of <code>prefix</code> and deletes the original. An
    object overwritten since the source read it stays in place, and the source reads it again. It deletes
    or moves an empty object unread.
  </p>
  <p>
    <code>start</code> says what the source reads first. <code>everything</code> reads every object
    its first listing finds. <code>new</code> reads only objects that arrive or change after the source
    first starts. After a restart, it also reads those that arrived while it was stopped. It goes by each
    object's last-modified time in the bucket. It skips an object whose time is before the source start
    time, even an object that arrives later. Such an object is, for example, one copied in with its original
    time kept.
  </p>
  <p>
    The source's progress belongs to its name and to its bucket and prefix. Renamed, or pointed at
    another bucket or prefix, it starts afresh.
  </p>
  <p>
    Once you remove the source and deploy, the leader forgets its progress, so a rollback that
    brings the source back starts it afresh.
  </p>
  <p>
    An object handed out five times and never delivered is no longer offered until it changes. With
    <code>keep</code> it is recorded in the ledger as read; with <code>delete</code> or
    <code>move</code> it stays in the bucket. The worker log names it. With <code>delete</code> or
    <code>move</code> only the assigned worker remembers it, so a restart or a newly assigned worker hands
    it out again.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/gcs-pubsub">Google Cloud Storage via Pub/Sub</a></li>
    <li><a href="/docs/sources/s3-list">Amazon S3</a></li>
    <li><a href="/docs/sources/azure-blob-list">Azure Blob Storage</a></li>
    <li><a href="/docs/sources/sftp">SFTP</a></li>
    <li><a href="/docs/destinations/gcs">Google Cloud Storage destination</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
