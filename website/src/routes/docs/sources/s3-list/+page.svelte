<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Choose the input prefix and IAM permissions' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Listing and checkpoints' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Amazon S3 source"
  description="Smeltr polls an S3 bucket for new or changed objects under a prefix. Configure the source and verify delivery."
  {sections}
>
  <h1>Amazon S3</h1>
  <p class="lede">
    Smeltr polls an S3 bucket for new or changed objects under a prefix. Use this source when you
    want to list the bucket directly without setting up queue notifications.
  </p>
  <p>
    One worker per group polls the bucket. If you can enable notifications, <a
      href="/docs/sources/s3-sqs">Amazon S3 via SQS</a
    > lets multiple workers share the load without listing the bucket.
  </p>

  <h2 id="before-you-start">Choose the input prefix and IAM permissions</h2>
  <p>
    <strong>The example moves objects after delivery.</strong> To leave the originals in place, set
    <code>afterCommit</code>
    to <code>keep</code>. If you use <code>move</code>, choose a <code>movePrefix</code> outside the input
    prefix.
  </p>
  <ul>
    <li>
      For all modes, grant <code>s3:ListBucket</code> on the bucket and <code>s3:GetObject</code> on the
      input objects.
    </li>
    <li>
      For <code>delete</code>, also grant <code>s3:DeleteObject</code> under the input prefix.
    </li>
    <li>
      For <code>move</code>, grant both <code>s3:DeleteObject</code> on the originals and
      <code>s3:PutObject</code>
      under <code>movePrefix</code>. Smeltr copies each object before deleting the original.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Enter the bucket, region and prefix. Choose the record framing and grant the worker role the
    permissions needed for the selected post-delivery action.
  </p>
  <p>
    This example uses the worker’s AWS credentials. Smeltr reads one record per line under <code
      >app/</code
    >
    and moves each object to <code>done/</code> after delivery.
  </p>
  <pre><code>{@html highlight(json(examples.s3ListSource))}</code></pre>
  <ProductScreenshot
    source="s3-list-source-form"
    height={2800}
    crop={{ x: 608, y: 282, width: 1664, height: 2236 }}
    alt="The S3 listing form in the add source dialog: id bucket-export, bucket acme-logs, prefix app/, after commit move to done/, framing lines."
    caption="The same source in the add source dialog, before you set its region."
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
      Check that the object's key starts with <code>prefix</code>, which does not start with
      <code>/</code>. Check the worker log for a listing that fails, and that the credentials allow
      <code>s3:ListBucket</code>. With <code>start</code> <code>new</code>, the source does not read
      an object already there when it first started until it changes.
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
      again an object it has already read. <a href="/docs/sources/s3-sqs">Amazon S3 via SQS</a> does not
      list the bucket.
    </dd>
    <dt><strong>The worker column is empty</strong></dt>
    <dd>Check that at least one worker in the group is running and can reach the leader.</dd>
    <dt><strong>Objects stay in the bucket with delete or move</strong></dt>
    <dd>
      Check <code>s3:DeleteObject</code> under the prefix, and for <code>move</code>
      <code>s3:PutObject</code> under <code>movePrefix</code>, then the worker log for the reason.
      An object the source could not read stays too, until it changes.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="s3List" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 's3List').fields ?? []} />

  <h2 id="how-it-works">Listing and checkpoints</h2>
  <p>
    Every poll interval the source lists every key that starts with <code>prefix</code>, and reads
    each object it has not read before or that has changed since it last read it. Unless
    <code>readWhen</code> says to wait, it reads an object as soon as a listing shows it. It reads an
    object whole, so it reads a changed object again from its start. The source decompresses a gzip, zstd,
    framed snappy or framed lz4 object first and reads any other as it is. An empty object holds no record,
    and the source does not read it.
  </p>
  <p>
    Normally, only one worker in the group reads this source. If the leader misses three heartbeats
    from that worker, the next worker in the group to report this source can take over. It resumes
    from the last progress the leader saved, so you may receive duplicate records. A worker that
    loses contact with the leader can keep reading. Until it reconnects, both workers may read the
    same objects.
  </p>
  <p>
    <code>afterCommit</code> says what the source does with an object once Smeltr delivers every record
    of it:
  </p>
  <ul>
    <li>
      <strong><code>keep</code></strong> leaves it in the bucket and records its key and ETag in a
      <strong>ledger</strong>. When an object's ETag changes, the source reads the object again,
      whole. The assigned worker reports the ledger to the leader, and the next assigned worker
      reads only what is not in it. A key gone from the bucket leaves the ledger. Every listing
      lists everything under the prefix.
    </li>
    <li>
      <strong><code>delete</code></strong> deletes it, and <strong><code>move</code></strong> copies
      it under <code>movePrefix</code> in place of <code>prefix</code> and then deletes it. The bucket
      then holds only what is left to read, and the source keeps no ledger. An object replaced since the
      source read it stays in place, and the source reads it again. It deletes or moves an empty object
      unread.
    </li>
  </ul>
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
    An object handed out five times and never delivered counts as unreadable, and the worker logs a
    warning naming it. With <code>keep</code> it is recorded as read; with <code>delete</code> or
    <code>move</code> it is left in the bucket. It is read again only once it changes. With
    <code>delete</code>
    or <code>move</code> only the assigned worker remembers it, so a restart or a newly assigned worker
    hands it out again.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/s3-sqs">Amazon S3 via SQS</a></li>
    <li><a href="/docs/sources/gcs-list">Google Cloud Storage</a></li>
    <li><a href="/docs/sources/azure-blob-list">Azure Blob Storage</a></li>
    <li><a href="/docs/sources/sftp">SFTP</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
