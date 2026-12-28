<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Choose blob permissions' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Polling and delivery' },
    { id: 'when-it-reads', title: 'When it reads a blob' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Azure Blob Storage source"
  description="Smeltr polls one Azure container for new or changed blobs under a prefix. Configure the source and verify delivery."
  {sections}
>
  <h1>Azure Blob Storage</h1>
  <p class="lede">
    Smeltr polls one Azure container for new or changed blobs under a prefix. One worker per group
    reads the blobs and splits them into records.
  </p>
  <p>
    If you can enable Event Grid notifications, <a href="/docs/sources/azure-blob-queue"
      >Azure Blob via Storage queue</a
    > lets multiple workers process new blobs without listing the container.
  </p>

  <h2 id="before-you-start">Choose blob permissions</h2>
  <p>
    <strong>The example moves blobs after delivery.</strong> To leave the originals in place, set
    <code>afterCommit</code>
    to <code>keep</code>. If you use <code>move</code>, choose a <code>movePrefix</code> outside the input
    prefix.
  </p>
  <ul>
    <li>
      Grant list and read access for <code>keep</code>. For <code>delete</code>, also grant delete
      access. For <code>move</code>, grant permission to copy blobs to <code>movePrefix</code> and delete
      the originals.
    </li>
    <li>
      Assign those permissions on the container to the identity you choose. A key, signature or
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
          >, given Storage Blob Data Reader on the container for <code>keep</code>, or Storage Blob
          Data Contributor for <code>delete</code> and <code>move</code> (see
          <a href="https://learn.microsoft.com/azure/storage/blobs/assign-azure-role-data-access"
            >assign a role for data access</a
          >);
        </li>
        <li>
          an
          <a href="https://learn.microsoft.com/azure/storage/common/storage-account-keys-manage"
            >account key</a
          >; or
        </li>
        <li>
          a
          <a href="https://learn.microsoft.com/azure/storage/common/storage-sas-overview"
            >shared access signature</a
          >
          for the blob service, allowed to list and read, and also to delete for
          <code>delete</code>, or to create, write and delete for <code>move</code>.
        </li>
      </ul>
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Enter the storage account, container and input prefix. Choose how to split each blob into
    records and what to do after delivery.
  </p>
  <p>
    This example uses managed identity to read one record per line under <code>app/</code>. After
    delivery it moves the blob to <code>done/</code>.
  </p>
  <pre><code>{@html highlight(json(examples.azureBlobListSource))}</code></pre>
  <ProductScreenshot
    source="azure-blob-list-source-form"
    height={3000}
    crop={{ x: 608, y: 314, width: 1664, height: 2372 }}
    alt="The Azure Blob listing form in the add source dialog: id container-export, account acmelogs, container logs, prefix app/, after commit move to done/, framing lines."
    caption="The same source in the add source dialog, as it is added."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Upload a test blob containing a unique line under the input prefix. Allow two poll intervals
      for discovery.
    </li>
    <li>
      Find the line at the destination. Check the worker column on Routes for the assigned worker.
    </li>
    <li>
      Check the blob after delivery. With <code>keep</code>, it stays in place and the worker column
      shows the ledger count. With <code>move</code>, look under <code>movePrefix</code>. With
      <code>delete</code>, confirm the original is gone.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Nothing arrives</strong></dt>
    <dd>
      Unless <code>readWhen</code> is <code>immediately</code>, the source waits before it reads a
      blob, so wait two <code>pollIntervalSecs</code>. Check that its name starts with
      <code>prefix</code>, which does not start with <code>/</code>, and the worker log for a
      listing that failed.
    </dd>
    <dt>
      <strong
        >listing takes longer than the source's poll interval, so new objects or files are read late</strong
      >
    </dt>
    <dd>
      If the blobs may be read later, raise <code>pollIntervalSecs</code>. You can also list less
      with a longer <code>prefix</code>, or with <code>afterCommit</code> set to <code>delete</code>
      or <code>move</code>. After either change, the source can read again a blob it has already
      read. <a href="/docs/sources/azure-blob-queue">Azure Blob Storage via Storage Queue</a> does not
      list the container.
    </dd>
    <dt><strong>The worker column is empty</strong></dt>
    <dd>
      No worker of the group runs the source, or none has reported it to the leader. Check that the
      group's workers are enrolled and running the deployment.
    </dd>
    <dt><strong>A blob is read again</strong></dt>
    <dd>
      It changed after the source read it, or the source moved to another worker before its last
      progress reached the leader. Both deliver its records again.
    </dd>
    <dt><strong>Blobs stay in the container with delete or move</strong></dt>
    <dd>
      The identity cannot delete or write there: check its role or signature, and the worker log for
      the reason.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="azureBlobList" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    <code>__source.bucket</code> holds the container, and <code>__source.key</code> the blob's name.
  </p>
  <FieldsTable names={kind(SOURCES, 'azureBlobList').fields ?? []} />

  <h2 id="how-it-works">Polling and delivery</h2>
  <p>
    Every <code>pollIntervalSecs</code> it lists the blobs whose names start with
    <code>prefix</code>. The source reads a blob once two listings in a row find it the same, since
    an append blob grows while something writes it. <code>readWhen</code> sets another wait. It reads
    the blob whole: it decompresses a gzip, zstd, framed snappy or framed lz4 blob first and reads any
    other as it is. An empty blob holds no record, and the source does not read it.
  </p>
  <p>
    Normally, only one worker in the group reads this source. If the leader misses three heartbeats
    from that worker, the next worker in the group to report this source can take over. It resumes
    from the last progress the leader saved, so you may receive duplicate records.
  </p>
  <p>
    With <code>keep</code>, the source's progress is a <strong>ledger</strong>: the blobs it has
    read, each with the ETag it read. When a blob's ETag changes, the source reads the blob again,
    whole. The assigned worker reports the ledger to the leader on its heartbeat, and the leader
    keeps it. The next assigned worker fetches the ledger and reads only what is not in it.
  </p>
  <p>
    With <code>delete</code> or <code>move</code> the source keeps no ledger. The next assigned worker
    reads what the container still holds, so it delivers again a blob delivered but not yet deleted or
    moved.
  </p>
  <p>
    <code>afterCommit</code> says what it does with a blob once Smeltr delivers every record.
  </p>
  <ul>
    <li>
      <code>keep</code> leaves the blob and records it in the ledger. When a blob changes after the source
      reads it, the source reads it again whole. A blob that is gone from the listing leaves the ledger.
      Every listing lists the whole prefix, so the cost of each poll grows with what the prefix holds.
    </li>
    <li>
      <code>delete</code> deletes the blob, and <code>move</code> copies it under
      <code>movePrefix</code> in place of <code>prefix</code> and deletes it. The container is then its
      own record of what is left to read, and the source keeps no ledger. A blob that changed after the
      source read it stays in place, and the source reads it again. It deletes or moves an empty blob
      unread.
    </li>
  </ul>
  <p>
    A blob handed out five times and never delivered is no longer read until it changes. With
    <code>keep</code> it is recorded in the ledger as read; with <code>delete</code> or
    <code>move</code> it stays in the container. The worker log says which blob. With
    <code>delete</code>
    or <code>move</code> only the assigned worker remembers it, so a restart or a newly assigned worker
    hands it out again.
  </p>
  <p>
    <code>start</code> says what the source reads first. <code>everything</code> reads every blob
    its first listing finds. <code>new</code> reads only blobs that arrive or change after the source
    first starts. After a restart, it also reads those that arrived while it was stopped. It goes by each
    blob's last-modified time in the container. It skips a blob whose time is before the source start
    time, even a blob that arrives later. Such a blob is, for example, one copied in with its original
    time kept.
  </p>
  <p>
    The source's progress belongs to its name and to its storage account, container and prefix.
    Renamed, or pointed at another container or prefix, it starts afresh.
  </p>
  <p>
    Once you remove the source and deploy, the leader forgets its progress, so a rollback that
    brings the source back starts it afresh.
  </p>

  <h2 id="when-it-reads">When it reads a blob</h2>
  <p>
    A blob read while it is still being written is read only in part. <code>readWhen</code> sets how the
    source waits for the writer to finish. Pick it by how blobs are written:
  </p>
  <table>
    <thead
      ><tr
        ><th scope="col"><code>readWhen</code></th><th scope="col">Pick it when</th><th scope="col"
          >Reads a blob</th
        ><th scope="col">Trade-off</th></tr
      ></thead
    >
    <tbody>
      <tr
        ><td><code>unchanged</code>, the default</td><td
          >The writer may still be writing when a listing runs.</td
        ><td
          >Once two listings in a row find it the same: one to two poll intervals after its last
          write.</td
        ><td
          >Every new blob waits for a second listing, even one written long ago. The source
          remembers at most 10,000 waiting blobs. More wait for later listings.</td
        ></tr
      >
      <tr
        ><td><code>immediately</code></td><td
          >The writer uploads each blob whole, or writes it under another name and renames it into
          place when done.</td
        ><td>At the first listing that shows it.</td><td
          >A blob still being written is read only in part.</td
        ></tr
      >
      <tr
        ><td><code>settled</code></td><td
          >As for <code>unchanged</code>, when more than 10,000 new blobs can wait at once.</td
        ><td
          >Once a poll interval has passed since its last-modified time, so a blob written long ago
          is read at the first listing.</td
        ><td
          >A blob still being written is read if the storage account's clock is a poll interval or
          more behind the worker's.</td
        ></tr
      ></tbody
    >
  </table>
  <p>
    With <code>unchanged</code> or <code>settled</code>, a writer that pauses in the middle of a
    blob for a poll interval or more looks finished. Set <code>pollIntervalSecs</code> above the longest
    pause. Every read then waits longer.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/azure-blob-queue">Azure Blob via Storage queue</a></li>
    <li><a href="/docs/sources/s3-list">Amazon S3</a></li>
    <li><a href="/docs/sources/gcs-list">Google Cloud Storage</a></li>
    <li><a href="/docs/sources/sftp">SFTP</a></li>
    <li><a href="/docs/destinations/azure-blob">Azure Blob Storage destination</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
