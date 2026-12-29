<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Check the table and its permissions' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'types', title: 'Column types' },
    { id: 'rows', title: 'Which rows are sent' },
    { id: 'how-it-works', title: 'Progress and recovery' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Apache Iceberg source"
  description="Smeltr reads the rows of an Iceberg table, then the rows each new commit adds. Check the table, configure the source and verify delivery."
  {sections}
>
  <h1>Apache Iceberg</h1>
  <p class="lede">
    Smeltr reads the rows of an Iceberg table, then the rows each new commit adds. Each row becomes
    a record. The source finds the table in an Iceberg REST catalog.
  </p>
  <p>One worker per group reads the table's main branch. The source never writes to the table.</p>

  <h2 id="before-you-start">Check the table and its permissions</h2>
  <p>
    <strong>Keep the table's snapshots longer than the source could be stopped.</strong> The source cannot
    continue if a snapshot or a data file is deleted before the source reads it. Check what expires the
    table's snapshots:
  </p>
  <ul>
    <li>
      The table's <a href="https://iceberg.apache.org/spec/#snapshot-retention-policy"
        >retention policy</a
      >, such as its <code>history.expire.max-snapshot-age-ms</code> property. An
      <a href="/docs/destinations/iceberg#maintenance">Iceberg destination with maintenance on</a>
      follows it. If the table gets frequent commits, set that property on it. Without it, the destination
      that maintains the table can keep less than five days of snapshots.
    </li>
    <li>Any other tool that maintains the table.</li>
  </ul>
  <p>Then check that the source can read the table:</p>
  <ul>
    <li>
      Workers can reach its Iceberg REST catalog, such as
      <a href="https://polaris.apache.org/">Apache Polaris</a>,
      <a href="https://docs.lakekeeper.io/">Lakekeeper</a>,
      <a href="https://docs.aws.amazon.com/glue/latest/dg/iceberg-rest-endpoint.html"
        >AWS Glue's Iceberg endpoint</a
      >
      or
      <a
        href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html"
        >S3 Tables</a
      >.
    </li>
    <li>
      Its files are in Amazon S3 or compatible storage (<code>s3://</code>), Google Cloud Storage (<code
        >gs://</code
      >) or Azure Blob Storage (<code>abfss://</code>).
    </li>
    <li>
      It uses Iceberg <a href="https://iceberg.apache.org/spec/#format-versioning">format version</a
      > 2 or 3.
    </li>
    <li>
      Its data files are Parquet with Iceberg field ids. The source skips a data file without them.
    </li>
    <li>It is not encrypted.</li>
  </ul>
  <p>Grant the source read access to both services:</p>
  <ul>
    <li>
      <strong>Catalog</strong>: permission to load the table and read its data.
      <a href="/docs/destinations/iceberg#sign-in">Choose a sign-in method</a> as for an Iceberg
      destination. For Lakekeeper,
      <a href="/docs/destinations/iceberg#lakekeeper">follow the destination's steps</a> on the source,
      but grant only read permission.
    </li>
    <li>
      <strong>Storage</strong>: permission to list and read objects under the table's location. In
      S3, these are <code>s3:ListBucket</code> and <code>s3:GetObject</code>. If the catalog
      supplies storage credentials, the source uses them unless you choose others.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <ol>
    <li>
      In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>,
      <strong>Pull, one worker</strong>, then <strong>Iceberg</strong>.
    </li>
    <li>
      Enter the catalog's base URL without <code>/v1</code>, the namespace and the table. Enter the
      warehouse if the catalog requires it.
    </li>
    <li>Choose the catalog sign-in method you prepared.</li>
    <li>
      Choose where the source starts under <strong>start at</strong>. The default,
      <code>earliest</code>, reads every row already in the table. To skip those rows, choose
      <code>latest</code>.
    </li>
    <li>
      Click <strong>Read columns</strong>. A worker in the group reads the table and fills in its
      columns. Turn off any column you do not need.
    </li>
    <li>Choose <strong>Add</strong> and save the page.</li>
    <li>
      Connect the source to a <a href="/docs/first-pipeline#route">route</a>, which sends its
      records to a destination.
    </li>
    <li><a href="/docs/review">Review and deploy</a> the change.</li>
  </ol>
  <p>
    This example reads three columns of the table <code>analytics.web.access_log</code>. It signs in
    to Apache Polaris with OAuth. Set <code>CATALOG_CLIENT_SECRET</code> on each worker host to the OAuth
    client secret.
  </p>
  <pre><code>{@html highlight(json(examples.icebergSource))}</code></pre>
  <ProductScreenshot
    source="iceberg-source-form"
    height={2000}
    crop={{ x: 608, y: 64, width: 1664, height: 1872 }}
    alt="The Iceberg form in the add source dialog: id access-rows, catalog https://polaris.example.com/api/catalog, warehouse analytics, namespace analytics.web, table access_log, catalog sign-in OAuth client credentials, start at earliest."
    caption="The same source in the add source dialog, before you read its columns."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Add a row with a unique value to the table. Allow one poll interval for the source to find the
      commit.
    </li>
    <li>Find the value at the destination.</li>
    <li>Check the worker column on Routes for the assigned worker.</li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt>
      <strong
        >the table no longer keeps the snapshot of sequence number …, which this source reads next …</strong
      >
    </dt>
    <dd>
      The snapshot expired before the source read it. Add a new source and remove this one. By
      default, the new source sends every row in the table again. To reduce the chance of this
      happening again, <a href="#before-you-start">keep the table's snapshots longer</a>.
    </dd>
    <dt>
      <strong>the file … of version … was deleted before this source read it</strong>
    </dt>
    <dd>
      Add a new source and remove this one. By default, the new source sends every row in the table
      again. To reduce the chance of this happening again,
      <a href="#before-you-start">keep the table's snapshots longer</a>.
    </dd>
    <dt><strong>the table has no column …, which the source declares</strong></dt>
    <dd>
      The column was dropped or renamed. Open the source, click <strong>Read columns</strong> again and
      deploy.
    </dd>
    <dt>
      <strong>it is of format version …</strong> or
      <strong>it is encrypted …</strong>
    </dt>
    <dd>
      The source cannot read this table. <a href="#before-you-start"
        >Check the table and its permissions</a
      > lists what it supports.
    </dd>
    <dt><strong>there is no Iceberg table …</strong></dt>
    <dd>
      Check <code>catalog</code>, <code>warehouse</code>, <code>namespace</code> and
      <code>table</code>.
    </dd>
    <dt><strong>the catalog refused …</strong></dt>
    <dd>
      Check the catalog sign-in and the catalog identity's permissions. For more, see
      <a href="/docs/destinations/iceberg#troubleshooting">Troubleshooting</a> for an Iceberg destination.
    </dd>
    <dt>
      <strong>could not read the data file … in 5 tries; skipping its rows</strong>
    </dt>
    <dd>
      The worker could not read the data file in five tries, and went on without its rows. The
      worker's log lines before this one say why.
    </dd>
    <dt><strong>The same rows arrive more than once</strong></dt>
    <dd>
      A commit that rewrites a file can send its rows again. See <a href="#rows"
        >Which rows are sent</a
      >. A restart or a move to another worker can also send rows again. See
      <a href="#how-it-works">Progress and recovery</a>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="iceberg" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    Each record is one row. It holds a field for each entry of <code>fields</code>, read from the
    table's column of the same name.
  </p>
  <FieldsTable names={kind(SOURCES, 'iceberg').fields ?? []} />

  <h2 id="types">Column types</h2>
  <p><strong>Read columns</strong> suggests each field's type from its column's type.</p>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Iceberg type</th><th scope="col">Field type</th></tr></thead>
      <tbody>
        <tr><td><code>boolean</code></td><td><code>bool</code></td></tr>
        <tr><td><code>int</code>, <code>long</code></td><td><code>i64</code></td></tr>
        <tr><td><code>float</code>, <code>double</code></td><td><code>f64</code></td></tr>
        <tr
          ><td><code>string</code>, <code>decimal</code>, <code>uuid</code></td><td
            ><code>str</code></td
          ></tr
        >
        <tr
          ><td
            ><code>date</code>, <code>timestamp</code>, <code>timestamptz</code>,
            <code>timestamp_ns</code>, <code>timestamptz_ns</code></td
          ><td><code>datetime</code></td></tr
        >
        <tr><td><code>time</code></td><td><code>duration</code></td></tr>
        <tr><td><code>binary</code>, <code>fixed</code></td><td><code>bytes</code></td></tr>
        <tr
          ><td><code>struct</code>, <code>list</code>, <code>map</code>, <code>variant</code></td
          ><td><code>variant</code></td></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    A <code>decimal</code> is read as its exact decimal text. A <code>timestamp</code> or
    <code>timestamp_ns</code>, which has no time zone, is read as UTC.
  </p>

  <h2 id="rows">Which rows are sent</h2>
  <p>What the source sends depends on what a commit does:</p>
  <ul>
    <li><strong>Adds rows.</strong> The source sends the new rows.</li>
    <li>
      <strong>Changes rows.</strong> The source sends each changed row again, as a new record.
    </li>
    <li>
      <strong>Deletes rows.</strong> The source sends nothing for the deleted rows. A destination keeps
      the rows it already has.
    </li>
    <li>
      <strong>Only rearranges rows</strong>, as compaction does. The source sends nothing.
    </li>
  </ul>
  <p>
    A commit can change or delete rows by rewriting the files that hold them. The new files then
    also hold rows the commit did not change. The table's format version decides what the source
    sends of these files:
  </p>
  <ul>
    <li>From format version 3, the source sends only the rows the commit changed or added.</li>
    <li>
      In format version 2, <code>rewrittenFiles</code> decides. <code>read</code> can send unchanged
      rows again. <code>skip</code> can miss changed or added rows.
    </li>
  </ul>
  <p>
    To avoid both duplicates and missed rows, use format version 3 for a table whose rows change.
  </p>
  <p>Rows can arrive in a different order than they were committed.</p>

  <h2 id="how-it-works">Progress and recovery</h2>
  <p>
    The leader keeps how far the source has read. After a restart, or when the leader assigns the
    source to another worker, reading resumes from there. Some records can arrive twice. A restart
    or a move to another worker loses none.
  </p>
  <p>
    The source's progress belongs to its id and to its table. Change the source's id, <code
      >catalog</code
    >, <code>warehouse</code>, <code>namespace</code> or <code>table</code>, and it starts again
    from <code>start</code>. Changing any other setting keeps its progress.
  </p>
  <p>
    If the table is deleted and created again, the source reads the new table from <code>start</code
    >, as a new source does. With <code>latest</code>, it does not send the rows committed before it
    finds the new table.
  </p>
  <p>
    Once you remove the source and deploy, the leader forgets its progress. If you bring the source
    back, it starts again from <code>start</code>.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/destinations/iceberg">Apache Iceberg destination</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
