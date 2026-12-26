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
  title="Delta Lake source"
  description="Smeltr reads the rows of a Delta table, then the rows each new commit adds. Check the table, configure the source and verify delivery."
  {sections}
>
  <h1>Delta Lake</h1>
  <p class="lede">
    Smeltr reads the rows of a Delta table, then the rows each new commit adds. Each row becomes a
    record. Choose a storage path or an external table registered in Databricks Unity Catalog.
  </p>
  <p>One worker per group reads the table. The source never writes to the table.</p>

  <h2 id="before-you-start">Check the table and its permissions</h2>
  <p>
    <strong>Keep the table's history longer than the source could be stopped.</strong> The source cannot
    continue if the table deletes a commit, a data file or a change data file that the source has not
    read yet. Check these two table properties:
  </p>
  <ul>
    <li><code>delta.logRetentionDuration</code> for commits</li>
    <li><code>delta.deletedFileRetentionDuration</code> for data files and change data files</li>
  </ul>
  <p>
    If you set <code>start</code> to a time further back than
    <code>delta.logRetentionDuration</code>, the source can read every row in the table instead of
    only the rows committed since that time.
  </p>
  <p>
    See Delta Lake's <a href="https://docs.delta.io/table-properties/">table properties</a>.
  </p>
  <p>Then check that the source can read the table:</p>
  <ul>
    <li>
      The table is in Amazon S3 (<code>s3://bucket/path</code>), Google Cloud Storage (<code
        >gs://bucket/path</code
      >) or Azure Blob Storage (<code>abfss://container@account.dfs.core.windows.net/path</code>).
    </li>
    <li>Its data files are Parquet.</li>
    <li>Its protocol needs reader version 3 or lower.</li>
    <li>
      Each reader feature it names is one of <code>columnMapping</code>,
      <code>deletionVectors</code>, <code>timestampNtz</code>, <code>typeWidening</code>,
      <code>v2Checkpoint</code>, <code>vacuumProtocolCheck</code>, <code>variantType</code> and
      <code>variantShredding</code>.
    </li>
    <li>A Unity Catalog table is an external table. Managed tables are unsupported.</li>
  </ul>
  <p>
    For a storage path in S3, grant these permissions to the configured key or role, or to the
    worker identity if you use its credentials:
  </p>
  <ul>
    <li><code>s3:ListBucket</code> on the table's location</li>
    <li><code>s3:GetObject</code> on the objects under it</li>
  </ul>
  <p>
    In Google Cloud Storage or Azure Blob Storage, grant permission to list and read objects under
    the table's location.
  </p>
  <p>
    For a Unity Catalog table, <a href="/docs/destinations/delta#unity-catalog-databricks"
      >set up Databricks</a
    > as for a Delta destination. The source asks only for read access.
  </p>

  <h2 id="example">Configure the source</h2>
  <ol>
    <li>
      In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>,
      <strong>Pull, one worker</strong>, then <strong>Delta</strong>.
    </li>
    <li>
      Name the table by its location, or as a Unity Catalog table. Choose the credentials for it.
    </li>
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
    This example uses the worker’s AWS credentials to read three columns of <code
      >s3://lake/tables/access_log</code
    >.
  </p>
  <pre><code>{@html highlight(json(examples.deltaSource))}</code></pre>
  <ProductScreenshot
    source="delta-source-form"
    height={2000}
    crop={{ x: 608, y: 382, width: 1664, height: 1236 }}
    alt="The Delta form in the add source dialog: id access-rows, table named by a location, location s3://lake/tables/access_log, start at earliest."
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
      <strong>the table no longer keeps version … of its log, which this source reads next …</strong
      >
    </dt>
    <dd>
      The table deleted a commit before the source read it. Add a new source and remove this one. By
      default, the new source sends every row in the table again. To reduce the chance of this
      happening again, raise <code>delta.logRetentionDuration</code> on the table.
    </dd>
    <dt>
      <strong>the file … of version … was deleted before this source read it</strong>
    </dt>
    <dd>
      Add a new source and remove this one. By default, the new source sends every row in the table
      again. To reduce the chance of this happening again, raise <code
        >delta.deletedFileRetentionDuration</code
      > on the table.
    </dd>
    <dt><strong>the table has no column …, which the source declares</strong></dt>
    <dd>
      The column was dropped or renamed. Open the source, click <strong>Read columns</strong> again and
      deploy.
    </dd>
    <dt>
      <strong>the table needs reader version …</strong> or
      <strong>the table needs the reader feature …</strong>
    </dt>
    <dd>
      The source cannot read this table. <a href="#before-you-start"
        >Check the table and its permissions</a
      > lists what it supports.
    </dd>
    <dt><strong>there is no Delta table at …</strong></dt>
    <dd>
      Check that <code>location</code> is the folder that holds <code>_delta_log</code>.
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
  <KindSettings group={SOURCES} type="delta" />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    Each record is one row. It holds a field for each entry of <code>fields</code>, read from the
    table's column of the same name.
  </p>
  <FieldsTable names={kind(SOURCES, 'delta').fields ?? []} />

  <h2 id="types">Column types</h2>
  <p><strong>Read columns</strong> suggests each field's type from its column's type.</p>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Delta type</th><th scope="col">Field type</th></tr></thead>
      <tbody>
        <tr><td><code>boolean</code></td><td><code>bool</code></td></tr>
        <tr
          ><td><code>byte</code>, <code>short</code>, <code>integer</code>, <code>long</code></td
          ><td><code>i64</code></td></tr
        >
        <tr><td><code>float</code>, <code>double</code></td><td><code>f64</code></td></tr>
        <tr><td><code>string</code>, <code>decimal</code></td><td><code>str</code></td></tr>
        <tr
          ><td><code>date</code>, <code>timestamp</code>, <code>timestamp_ntz</code></td><td
            ><code>datetime</code></td
          ></tr
        >
        <tr><td><code>binary</code></td><td><code>bytes</code></td></tr>
        <tr
          ><td><code>struct</code>, <code>array</code>, <code>map</code>, <code>variant</code></td
          ><td><code>variant</code></td></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    A <code>decimal</code> is read as its exact decimal text. A <code>timestamp_ntz</code> is read as
    UTC.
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
    also hold rows the commit did not change. The source sends only the rows the commit changed or
    added if either of these is true:
  </p>
  <ul>
    <li>Row tracking is on for the table.</li>
    <li>The commit has change data files.</li>
  </ul>
  <p>
    Otherwise, <code>rewrittenFiles</code> decides. <code>read</code> can send unchanged rows again.
    <code>skip</code> can miss changed or added rows.
  </p>
  <p>
    To avoid both duplicates and missed rows, turn on <a
      href="https://docs.delta.io/latest/delta-row-tracking.html">row tracking</a
    >
    for a table whose rows change. The
    <a href="https://docs.delta.io/delta-change-data-feed/">change data feed</a>
    also does this, but only if <code>rewrittenFiles</code> is <code>read</code>.
  </p>
  <p>Rows can arrive in a different order than they were committed.</p>

  <h2 id="how-it-works">Progress and recovery</h2>
  <p>
    The leader keeps how far the source has read. After a restart, or when the leader assigns the
    source to another worker, reading resumes from there. Some records can arrive twice. A restart
    or a move to another worker loses none.
  </p>
  <p>
    The source's progress belongs to its id and to its table. Give the source another id or another
    table, and it starts again from <code>start</code>. Changing any other setting keeps its
    progress.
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
    <li><a href="/docs/destinations/delta">Delta Lake destination</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
