<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Check table compatibility' },
    { id: 'permissions', title: 'Storage permissions' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'maintenance', title: 'Manage retention, cleanup and compaction' },
    { id: 'sort-order', title: 'Sort order' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'unity-catalog', title: 'Unity Catalog' },
    { id: 'columns', title: 'Schema and partitions' },
    { id: 'how-it-works', title: 'Files and commits' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
  const policy = {
    Version: '2012-10-17',
    Statement: [
      {
        Effect: 'Allow',
        Action: ['s3:ListBucket'],
        Resource: 'arn:aws:s3:::lake',
        Condition: { StringLike: { 's3:prefix': 'tables/access_log/*' } },
      },
      {
        Effect: 'Allow',
        Action: ['s3:GetObject', 's3:PutObject', 's3:DeleteObject', 's3:AbortMultipartUpload'],
        Resource: 'arn:aws:s3:::lake/tables/access_log/*',
      },
    ],
  };
  const layout = `s3://lake/tables/access_log/
  _delta_log/
    00000000000000000000.json                 the table, created
    00000000000000000001.json                 a commit: a version of the table
    …
    00000000000000000100.checkpoint.parquet   the table's whole state at version 100
    _last_checkpoint
  host=web-1/
    3f9a1c07-01a2…48.parquet
  host=__HIVE_DEFAULT_PARTITION__/
    3f9a1c07-01a2…9c.parquet                  rows whose host is null or empty`;
</script>

<GuideLayout
  title="Delta Lake destination"
  description="Smeltr writes Parquet files to object storage and commits each new table version in _delta_log. Configure the destination and verify the first write."
  {sections}
>
  <h1>Delta Lake</h1>
  <p class="lede">
    Smeltr writes Parquet files to object storage and commits each new table version in <code
      >_delta_log</code
    >. Choose a storage path or an external table registered in Databricks Unity Catalog.
  </p>

  <h2 id="before-you-start">Check table compatibility</h2>
  <p>
    <strong>Use a dedicated path for each table.</strong> Cleanup can delete unrelated files under
    the table root. If another tool manages retention, disable <code>maintainTable</code>.
    <a href="#maintenance">Review the cleanup schedule</a> before writing.
  </p>
  <ul>
    <li>
      Use Amazon S3 (<code>s3://bucket/path</code>), Google Cloud Storage (<code
        >gs://bucket/path</code
      >) or Azure Blob Storage (<code>abfss://container@account.dfs.core.windows.net/path</code>).
      S3-compatible stores must support conditional writes. A request with
      <code>If-None-Match: *</code> must succeed only if the key is unused.
    </li>
    <li>
      For a direct path, Smeltr creates a missing table unless <code>autoCreate</code> is off. If
      you disable it, create the table first. For <a href="#unity-catalog">Unity Catalog</a>, use an
      existing external table. Managed tables are unsupported.
    </li>
    <li>
      Check existing tables against these requirements before starting the destination.
      <ul>
        <li>
          its protocol needs reader version 3 or lower and writer version 7 or lower, and each
          writer feature it names is one of <code>appendOnly</code>, <code>invariants</code>,
          <code>checkConstraints</code>, <code>changeDataFeed</code>,
          <code>columnMapping</code>, <code>v2Checkpoint</code>, <code>domainMetadata</code>,
          <code>deletionVectors</code>, <code>vacuumProtocolCheck</code>,
          <code>timestampNtz</code>, <code>clustering</code>, <code>rowTracking</code>,
          <code>typeWidening</code>, <code>identityColumns</code>,
          <code>inCommitTimestamp</code>, <code>materializePartitionColumns</code>,
          <code>icebergCompatV2</code>, <code>variantType</code>, <code>variantShredding</code> and
          <code>allowColumnDefaults</code>;
        </li>
        <li>its files are Parquet;</li>
        <li>it maps columns by name or by id, or not at all;</li>
        <li>it sets no check constraint;</li>
        <li>
          if it sets <code>delta.parquet.format.version</code>, the value is <code>1.0.0</code> or a
          version 2, such as <code>2.12.0</code>;
        </li>
        <li>
          if it sets <code>delta.enableIcebergCompatV2</code> to <code>true</code>, it maps columns,
          does not enable deletion vectors, gives every array's element an id in
          <code>delta.columnMapping.nested.ids</code>, and records only type changes Iceberg allows;
        </li>
        <li>no column is generated or has an invariant;</li>
        <li>
          any default is a supported <a href="#column-defaults">literal</a> on a top-level column;
        </li>
        <li>every array's element allows null values;</li>
        <li>
          every column your pipeline omits allows null values, has a supported non-null default, or
          is an <a href="#identity-columns">identity column</a>;
        </li>
        <li>it has a column a data file can hold, one that is not <code>void</code> alone;</li>
        <li>
          it is partitioned by columns of type <code>boolean</code>, <code>byte</code>,
          <code>short</code>, <code>integer</code>, <code>long</code>, <code>double</code>,
          <code>date</code>, <code>timestamp</code> or <code>string</code>.
        </li>
      </ul>
      The destination refuses to start on any other, and says why.
    </li>
    <li>
      Grant <a href="#permissions">storage permissions</a> to the configured S3 key or role, or to the
      worker identity if you use its credentials. For Unity Catalog, check the permissions of the credentials
      it issues.
    </li>
    <li>
      All routes writing to this destination must produce the same record type. See <a
        href="#columns">Schema and partitions</a
      >.
    </li>
  </ul>

  <h2 id="permissions">Storage permissions</h2>
  <p>For S3, grant the following permissions for the table path.</p>
  <ul>
    <li><code>s3:ListBucket</code> on the table's location;</li>
    <li><code>s3:GetObject</code>, <code>s3:PutObject</code> and <code>s3:DeleteObject</code>;</li>
    <li><code>s3:AbortMultipartUpload</code>.</li>
  </ul>
  <p>
    In Google Cloud Storage or Azure Blob Storage, the signing credentials need to list, read, write
    and delete objects under the table's location.
  </p>
  <p>A policy for the table in the example:</p>
  <pre><code>{@html highlight(json(policy))}</code></pre>
  <p>
    With <code>roleArn</code>, the role carries this policy and the credentials the destination
    starts from may assume it.
  </p>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. For direct access, set <code>location</code> to the table
    root. For catalog access, use <code>unityCatalog</code> and select an existing external table.
  </p>
  <p>
    This example uses the worker’s AWS credentials to write to <code
      >s3://lake/tables/access_log</code
    >. The <code>host</code> partition applies only when Smeltr creates the table.
  </p>
  <pre><code>{@html highlight(json(examples.deltaDestination))}</code></pre>
  <ProductScreenshot
    source="delta-destination-form"
    width={832}
    height={512}
    alt="The Delta form on the Destinations page: id lake-access, table named by a location, location s3://lake/tables/access_log, each worker's credentials."
    caption="A Delta destination on the Destinations page. Partition by, region, endpoint and role sit under Advanced."
  />
  <p>
    Writes the same table in a MinIO bucket, signed with the access key in the worker-host variables <code
      >MINIO_ACCESS_KEY</code
    >
    and <code>MINIO_SECRET_KEY</code>.
  </p>
  <pre><code>{@html highlight(json(examples.deltaMinioDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Send a record with a unique value in an existing column. Allow one commit interval (<code
        >fileIntervalSecs</code
      >).
    </li>
    <li>
      Check the table history or <code>_delta_log/</code> for a new version. Query that version with a
      Delta reader and confirm the value appears.
    </li>
  </ol>

  <h2 id="maintenance">Manage retention, cleanup and compaction</h2>
  <p>
    Turn off <code>maintainTable</code> if another tool maintains the table. Smeltr then stops deleting
    old log entries and orphan files, and stops compacting small files.
  </p>
  <p>
    Smeltr writes a checkpoint every 100 commits by default. Set
    <code>delta.checkpointInterval</code> on the table to change this interval.
  </p>
  <p>
    To have Smeltr's checkpoints also store the table's statistics as typed columns, set
    <code>delta.checkpoint.writeStatsAsStruct</code> to <code>true</code> on a table that Smeltr did not
    create, or that it created before 1.5.1. A query engine may then plan queries on a large table faster.
    The checkpoints are larger. Smeltr sets the property on each table it creates.
  </p>
  <p>
    To have Smeltr write V2 checkpoints, set <code>delta.checkpointPolicy</code> to <code>v2</code>
    on the table. The table must also have the <code>v2Checkpoint</code> feature. Smeltr writes classic
    checkpoints for every other table.
  </p>
  <p>After every tenth commit to the table, Smeltr updates the table's log:</p>
  <ul>
    <li>It writes a checkpoint if one is due.</li>
    <li>
      It writes a compacted commit for every 10 commits since the last checkpoint. This is a
      <code>.compacted.json</code> file in <code>_delta_log/</code>. A reader that supports
      compacted commits can then open the table from fewer files.
    </li>
    <li>
      It writes a version checksum file for the last checkpoint's version and each version after it.
      This is a <code>.crc</code> file in <code>_delta_log/</code>. It records the number of data
      files in that version and their total size. A reader that supports version checksum files can
      use it to check that it read the log correctly. If another tool's commit leaves Smeltr unable
      to count the table's files, Smeltr writes no more version checksum files until the next
      checkpoint.
    </li>
  </ul>
  <p>
    If another tool makes a tenth commit, Smeltr updates the log after the next tenth commit that
    Smeltr makes.
  </p>
  <p>
    With <code>maintainTable</code> on, every worker that writes to the table also maintains it, in the
    background while the worker has the table open:
  </p>
  <ul>
    <li>
      Every hour, each worker checks for small files to compact among the files that it wrote.
    </li>
    <li>
      Smeltr picks one of these workers to also compact the files that are at least a day old,
      whichever worker or tool wrote them.
    </li>
    <li>Once a day, that same worker also checks for orphan files to delete.</li>
    <li>
      After Smeltr writes a checkpoint, it also deletes old log entries and unused sidecar files.
    </li>
  </ul>
  <h3>Old log entries</h3>
  <p>
    After each checkpoint, Smeltr deletes log entries older than
    <code>delta.logRetentionDuration</code>. The default retention period is 30 days. Smeltr keeps
    the checkpoint needed to read the retained history. Set
    <code>delta.enableExpiredLogCleanup</code>
    to <code>false</code> to keep every log entry.
  </p>
  <h3>Unused sidecar files</h3>
  <p>
    V2 checkpoints keep their lists of data files in sidecar files, in <code
      >_delta_log/_sidecars/</code
    >. After each checkpoint, Smeltr deletes sidecar files that no checkpoint uses. It keeps every
    sidecar file for at least a day. Set <code>delta.enableExpiredLogCleanup</code> to
    <code>false</code> to keep them all, along with old log entries.
  </p>
  <h3>Orphan files</h3>
  <p>
    Give each table its own storage location. Store no other files there. Once a day, Smeltr deletes
    any file there that meets both conditions:
  </p>
  <ul>
    <li>The table does not reference the file.</li>
    <li>
      The file was last modified longer ago than <code>delta.deletedFileRetentionDuration</code>.
      The default retention period is seven days.
    </li>
  </ul>
  <p>
    Orphan files include files removed from the table and files left behind by failed writes. A file
    is not an orphan file if its name, or the name of a folder it is in, starts with <code>_</code>
    or <code>.</code>, such as the files in <code>_delta_log/</code>.
  </p>
  <h3>Compaction</h3>
  <p>
    Compaction combines small files in the same partition into fewer, larger files. Smeltr considers
    a file small if it's less than 75% of the target size.
  </p>
  <p>
    The table's <code>delta.targetFileSize</code> property sets the target size. If the table
    doesn't set it, the target is <strong>Largest file</strong> (<code>maxObjectBytes</code>).
  </p>
  <ul>
    <li>
      <strong>Hourly check.</strong> A partition qualifies when its small files total at least the target
      size.
    </li>
    <li>
      <strong>Daily check.</strong> A partition qualifies if it has at least two small files, even
      if their combined size is below the target. One small file is enough if it is not in the
      table's current <a href="#sort-order">sort order</a>.
    </li>
    <li>
      <strong>Sorted file clusters.</strong> To let queries that filter on the columns of the
      table's
      <a href="#sort-order">sort order</a> skip more files, raise
      <strong>sorted file cluster size</strong> (<code>sortedFileClusterBytes</code>). The default
      is 100 GiB. A sorted file cluster is the files that one merge writes, with their rows in order
      from one file to the next. The hourly and daily checks merge a cluster again once the
      partition's smaller files and clusters have at least as much data. The checks stop merging a
      cluster once it reaches 75% of the sorted file cluster size. Each merge rewrites the whole
      cluster.
    </li>
    <li>
      <strong>Deleted rows.</strong> The daily check also rewrites any file, whatever its size, with more
      than 5% of its rows deleted.
    </li>
    <li>
      <strong>Files that another tool clustered.</strong> Run that tool's own compaction for these files.
      Smeltr does not rewrite them, even if they are small or have deleted rows.
    </li>
  </ul>
  <p>
    A partition can still contain several files after compaction. Smeltr can finish the remaining
    work in later runs.
  </p>
  <p>
    Each new file leaves out deleted rows. If the table uses row tracking, each row keeps its row ID
    and row commit version. If another writer changes those files during compaction, Smeltr leaves
    them for the next compaction.
  </p>
  <p>
    Compaction leaves the original files in storage. Orphan removal can delete them once the table
    no longer references them and their last modification is older than
    <code>delta.deletedFileRetentionDuration</code> (seven days by default).
  </p>
  <h3 id="deletes-during-merges">When another tool deletes or updates rows</h3>
  <p>
    If another tool often deletes or updates rows in a table that has a <a href="#sort-order"
      >sort order</a
    >, Smeltr may keep discarding its merges. To prevent this, do one or more of these:
  </p>
  <ul>
    <li>
      <strong>Have that tool delete less often.</strong> For example, run its deletes together once a
      day.
    </li>
    <li>
      <strong>Make each merge smaller.</strong> Lower the <strong>sorted file cluster size</strong>
      (<code>sortedFileClusterBytes</code>). Each merge then finishes sooner, so a delete is less
      likely to happen during it. The cost is that queries that filter on the sort columns can skip
      fewer files.
    </li>
  </ul>
  <p>
    A merge reads a group of files and replaces them with new ones. If another tool deletes or
    updates a row in any of those files before the merge finishes, Smeltr discards the whole merge.
    The other tool's change stays, and no rows are lost. A later check starts the merge again.
  </p>
  <p>
    If another tool changes the same files at shorter intervals than a large merge takes, Smeltr may
    discard every large merge. Queries then keep reading more files. Smeltr does not log a discarded
    merge.
  </p>
  <p>
    A merge can also finish while the other tool is deleting rows from the same files. Check that
    tool's documentation for what it does when the files it is changing have been replaced.
  </p>
  <h3>Incomplete uploads in S3</h3>
  <p>
    Large files go up as multipart uploads, and a worker that stops without shutting down can leave
    one unfinished. In S3, give the bucket a
    <a
      href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html"
      >lifecycle rule that aborts incomplete multipart uploads</a
    > after a day.
  </p>

  <h2 id="sort-order">Sort order</h2>
  <p>
    If most of your queries filter on the same one or two columns, such as <code>host</code> and
    <code>user</code>, give the table a sort order that names them. Each file then keeps rows with
    close values together, which can let a query engine skip files.
  </p>
  <ul>
    <li>
      Name as few columns as you can. Each column you add makes queries that filter on the other
      columns read more files.
    </li>
    <li>
      Put a column whose values only grow, such as a time, first. If it comes later, queries for a
      range of its values read more files.
    </li>
    <li>
      Check that your workers have CPU to spare before you set or change the sort order. The next
      daily compaction sorts every small file that is not in the new order.
    </li>
    <li>
      With one sort column, keep <code>maintainTable</code> on, or have another tool compact the
      files. Smeltr sorts each file in memory, which makes the files smaller.
      <a href="#maintenance">Compaction</a> then merges them into larger sorted files. When one merge
      writes several files, their rows are in order from one file to the next, which can let a query engine
      skip whole files.
    </li>
    <li>
      With two or more sort columns, keep <code>maintainTable</code> on, so that a query that filters
      on any one of them can skip files.
    </li>
    <li>
      Name only text, number and time columns. Smeltr also sorts by <code>bytes</code> and
      <code>bool</code> columns, but it records no lowest or highest value for them, so a query engine
      cannot use those values to skip files.
    </li>
    <li>
      Do not sort a table by one of its partition columns. Every row in a partition has the same
      value for that column, so sorting by it does not help a query engine skip files.
    </li>
    <li>
      Before you name a sort order for a table that Smeltr will create without
      <code>partitionBy</code>, check every other tool that writes to the table. Each must support
      Delta's <code>clustering</code> and <code>domainMetadata</code> writer features. Smeltr
      creates a <a href="https://docs.delta.io/delta-clustering/">clustered table</a>, and the sort
      order's columns are its clustering columns.
    </li>
    <li>
      If you run Spark's <code>OPTIMIZE</code> on that table, name 9 sort columns or fewer. In Delta
      Lake 4.0.0, <code>OPTIMIZE</code> fails on a table clustered by 10 or more columns.
    </li>
  </ul>
  <p>
    Set <strong>sort order</strong> in the destination's Advanced section. It applies to every table
    the destination writes. Name a nested column by its path, such as <code>source.ip</code>.
  </p>
  <p>
    If a pipeline's tables need a different order, name the columns in a
    <a href="/docs/steps/code">Code step</a> of that pipeline. If they need no sort order, set
    <code>__destination.sortOrder</code> to <code>[] as array&lt;str&gt;</code>.
  </p>
  <pre><code>{@html highlight('__destination.sortOrder = ["time", "host"];')}</code></pre>
  <ul>
    <li>
      When Smeltr creates a table, it sets the sort order that its first records name. If
      <code>__destination.sortOrder</code> is null or not set in them, it sets the destination's.
    </li>
    <li>
      To set the sort order of a table that already exists, keep <code>evolveSchema</code> on. Smeltr
      does this only if the table has no sort order. It sets the destination's sort order when it opens
      the table, and a pipeline's when a record first names one.
    </li>
    <li>
      A table keeps the first sort order it gets, even if another pipeline or the destination names
      a different one.
    </li>
    <li>
      If a table uses liquid clustering, Smeltr sorts its files by the table's clustering columns,
      whatever sort order a pipeline or the destination names.
    </li>
    <li>With one sort column, rows are sorted from low to high, with nulls first.</li>
  </ul>
  <p>
    Smeltr never changes a sort order that a table already has. If the table uses liquid clustering,
    change its clustering columns in your query engine. In Spark, use
    <a href="https://docs.delta.io/delta-clustering/#change-clustering-columns"
      ><code>ALTER TABLE … CLUSTER BY</code></a
    >.
  </p>
  <p>
    For any other table, keep <code>evolveSchema</code> on and follow these steps in order. A pipeline
    or destination that still names the old columns can set the old order again.
  </p>
  <ol>
    <li>
      Clear <strong>sort order</strong> on the destination, and remove
      <code>__destination.sortOrder</code> from every pipeline that writes the table. Then deploy. Until
      step 3, a table that the destination creates gets a sort order only if a pipeline names one.
    </li>
    <li>
      In your query engine, remove the table's <code>smeltr.sortOrder</code> property. In Spark, use
      <a href="https://spark.apache.org/docs/latest/sql-ref-syntax-ddl-alter-table.html"
        ><code>ALTER TABLE … UNSET TBLPROPERTIES ('smeltr.sortOrder')</code></a
      >.
    </li>
    <li>Name the new columns in the same places, and deploy.</li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt>
      <strong>the routes writing here write different records, and a table has one schema</strong>
    </dt>
    <dd>
      Two routes feeding the destination write records of different types. Make them write the same
      record, or give each table a destination of its own.
    </dd>
    <dt><strong>the table does not exist, and <code>auto-create</code> is off …</strong></dt>
    <dd>Create the table, or turn on <code>auto-create</code>.</dd>
    <dt><strong>the record has fields the table has no columns for: …</strong></dt>
    <dd>
      Remove those fields from the pipeline, add the columns to the table, or turn on
      <code>evolve schema</code>.
    </dd>
    <dt><strong>… is … in the table, and the record writes … there as …</strong></dt>
    <dd>
      The table holds a column as another type than the record's field. Rename the field in the
      pipeline or the column in the table.
    </dd>
    <dt><strong>the table's column … is not nullable …</strong></dt>
    <dd>
      Your pipeline omits a column that is not nullable. Add the missing field to your pipeline,
      make the column nullable, set a supported non-null default on the top-level column, or write
      to a separate table.
    </dd>
    <dt>
      <strong>the table needs writer version …</strong>, <strong>reader version …</strong>, or
      <strong>the writer feature …</strong>
    </dt>
    <dd>
      The table's protocol asks for more than this writer does. Write to a table whose protocol
      <a href="#before-you-start">Check table compatibility</a> lists.
    </dd>
    <dt><strong>column mapping mode … is not supported</strong></dt>
    <dd>Write to a table that maps columns by name or by id, or not at all.</dd>
    <dt>
      <strong
        >the table uses column mapping but lacks <code>delta.columnMapping.maxColumnId</code>, so
        new record columns cannot be assigned IDs</strong
      >
    </dt>
    <dd>
      The writer that mapped the table's columns did not record the highest column id it gave. The
      destination writes such a table only while the record adds no column. Drop the new field in
      the pipeline, or write another table.
    </dd>
    <dt>
      <strong>the table is IcebergCompatV2 and maps no columns …</strong> or
      <strong>… enables deletion vectors …</strong>
    </dt>
    <dd>
      IcebergCompatV2 needs the table to map its columns and to have no deletion vectors; this table
      does not meet that, so an Iceberg reader could not read what the destination adds. Write to
      another table.
    </dd>
    <dt>
      <strong>the table is IcebergCompatV2, and its column … gives … no id …</strong> or
      <strong>… changed type in a way Iceberg does not allow …</strong>
    </dt>
    <dd>
      Another writer left an array's element without its id, or changed a column's type in a way
      Iceberg does not allow. Write to another table.
    </dd>
    <dt><strong>the table has the check constraint …</strong></dt>
    <dd>
      The destination does not check constraints. Drop the constraint, or write another table.
    </dd>
    <dt><strong>the table property <code>delta.parquet.format.version</code> is …</strong></dt>
    <dd>
      Set the property to <code>1.0.0</code> or to a version 2, such as <code>2.12.0</code>. Or
      remove it, and Smeltr uses <code>1.0.0</code>.
    </dd>
    <dt><strong>the table's column … carries …, which this writer cannot honour</strong></dt>
    <dd>
      The column is generated, carries an invariant, is an identity column inside a struct, or has a
      default that is not a literal or is inside a struct. The destination honours none of these.
      Write to a table without such a column.
    </dd>
    <dt>
      <strong
        >the record writes …, an identity column the table generates and lets no writer set</strong
      >
    </dt>
    <dd>
      Drop the field in the pipeline, so the destination generates the column's values, or set
      <code>delta.identity.allowExplicitInsert</code> on the column.
    </dd>
    <dt><strong>the table is partitioned by its identity column …</strong></dt>
    <dd>
      A partition value is the record's, and the destination generates this column's values. Write
      to a table partitioned by other columns.
    </dd>
    <dt>
      <strong>the identity column … has no value left in a long's range</strong>
    </dt>
    <dd>
      The column's sequence has reached the end of a <code>long</code>'s range, and the row is
      refused. Give the table a new identity column.
    </dd>
    <dt><strong>the table is partitioned by …, a … column …</strong></dt>
    <dd>
      The partition column is of a type the destination writes no partition value of. Partition by
      another column.
    </dd>
    <dt><strong>the row's partition values make a key of … bytes …</strong></dt>
    <dd>
      The row's partition values make the file's key too long. Partition by a shorter value, or
      shorten it in the pipeline.
    </dd>
    <dt>
      <strong>another writer dropped a column the record writes</strong>,
      <strong>changed the table's partitioning</strong>, or
      <strong>another table replaced the table at this location</strong>
    </dt>
    <dd>
      The table changed under the destination, and its files no longer fit it. The destination reads
      the table again and writes the same records to fit it. The error then clears by itself. As on
      a restart, it adds back any column of its records that the other writer dropped. If another
      table is now at its location, it writes to that table.
    </dd>
    <dt><strong>commit did not land within …: other writers committed first</strong></dt>
    <dd>
      Raise <code>fileIntervalSecs</code>, or make the table's other writers commit less often.
      Other writers kept committing first for <code>stallAfterSecs</code>. The destination writes
      the records again by itself.
    </dd>
    <dt>
      <strong>the table's sort order cannot be applied, so its files are written unsorted</strong>
    </dt>
    <dd>
      The rows are written. To have new files sorted, <a href="#sort-order">change the sort order</a
      >
      to columns that Smeltr can sort by: text, number, time, <code>bytes</code> or
      <code>bool</code>
      columns.
    </dd>
    <dt><strong>Access denied writing to storage</strong></dt>
    <dd>
      Check that whatever signs for storage has every permission
      <a href="#permissions">Storage permissions</a> lists, under the table's location.
    </dd>
    <dt>
      <strong
        >the table's orphan files could not all be removed: the worker tries again in a day</strong
      >
    </dt>
    <dd>
      Check that whatever signs for storage may list and delete objects under the table's location.
      A table whose log names a file outside that location's bucket or container keeps its orphan
      files.
    </dd>
    <dt><strong>the table's files could not all be compacted</strong></dt>
    <dd>
      The warning ends with an error. Find that error under <a href="#compaction-errors"
        >Compaction errors</a
      >.
    </dd>
    <dt>
      <strong
        >Give this worker more memory for table maintenance. Merging 10 of this table's sorted file
        clusters at once can take … MiB, and table maintenance on this worker has … MiB. Until then,
        compaction rewrites the table's rows more often.</strong
      >
    </dt>
    <dd>
      Raise the memory limit of every worker in the worker group, or raise
      <code>worker.runtime.maintenance_weight</code> to give table maintenance
      <a href="/docs/enroll-worker/sizing#share-memory">a larger share</a>. A table with more
      columns needs more memory. For example, with 128 MiB row groups, Smeltr calculates about 3.3
      GiB for a table with 100 columns.
    </dd>
    <dt>
      <strong
        >the table's maintenance ran for more than an hour, so its next run and the other tables'
        runs on this worker started late</strong
      >
    </dt>
    <dd>
      The run has finished, and you do not need to do anything. A worker maintains one table at a
      time, so its other tables waited for this run.
    </dd>
    <dt>
      <strong>names both a location and a unityCatalog table</strong>, or
      <strong>names no table</strong>
    </dt>
    <dd>
      Name the table's root as <code>location</code>, or its <code>unityCatalog</code> table.
    </dd>
    <dt><strong>names … beside a unityCatalog table</strong></dt>
    <dd>
      The destination takes its storage credentials from Unity Catalog. Take the access key, the
      role or the auth endpoint out.
    </dd>
    <dt><strong>… /oidc/v1/token refused the sign-in (…): …</strong></dt>
    <dd>
      The workspace refused the service principal's client id or secret. Check
      <code>clientId</code> and the secret <code>clientSecret</code> names.
    </dd>
    <dt>
      <strong
        >the delta destination takes its client secret from …, which this worker does not have</strong
      >
    </dt>
    <dd>
      The worker cannot read the <a href="/docs/secrets">credential</a> <code>clientSecret</code> names.
      Set the variable on the worker host, or store the secret.
    </dd>
    <dt><strong>Unity Catalog refused the table … (…): …</strong></dt>
    <dd>
      Unity Catalog answered with the status and the error the message names. On 403, check the
      service principal's access to the table: see <a href="#unity-catalog-databricks"
        >Set up Databricks</a
      >. On 404, check <code>table</code>.
    </dd>
    <dt><strong>the table is …, not Delta</strong></dt>
    <dd>The table is in another format. Name a Delta table.</dd>
    <dt>
      <strong>the table is …; only an external table is supported</strong>
    </dt>
    <dd>The table is managed, or of another type. Name an external Delta table.</dd>
    <dt><strong>Unity Catalog refused credentials for the table's storage (…): …</strong></dt>
    <dd>
      Check the service principal's access to write the table. See
      <a href="#unity-catalog-databricks">Set up Databricks</a>.
    </dd>
    <dt>
      <strong
        >Unity Catalog vended no credentials for the table's storage that this writer takes</strong
      >
    </dt>
    <dd>
      Unity Catalog vended credentials this destination does not take. It takes AWS keys, an Azure
      SAS token or a Google Cloud token.
    </dd>
  </dl>

  <h3 id="compaction-errors">Compaction errors</h3>
  <p>If more than one entry matches the error, use the first.</p>
  <dl>
    <dt><strong>Not enough memory</strong></dt>
    <dd>
      The error contains <code>bytes this worker can hold for it</code> or
      <code>this worker has no memory free</code>. Give the worker more memory. Merging sorted files
      needs memory for part of at least two of them at once. Until the worker has enough, Smeltr
      leaves the files it could not compact as they are.
    </dd>
    <dt><strong>Unity Catalog refuses a request</strong></dt>
    <dd>
      The error contains <code>Unity Catalog refused</code>. Find the same error under
      <a href="#troubleshooting">Troubleshooting</a>, and do what it says.
    </dd>
    <dt><strong>No permission in storage</strong></dt>
    <dd>
      The error contains <code>The operation lacked the necessary privileges</code> or
      <code>The operation lacked valid authentication credentials</code>. Give the identity Smeltr
      uses every permission for the table's location listed in
      <a href="#permissions">Storage permissions</a>.
    </dd>
    <dt><strong>Storage does not answer or returns an error</strong></dt>
    <dd>
      The error contains <code>no answer within</code> or <code>Generic … error</code>. Check that
      the worker can reach storage. If it can, the rest of the error gives the cause. If storage was
      down and is back, you do not need to do anything. Smeltr tries again at its next check.
    </dd>
    <dt><strong>A file is missing from storage</strong></dt>
    <dd>
      The error contains <code>Object at location … not found</code>. Restore the file in storage.
      The table still lists it. If you cannot restore it, remove it from the table with your query
      engine.
    </dd>
    <dt><strong>Smeltr cannot read a data file</strong></dt>
    <dd>
      The error contains <code>could not read … as Parquet</code>
      or <code>in a file and … in the table</code>. Rewrite the table's data files with your query
      engine. If your query engine cannot read the file either, restore the file in storage.
    </dd>
    <dt><strong>Smeltr cannot read a deletion vector</strong></dt>
    <dd>
      The error contains <code>the deletion vector</code>. Compact the table with your query engine.
    </dd>
    <dt><strong>Other commits land first</strong></dt>
    <dd>
      The error contains <code>other writer commits interrupted the write</code>. If you see it now
      and then, you do not need to do anything. Smeltr tries again at its next check, and no rows
      are lost. If you keep seeing it, raise <code>fileIntervalSecs</code> on every Smeltr destination
      that writes to the table, or make the table's other writers commit less often. New rows then take
      longer to appear in the table.
    </dd>
    <dt><strong>Another error</strong></dt>
    <dd>The error gives the cause. Check that your query engine can read the table.</dd>
  </dl>
  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="delta" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <p>
    A <a href="#sort-order">sort order</a> belongs to the whole table, not only to the record that names
    it.
  </p>
  <FieldsTable names={kind(DESTINATIONS, 'delta').reads ?? []} />

  <h2 id="unity-catalog">Unity Catalog</h2>
  <p>
    A Delta table registered in Databricks Unity Catalog is named by <code>unityCatalog</code>, in
    place of <code>location</code>. The destination signs in to the workspace as a service
    principal, takes the table's location and storage credentials from Unity Catalog, and renews the
    credentials before they expire, so it holds no storage credentials of its own. The table is an
    external Delta table in S3, Google Cloud Storage or Azure Blob Storage, and it must exist.
    Everything after that is as for a table named by
    <code>location</code>.
  </p>
  <p>
    Writes the external table <code>main.logs.web</code>, signed in to its workspace as the service
    principal whose OAuth secret is in the worker-host variable
    <code>DATABRICKS_CLIENT_SECRET</code>. The table's S3 bucket is in <code>us-west-2</code>.
  </p>
  <pre><code>{@html highlight(json(examples.deltaUnityCatalogDestination))}</code></pre>

  <h3 id="unity-catalog-databricks">Set up Databricks</h3>
  <p>
    Create the service principal and its OAuth secret as Databricks'
    <a href="https://docs.databricks.com/aws/en/dev-tools/auth/oauth-m2m"
      >OAuth machine-to-machine authentication</a
    >
    describes, and give it access to the table as
    <a href="https://docs.databricks.com/aws/en/external-access/credential-vending"
      >credential vending for external system access</a
    >
    describes. Then:
  </p>
  <ul>
    <li><code>workspace</code> is the workspace's URL;</li>
    <li><code>table</code> is the table's name, <code>catalog.schema.table</code>;</li>
    <li><code>clientId</code> is the service principal's client id;</li>
    <li>
      <code>clientSecret</code> is the <a href="/docs/secrets">credential</a> holding its OAuth secret;
    </li>
    <li>
      <code>region</code>, beside <code>unityCatalog</code>, is the region of the table's S3 bucket.
    </li>
  </ul>

  <h3 id="unity-catalog-refused">What is refused</h3>
  <p>The configuration is refused when a Delta destination:</p>
  <ul>
    <li>names both <code>location</code> and <code>unityCatalog</code>, or neither;</li>
    <li>
      gives a <code>workspace</code> that is not an <code>https://</code> address with nothing after
      its host, or an <code>http://</code> one off this host;
    </li>
    <li>names a <code>table</code> that is not three parts, <code>catalog.schema.table</code>;</li>
    <li>names no <code>clientId</code>;</li>
    <li>
      names <code>accessKeyId</code>, <code>secretAccessKey</code>, <code>roleArn</code> or
      <code>authEndpoint</code> beside <code>unityCatalog</code>: the destination takes its storage
      credentials from Unity Catalog.
    </li>
  </ul>
  <p>
    The destination refuses to start on a table that is not Delta or not external, and on one
    reached through a multi-region access point.
  </p>

  <h2 id="columns">Schema and partitions</h2>
  <p>
    The table's schema is the record the routes write here, its fields the table's columns, nested
    fields as structs and arrays as arrays. A missing table is created with that schema, as a plain
    Delta table, with <code>partitionBy</code> as its partition columns. A table that exists keeps
    its columns and its partitioning: a field it lacks, at any depth, is added as a nullable column
    before any file is written, and a column the record lacks reads as null in the rows written,
    unless it has a supported non-null default or is an identity column. A field that can hold no
    value,
    <code>null</code> or a list or closed struct of nothing else, has no column. With
    <code>autoCreate</code> off, the destination refuses to start until the table exists. With
    <code>evolveSchema</code> off, it never changes the table's columns: it refuses to start while
    the record has a field the table lacks, and under <code>otherKeys</code> <code>each</code> it
    refuses a row whose key the table has no column for. With it on, a table or column without a
    comment gets one from the
    <a href="/docs/schemas#comments">descriptions in your pipelines and schemas</a>. Each field is
    written as the Delta type of its
    <a href="/docs/code-reference#types">record type</a>:
  </p>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Record type</th><th scope="col">Delta type</th></tr></thead>
      <tbody>
        <tr><th scope="row"><code>bool</code></th><td><code>boolean</code></td></tr>
        <tr><th scope="row"><code>i64</code></th><td><code>long</code></td></tr>
        <tr
          ><th scope="row"><code>duration</code></th><td
            ><code>long</code>, its count of microseconds</td
          ></tr
        >
        <tr><th scope="row"><code>f64</code></th><td><code>double</code></td></tr>
        <tr><th scope="row"><code>str</code></th><td><code>string</code></td></tr>
        <tr
          ><th scope="row"><code>variant</code></th><td
            >JSON <code>string</code>. A new column is native <code>variant</code> if the table has
            the <code>variantType</code> feature and <code>delta.enableIcebergCompatV2</code> is not
            <code>true</code>.</td
          ></tr
        >
        <tr><th scope="row"><code>datetime</code></th><td><code>timestamp</code>, in UTC</td></tr>
        <tr><th scope="row"><code>bytes</code></th><td><code>binary</code></td></tr>
        <tr><th scope="row"><code>array&lt;T&gt;</code></th><td><code>array</code></td></tr>
        <tr
          ><th scope="row"><code>{'{name: T, ...}'}</code></th><td
            ><code>struct</code>; an open object's other keys go in a column named
            <code>rest</code>, a map of strings in a new table</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>
    It refuses to start when the table holds a field as another type, or has two columns of one
    struct whose names differ only in case. A partition column is a top-level column of a primitive
    type other than <code>bytes</code>.
  </p>
  <p>
    Smeltr refuses a record if it supplies <code>null</code> for a non-nullable column. Other valid records
    can still be written.
  </p>
  <p>
    Delta
    <a
      href="https://github.com/delta-io/delta/blob/master/PROTOCOL.md#partition-value-serialization"
      >treats an empty partition value as null</a
    >. If a partition column is non-nullable, Smeltr also refuses records with an empty value in
    that column.
  </p>
  <p>
    By default, Smeltr retries <a href="/docs/delivery#refused">refused records</a> while the source
    waits. To send refused records to another destination for investigation or drop them, configure
    <strong>Exceptions</strong> on the Routes page.
  </p>
  <p>
    In a table that sets <code>delta.enableIcebergCompatV2</code> to <code>true</code>, each new
    array's element also takes an id in <code>delta.columnMapping.nested.ids</code>, and the files
    carry it, as an Iceberg reader of the table needs.
  </p>

  <h3 id="identity-columns">Identity columns</h3>
  <p>
    The destination generates the values of each top-level identity column the record does not
    write. Each row takes the next value in the column's sequence, which starts at
    <code>delta.identity.start</code>, moves by <code>delta.identity.step</code> and lies past
    <code>delta.identity.highWaterMark</code>. No value is given twice, by this writer or another.
    It reserves values a block at a time, in commits that raise the high-water mark, so the mark can
    stand past the largest value in the table. A row that would take a value past a
    <code>long</code>'s range is <a href="/docs/delivery#refused">refused</a>. The record may write
    an identity column only if the column sets <code>delta.identity.allowExplicitInsert</code>; its
    values are then written as they are.
  </p>

  <h3 id="column-defaults">Column defaults</h3>
  <p>
    A top-level column the record does not write takes its default in every row, partition columns
    too. The default must be a literal of the column's type, such as <code>42</code>,
    <code>'n/a'</code>, <code>DATE '2024-01-01'</code> or
    <code>TIMESTAMP '2024-01-01 00:00:00Z'</code>. A <code>timestamp</code> default names its zone;
    a
    <code>timestamp_ntz</code> default does not. A default that is not such a literal, or is on a column
    below the top level, refuses the table.
  </p>

  <h2 id="how-it-works">Files and commits</h2>
  <p>
    When it starts, the destination reads the table, or creates it, and adds the record's new
    columns, as <code>autoCreate</code> and <code>evolveSchema</code> let it. It writes records as Parquet
    files under the table's root, in a directory per partition value:
  </p>
  <pre><code>{layout}</code></pre>
  <p>
    A null or empty partition value is written as <code>__HIVE_DEFAULT_PARTITION__</code> in the
    path. A row whose partition values would make a file's key longer than 1024 bytes is
    <a href="/docs/delivery#refused">refused</a>.
  </p>
  <p>
    To see when Smeltr started a data file, decode the
    <a href="https://www.rfc-editor.org/rfc/rfc9562#name-uuid-version-7">UUIDv7</a> in its name. In
    <code>3f9a1c07-01a2b4e8-7940-7d42-a335-0e9f71bc2d48.parquet</code>, the UUIDv7 starts after the
    first dash. Files that compaction wrote together have the same UUIDv7, so they show the same
    time. The 8 characters before the first dash identify the worker that wrote the file. They are
    left out when <code>maintainTable</code> is off, so the name then starts with the UUIDv7.
  </p>
  <p>
    Each data file also has the partition columns. Where a partition value is empty, the file has
    null in that column. To leave the partition columns out of new data files, set
    <code>delta.writePartitionColumnsToParquet</code> to <code>false</code> on the table. Before you do,
    check that no tool reads the data files directly and needs those columns. Smeltr still writes them
    in these tables:
  </p>
  <ul>
    <li>a table that has the <code>materializePartitionColumns</code> feature;</li>
    <li>
      a table that sets <code>delta.enableIcebergCompatV2</code> to <code>true</code>;
    </li>
    <li>a table whose data files would have no other column.</li>
  </ul>
  <p>
    To choose how new data files and checkpoints are compressed, set
    <code>delta.parquet.compression.codec</code> on the table to <code>zstd</code>,
    <code>snappy</code>, <code>gzip</code>, <code>lz4_raw</code>, <code>lz4</code>,
    <code>none</code> or <code>uncompressed</code>. Smeltr uses that codec instead of the
    destination's
    <code>compression</code>. If the property names any other codec, Smeltr logs a warning and uses
    the destination's. The destination's default is <code>zstd</code>.
  </p>
  <p>
    To choose the version of the Parquet data pages in new data files and checkpoints, set
    <code>delta.parquet.format.version</code> on the table. Before you set it to a version 2, such
    as <code>2.12.0</code>, check that every tool that reads the table supports version 2 data
    pages. The default is <code>1.0.0</code>.
  </p>
  <p>
    The destination commits its files as the table's next version when
    <code>fileIntervalSecs</code> passes, or sooner when the records it holds near its share of the
    worker's memory. A batch is acknowledged once the commit holding its records succeeds. Other
    writers may write the same table. A failed write is tried again until
    <code>stallAfterSecs</code>, and then the batches are written again. When storage's answer to a
    commit is lost past that point, its rows may be in the table twice. Where the table sets
    <code>delta.enableInCommitTimestamps</code> to <code>true</code>, each commit records the time
    it was made, or, when the commit before it is dated at that time or later, one millisecond after
    that commit, so the table's history stays in order when clocks differ.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/destinations/gcs">Google Cloud Storage destination</a></li>
    <li><a href="/docs/destinations/azure-blob">Azure Blob Storage destination</a></li>
    <li><a href="/docs/destinations/iceberg">Apache Iceberg destination</a></li>
    <li><a href="/docs/delivery">Delivery</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
