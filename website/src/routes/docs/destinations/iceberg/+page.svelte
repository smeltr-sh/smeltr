<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the table' },
    { id: 'sign-in', title: 'Grant access' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'maintenance', title: 'Manage retention, cleanup and compaction' },
    { id: 'bloom-filters', title: 'Bloom filters' },
    { id: 'sort-order', title: 'Sort order' },
    { id: 'distinct-value-counts', title: 'Distinct-value counts' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'columns', title: 'Schema and partitions' },
    { id: 'how-it-works', title: 'Commits and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Apache Iceberg destination"
  description="Configure an Apache Iceberg destination, grant catalog and storage permissions, verify the first snapshot, and manage table cleanup."
  {sections}
>
  <h1>Apache Iceberg</h1>
  <p class="lede">
    Smeltr writes records to object storage as Parquet files. It then commits a snapshot through the
    Iceberg REST catalog so you can query the new rows. Workers need access to both services.
  </p>
  <h2 id="before-you-start">Prepare the table</h2>

  <p>
    <strong>Give each table its own data and metadata paths.</strong> Smeltr removes unused files by
    default. If paths overlap, cleanup for one table can delete another table’s files.
    <a href="#maintenance">Review cleanup settings</a> before enabling writes.
  </p>
  <ol>
    <li>
      Check that workers can reach your Iceberg REST catalog, such as
      <a href="https://polaris.apache.org/">Apache Polaris</a>,
      <a href="https://docs.lakekeeper.io/">Lakekeeper</a>,
      <a href="https://docs.aws.amazon.com/glue/latest/dg/iceberg-rest-endpoint.html"
        >AWS Glue's Iceberg endpoint</a
      >, or
      <a
        href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html"
        >S3 Tables</a
      >.
    </li>
    <li>
      Create the namespace in the catalog. Smeltr can create a missing table, but you must create
      its namespace first.
    </li>
    <li>
      Check the table location. Use S3 or compatible storage (<code>s3://</code>), Google Cloud
      Storage (<code>gs://</code>) or Azure Blob Storage (<code>abfss://</code>). Keep
      <code>write.data.path</code>
      and <code>write.metadata.path</code> in the same bucket or container as the table location. Smeltr
      rejects paths outside it.
    </li>
    <li>
      For an existing table, confirm that it is unencrypted and uses Iceberg <a
        href="https://iceberg.apache.org/spec/#format-versioning">format version</a
      >
      2 or 3. All routes feeding this destination must produce the same
      <a href="#columns">record type</a>.
    </li>
  </ol>
  <h3>Decide what Smeltr can change</h3>
  <p>
    All four options are on by default. If your team manages tables separately, turn off the options
    that apply.
  </p>
  <ul>
    <li>
      <code>autoCreate</code> creates missing tables. Turn it off to require an existing table.
      <code>formatVersion</code> sets the format version of the tables Smeltr creates.
    </li>
    <li>
      <code>evolveSchema</code> adds an optional column for each new field. It also adds the
      <a href="#bloom-filters">bloom filters</a> that your pipelines name, and sets the
      <a href="#sort-order">sort order</a> of a table that never had one. A table or column without
      a comment gets one from the
      <a href="/docs/schemas#comments">descriptions in your pipelines and schemas</a>. Turn this
      option off if you approve schema changes separately. With this option off, you must add any
      missing columns before deploying the route.
    </li>
    <li>
      <code>maintainTable</code> expires snapshots, compacts small files and removes orphan files. Turn
      it off if another tool maintains the table.
    </li>
    <li>
      <code>countDistinctValues</code> adds the table's distinct-value counts to its statistics. Turn
      it off if no query engine uses them.
    </li>
  </ul>
  <h2 id="sign-in">Grant access</h2>

  <h3>Catalog permissions</h3>
  <p>
    Grant the catalog identity permission to load and update the table. If Smeltr needs to create
    tables, also grant create permission in the namespace. Choose one catalog sign-in method on the
    Destinations page.
  </p>
  <ul>
    <li><strong>None.</strong> Leave the sign-in fields empty for an anonymous catalog.</li>
    <li>
      <strong>Bearer token.</strong> Set <code>token</code> to a
      <a href="/docs/secrets">credential</a> containing the token.
    </li>
    <li>
      <strong>OAuth client credentials.</strong> Set <code>clientId</code> and
      <code>clientSecret</code>. If your identity provider issues the tokens, set
      <code>tokenUrl</code> to its token endpoint. Set <code>scope</code> if the token endpoint requires
      one. Smeltr renews the token before expiry or if the catalog rejects it.
    </li>
    <li>
      <strong>AWS signatures.</strong> Set <code>signingName</code> to <code>glue</code> for Glue or
      <code>s3tables</code>
      for S3 Tables. Smeltr signs requests with AWS Signature Version 4 using the configured storage key
      or role, falling back to the worker’s AWS credentials. Set <code>region</code> if the catalog URL
      omits it.
    </li>
  </ul>
  <p>
    With anonymous or bearer access, Smeltr uses a table-specific token if the catalog returns one
    when loading the table.
  </p>
  <h3>Storage permissions</h3>
  <p>Grant the storage identity these permissions on the table’s paths.</p>
  <ul>
    <li>
      <strong>Data</strong> — list, write and delete objects. With <code>maintainTable</code> on, also
      grant read access to the data files.
    </li>
    <li><strong>Metadata</strong> — list, read, write and delete objects.</li>
  </ul>
  <p>Smeltr uses the first available credentials in this order.</p>
  <ol>
    <li>
      For S3, an explicit <code>accessKeyId</code> and <code>secretAccessKey</code> pair or a role
      specified by <code>roleArn</code>.
    </li>
    <li>
      Credentials the catalog supplies when Smeltr loads the table (AWS keys, an Azure SAS token or
      a Google Cloud token). Smeltr requests fresh credentials five minutes before expiry.
    </li>
    <li>
      The worker’s cloud credentials, such as an instance role, managed identity or Application
      Default Credentials.
    </li>
  </ol>
  <h2 id="example">Configure the destination</h2>

  <p>
    On the Destinations page, choose Apache Iceberg. Enter the catalog base URL without <code
      >/v1</code
    >, the namespace and the default table. Specify the warehouse if the catalog requires it. Choose
    the sign-in method you prepared above.
  </p>
  <ProductScreenshot
    source="iceberg-destination-form"
    width={832}
    height={844}
    alt="The Apache Iceberg form on the Destinations page: catalog https://polaris.example.com/api/catalog, namespace analytics.web, default table access_log, catalog sign-in OAuth client credentials, client id smeltr."
    caption="An Iceberg destination on the Destinations page. Choose the catalog sign-in, and its fields follow."
  />

  <h3>Apache Polaris with OAuth</h3>
  <p>
    Set <code>CATALOG_CLIENT_SECRET</code> on each worker host to the OAuth client secret. This
    example uses the <code>analytics</code> warehouse and writes to
    <code>analytics.web.access_log</code>. Configure Polaris to supply storage credentials.
  </p>
  <p>
    For a new table, Smeltr partitions by day of <code>ts</code> and splits each day into 16 buckets
    by <code>user.id</code>. An existing table keeps its partition scheme.
  </p>
  <pre><code>{@html highlight(json(examples.icebergDestination))}</code></pre>
  <h3 id="lakekeeper">Lakekeeper with OAuth</h3>
  <p>
    Upgrade to Lakekeeper 0.15.2 or later before you recompute a table's
    <a href="#distinct-value-counts">statistics</a> with another tool.
  </p>
  <ol>
    <li>
      In the identity provider that Lakekeeper uses, create an OAuth client for Smeltr. Follow
      Lakekeeper's
      <a href="https://docs.lakekeeper.io/docs/latest/authentication/">authentication guide</a>.
    </li>
    <li>
      In Lakekeeper, <a href="https://docs.lakekeeper.io/docs/latest/authorization/"
        >grant that client</a
      > permission to create, read and write tables in the namespace.
    </li>
    <li>
      Turn on <a href="https://docs.lakekeeper.io/docs/latest/storage/">vended credentials</a> for
      the warehouse. If your S3 storage does not support them, set <code>accessKeyId</code> and
      <code>secretAccessKey</code> on the destination. Smeltr does not support remote signing.
    </li>
    <li>
      In Smeltr, set <code>catalog</code> to your Lakekeeper address followed by
      <code>/catalog</code>. Set <code>warehouse</code> to the warehouse's name.
    </li>
    <li>
      Set <code>tokenUrl</code> to your identity provider's token endpoint. Set <code>scope</code> to
      the scope that it requires for Lakekeeper.
    </li>
    <li>
      Set <code>CATALOG_CLIENT_SECRET</code> on each worker host to the OAuth client secret.
    </li>
  </ol>
  <p>This example signs in with Keycloak.</p>
  <pre><code>{@html highlight(json(examples.icebergLakekeeperDestination))}</code></pre>
  <h3>AWS Glue with AWS signatures</h3>
  <p>
    Replace the example account ID in <code>warehouse</code> with your AWS account ID. Set
    <code>namespace</code>
    to your Glue database and use the Glue endpoint for your region. This example signs catalog requests
    with the worker’s AWS credentials in <code>us-east-2</code>.
  </p>
  <pre><code>{@html highlight(json(examples.icebergGlueDestination))}</code></pre>
  <h2 id="verify">Verify the first write</h2>

  <ol>
    <li>Send a record with a unique value in an existing field through the source.</li>
    <li>
      Allow one commit interval (<code>fileIntervalSecs</code>, five minutes by default). Check the
      target table’s history for a new snapshot.
    </li>
    <li>
      Query the table for that value with an Iceberg reader. If the snapshot exists but the row is
      missing, check whether <a href="#fields-it-reads"><code>__destination.table</code></a> sent the
      record to a different table.
    </li>
  </ol>
  <h2 id="maintenance">Manage retention, cleanup and compaction</h2>

  <p>
    Turn off <code>maintainTable</code> if another tool maintains the table.
  </p>
  <p>
    Otherwise, every worker that writes to a table also maintains it, in the background while the
    worker has the table open:
  </p>
  <ul>
    <li>
      Every hour, each worker checks for old snapshots to expire, and for small files to compact
      among the files that it wrote.
    </li>
    <li>
      Smeltr picks one of these workers to also compact the files that are at least a day old,
      whichever worker or tool wrote them.
    </li>
    <li>Once a day, that same worker also checks for orphan files to remove.</li>
  </ul>
  <p>All workers can continue writing to the table.</p>
  <p>
    Setting <code>gc.enabled</code> to <code>false</code> stops snapshot expiry and orphan removal.
    Smeltr can still compact files. To stop all three tasks, turn off <code>maintainTable</code>. It
    is off by default for
    <a
      href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-maintenance-overview.html"
      >Amazon S3 Tables, which manages its own maintenance</a
    >. With <code>countDistinctValues</code> on, Smeltr updates distinct-value counts even when
    <code>maintainTable</code> is off.
  </p>
  <h3>Compaction</h3>
  <p>
    Compaction combines small files in the same partition into fewer, larger files. Smeltr considers
    a file small if it’s less than 75% of the target size.
  </p>
  <p>
    The table’s <code>write.target-file-size-bytes</code> property sets the target size. If the
    table doesn’t set it, the target is <strong>Largest file</strong> (<code>maxObjectBytes</code>).
  </p>
  <ul>
    <li>
      <strong>Hourly check.</strong> A partition qualifies when its small files total at least the target
      size.
    </li>
    <li>
      <strong>Daily check.</strong> A partition qualifies if it has at least two small files, even
      if their combined size is below the target. One small file is enough if it is not in the
      table’s current <a href="#sort-order">sort order</a>.
    </li>
    <li>
      <strong>Sorted file clusters.</strong> To let queries that filter on the columns of the
      table’s
      <a href="#sort-order">sort order</a> skip more files, raise
      <strong>sorted file cluster size</strong> (<code>sortedFileClusterBytes</code>). The default
      is 100 GiB. A sorted file cluster is the files that one merge writes, with their rows in order
      from one file to the next. The hourly and daily checks merge a cluster again once the
      partition’s smaller files and clusters have at least as much data. The checks stop merging a
      cluster once it reaches 75% of the sorted file cluster size. Each merge rewrites the whole
      cluster.
    </li>
    <li>
      <strong>Deleted rows.</strong> The daily check also rewrites any file, whatever its size, with more
      than 5% of its rows deleted. Rows deleted by an equality delete file don’t count toward the 5%.
      Neither do rows deleted by a position delete file that covers several data files.
    </li>
  </ul>
  <p>Compaction leaves files written under an earlier partition spec as they are.</p>
  <p>
    A partition can still contain several files after compaction. Smeltr can finish the remaining
    work in later runs.
  </p>
  <p>
    Each new file leaves out deleted rows. If the table uses row lineage, each row keeps its row ID
    and last updated sequence number. If another writer changes those files during compaction,
    Smeltr leaves them for the next compaction. The replaced files stay in older snapshots. Orphan
    removal deletes them after those snapshots expire.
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
    <li>
      <strong>Have that tool write a position delete file for each data file,</strong> if it can. A position
      delete file that covers several data files makes Smeltr discard every merge that is running on the
      table, even in other partitions.
    </li>
  </ul>
  <p>
    A merge reads a group of files and replaces them with new ones. If another tool deletes or
    updates a row in any of those files before the merge finishes, Smeltr discards the whole merge.
    An equality delete file is the exception, and never causes this. The other tool's change stays,
    and no rows are lost. A later check starts the merge again.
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
  <h3>When files are deleted</h3>
  <ul>
    <li>
      <strong>Snapshot expiry.</strong> Every hour, Smeltr checks the table’s
      <a href="https://iceberg.apache.org/spec/#snapshot-retention-policy">retention policy</a>. It
      expires all eligible snapshots together.
      <p>
        To choose how long snapshots are kept, whatever their number, set
        <code>history.expire.max-snapshot-age-ms</code> on the table. If neither the table nor the branch
        sets an age, a snapshot becomes eligible when either condition is met:
      </p>
      <ul>
        <li>It is more than five days old.</li>
        <li>Its branch has at least 10,000 newer snapshots.</li>
      </ul>
      <p>
        Smeltr always keeps the newest snapshots of each branch, as many as <code
          >history.expire.min-snapshots-to-keep</code
        > says. If it is not set, Smeltr keeps the newest one.
      </p>
    </li>
    <li>
      <strong>Orphan removal.</strong> Give each table its own data and metadata paths. Store no
      other files there. Once a day, Smeltr deletes any file there that meets both conditions:
      <ul>
        <li>The table does not reference it.</li>
        <li>It was last modified more than three days ago.</li>
      </ul>
      <p>The three days count from the last modification, not from when a snapshot expired.</p>
    </li>
    <li>
      <strong>Metadata history.</strong> Each commit leaves a previous metadata file. Use the
      Iceberg
      <a href="https://iceberg.apache.org/docs/latest/configuration/#table-behavior-properties"
        >table properties</a
      > <code>write.metadata.delete-after-commit.enabled</code> and
      <code>write.metadata.previous-versions-max</code> to control catalog cleanup. Smeltr enables deletion
      on new tables.
    </li>
  </ul>
  <h3>Incomplete uploads in S3</h3>
  <p>
    Configure an S3 <a
      href="https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html"
      >lifecycle rule to abort incomplete multipart uploads</a
    > after one day. Smeltr uses multipart uploads for files larger than 8 MiB. A worker crash or a timeout
    during an abort can leave an upload unfinished.
  </p>
  <h2 id="bloom-filters">Bloom filters</h2>
  <p>
    Add a bloom filter to a column that people search for one exact value, such as an IP address or
    a file hash. A query engine can use the filter to skip the parts of a file that do not hold the
    value.
  </p>
  <p>
    Name the columns in a <a href="/docs/steps/code">Code step</a> of the pipeline that writes the
    table. Name a nested column by its path, such as <code>source.ip</code>.
  </p>
  <pre><code>{@html highlight('__destination.bloomFilters = ["src_ip", "dst_ip"];')}</code></pre>
  <p>
    The pipeline editor can suggest columns. Open a pipeline that a route sends to this destination,
    and choose a sample in which at least 20 records hold the field. The suggestion appears below
    the steps when the field's values are IP addresses. It also appears for single words or whole
    numbers that differ in at least half of the records, such as user names or account numbers.
    Before you deploy, remove any field from the list that people do not search by exact value. To
    hide the suggestion, set
    <code>__destination.bloomFilters</code> yourself. For no filters, set it to
    <code>[] as array&lt;str&gt;</code>.
  </p>
  <ul>
    <li>When Smeltr creates a table, it adds the filters that its first records name.</li>
    <li>
      To add a filter to a table that already exists, keep <code>evolveSchema</code> on. Smeltr then adds
      the filter when a record first names it.
    </li>
    <li>
      Files written before a table got a filter do not have it. If Smeltr maintains the table,
      <a href="#maintenance">compaction</a> adds it to each new file it writes.
    </li>
    <li>
      If several pipelines write to one table, the table gets the filters that any of them names.
    </li>
    <li>
      Smeltr never removes a filter. To stop writing one, set
      <code>write.parquet.bloom-filter-enabled.column.&lt;name&gt;</code> to <code>false</code> on the
      table. Smeltr keeps the value you set.
    </li>
    <li>
      Each filter takes up to 1 MiB in each row group of a file. To change the limit, set
      <code>write.parquet.bloom-filter-max-bytes</code> on the table.
    </li>
    <li>
      Each filter also uses up to that much of the worker's memory in each file it has open. With
      several filters and many partitions, Smeltr may close files early to free memory. The files
      are then smaller. To avoid that, name fewer columns or lower the limit.
    </li>
  </ul>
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
      Do not sort a table by a column that partitions it without a transform. For example, do not
      sort by <code>region</code> if the table is partitioned by <code>region</code>. Every row in a
      partition has the same value for that column, so sorting by it does not help a query engine
      skip files. You can sort by a column that partitions the table with a transform, such as
      <code>time</code>
      in <code>day(time)</code>, because its values can differ within a partition.
    </li>
    <li>
      Compaction leaves full-size files that are not in the current order as they are until more
      than 5% of their rows are deleted. If you change a sort order of two or more columns to
      another one of two or more, compaction also sorts the full-size files of each sorted file
      cluster that it merges. With one sort column, you can sort full-size files by rewriting them
      with your query engine.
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
      does this only if the table never had a sort order. It sets the destination's sort order when it
      opens the table, and a pipeline's when a record first names one.
    </li>
    <li>
      Smeltr never changes a sort order that a table already has. To change it, use your query
      engine. In Trino, set the table’s
      <a href="https://trino.io/docs/current/connector/iceberg.html#sorted-tables"
        ><code>sorted_by</code></a
      >
      property. Smeltr follows a new sort order without a restart.
    </li>
    <li>
      A table keeps the first sort order it gets, even if another pipeline or the destination names
      a different one.
    </li>
    <li>With one sort column, rows are sorted from low to high, with nulls first.</li>
  </ul>
  <h2 id="distinct-value-counts">Distinct-value counts</h2>
  <p>
    A distinct-value count estimates how many different values a column contains. For example, if
    <code>region</code> contains <code>east</code>, <code>west</code>, and <code>east</code>, it has
    two distinct values. With <code>countDistinctValues</code> on, Smeltr updates these counts as it commits
    rows. Query engines can use them to plan queries.
  </p>
  <p>
    If the table held rows before Smeltr began counting, recompute the table’s statistics once with
    your query engine. In Trino, run
    <a href="https://trino.io/docs/current/sql/analyze.html"><code>ANALYZE</code></a>. Smeltr logs a
    warning when a table needs this.
  </p>
  <ul>
    <li>
      Smeltr stores the counts in the table’s
      <a href="https://iceberg.apache.org/spec/#table-statistics">statistics</a>.
    </li>
    <li>
      Smeltr counts distinct values in up to 100 top-level columns, in table order. It skips
      structs, lists, maps, variants, geometries and geographies.
    </li>
    <li>Counts are estimates.</li>
    <li>
      If rows are deleted from the table, drop its statistics, then recompute them. In Trino, run
      <a href="https://trino.io/docs/current/connector/iceberg.html#drop-extended-stats"
        ><code>drop_extended_stats</code></a
      >, then <code>ANALYZE</code>. Until then, the counts include the deleted rows.
    </li>
    <li>If another tool adds rows without updating the statistics, recompute the statistics.</li>
    <li>
      If you roll the table back to an older snapshot, recompute the statistics. Only the current
      snapshot has counts.
    </li>
    <li>
      Each commit replaces the table’s statistics file. If Smeltr maintains the table,
      <a href="#maintenance">orphan removal</a> deletes the replaced file.
    </li>
  </ul>
  <h2 id="troubleshooting">Troubleshooting</h2>
  <h3 id="catalog-and-storage-access">Catalog and storage access</h3>
  <dl>
    <dt><strong>the catalog refused …</strong></dt>
    <dd>
      For 401 or 403, check the token, OAuth credentials and scope, or AWS credentials and signing
      name. Confirm the catalog permissions. For 404, check <code>catalog</code>,
      <code>warehouse</code> and the namespace, and that the catalog identity can read the table.
    </dd>
    <dt><strong>Access denied writing to storage</strong></dt>
    <dd>
      Check the <a href="#sign-in">storage permissions</a> for the identity Smeltr actually uses. An explicit
      S3 key or role takes precedence over catalog credentials.
    </dd>
    <dt>
      <strong>the catalog vended no single credential for both the table's data location …</strong>
    </dt>
    <dd>
      Configure the catalog to issue one credential covering both paths. For S3, you can also
      specify a key or role.
    </dd>
    <dt><strong>the catalog places the table's storage at …, plain HTTP off this host</strong></dt>
    <dd>Set <code>endpoint</code> to an HTTPS URL for the remote storage service.</dd>
    <dt><strong>AWS credentials sign only for a table in S3</strong></dt>
    <dd>
      Remove the AWS key or role for Google Cloud Storage or Azure. Use catalog or worker
      credentials.
    </dd>
  </dl>
  <h3>Table setup and schema</h3>
  <dl>
    <dt><strong>the table does not exist, and <code>auto-create</code> is off …</strong></dt>
    <dd>Create the table in the configured namespace or enable <code>autoCreate</code>.</dd>
    <dt>
      <strong>the routes writing here write different records, and a table has one schema</strong>
    </dt>
    <dd>Make all routes produce the same record type or create separate destinations.</dd>
    <dt><strong>the record has fields the table has no columns for: …</strong></dt>
    <dd>
      Add the missing columns, remove the fields from the route or enable <code>evolveSchema</code>.
    </dd>
    <dt><strong>… is … in the table, and the record writes … there as …</strong></dt>
    <dd>
      Match the field type to the existing column or rename the field to write it to a separate
      column.
    </dd>
    <dt><strong>the table's column … is required …</strong></dt>
    <dd>
      Add the missing field to your pipeline, make the column optional, or write to a separate
      table. If the table uses Iceberg format version 3, you can also set a write default for the
      omitted column.
    </dd>
    <dt><strong>the table's column … has the write default …, which is not of type …</strong></dt>
    <dd>Set a write default that matches the column type and Iceberg encoding.</dd>
    <dt><strong>it is of format version …, and versions 2 and 3 are written</strong></dt>
    <dd>
      Use format version 2 or 3. In Spark, upgrade version 1 without rewriting data files with <code
        >ALTER TABLE &lt;namespace&gt;.&lt;table&gt; SET TBLPROPERTIES ('format-version'='2')</code
      >.
    </dd>
    <dt><strong>it is encrypted, and an encrypted table is not written</strong></dt>
    <dd>Choose an unencrypted table.</dd>
    <dt>
      <strong
        >its partition field … is a transform of several columns, and only a transform of one column
        is written</strong
      >
    </dt>
    <dd>Use a table where each partition transform takes a single column.</dd>
    <dt><strong>another writer changed the table's partition spec</strong></dt>
    <dd>Smeltr reloads the partition scheme and rewrites the records automatically.</dd>
    <dt>
      <strong>the table's sort order cannot be applied, so its files are written unsorted</strong>
    </dt>
    <dd>
      The rows are written. To have new files sorted, give the table a sort order that Smeltr can
      apply. Each field of the order must sort by one column, directly or by a transform that <a
        href="#columns"><code>partitionBy</code></a
      > supports. The column cannot be a struct, list, map, variant, geometry or geography.
    </dd>
  </dl>
  <h3>Maintenance warnings</h3>
  <dl>
    <dt>
      <strong
        >the table's orphan files could not all be removed: the worker tries again in a day</strong
      >
    </dt>
    <dd>
      If the log says the metadata location is missing, check that the catalog returns
      <code>metadata-location</code> when it loads the table. Smeltr skips cleanup to protect the current
      metadata file. For access errors, check list and delete permissions on both the data and metadata
      paths.
    </dd>
    <dt><strong>the table's files could not all be compacted</strong></dt>
    <dd>
      The warning ends with an error. Find that error under <a href="#compaction-errors"
        >Compaction errors</a
      >.
    </dd>
    <dt>
      <strong
        >the table's old metadata files stay in storage, as it does not set
        write.metadata.delete-after-commit.enabled to true</strong
      >
    </dt>
    <dd>
      Set <code>write.metadata.delete-after-commit.enabled</code> to <code>true</code> on the table.
      If another tool manages cleanup, disable <code>maintainTable</code>.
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
  </dl>
  <h3 id="compaction-errors">Compaction errors</h3>
  <p>If more than one entry matches the error, use the first.</p>
  <dl>
    <dt><strong>Not enough memory</strong></dt>
    <dd>
      The error contains <code>bytes this worker can hold for it</code> or
      <code>this worker has no memory free</code>. Give the worker more memory. Merging sorted files
      needs memory for part of at least two of them at once. Until the worker has that much, Smeltr
      leaves those files as they are.
    </dd>
    <dt><strong>No permission in storage</strong></dt>
    <dd>
      The error contains <code>The operation lacked the necessary privileges</code> or
      <code>The operation lacked valid authentication credentials</code>. Allow the identity Smeltr
      uses to read and write the table’s data files. See <a href="#sign-in">storage permissions</a>.
    </dd>
    <dt><strong>The catalog does not answer</strong></dt>
    <dd>
      The error contains the catalog’s address and then <code>failed</code>. Check that the worker
      can reach the catalog. If the catalog was down and is back, you do not need to do anything.
      Smeltr tries again at its next check.
    </dd>
    <dt><strong>The catalog refuses a request</strong></dt>
    <dd>
      The error contains <code>the catalog refused</code>. Find the same error under
      <a href="#catalog-and-storage-access">Catalog and storage access</a>, and do what it says.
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
      The error contains <code>not Parquet</code>, <code>could not read … as Parquet</code>,
      <code>carries no field id</code>
      or <code>in a file and … in the table</code>. Rewrite the table’s data files as Parquet with
      your query engine. If your query engine cannot read the file either, restore the file in
      storage.
    </dd>
    <dt><strong>Smeltr cannot read a delete</strong></dt>
    <dd>
      The error contains <code>the delete file</code>, <code>the position delete file</code>,
      <code>the deletion vector</code>
      or <code>an equality delete names</code>. Compact the table with your query engine.
    </dd>
    <dt><strong>Other commits land first</strong></dt>
    <dd>
      The error contains <code>other writer commits interrupted the write</code>. If you see it now
      and then, you do not need to do anything. Smeltr tries again at its next check, and no rows
      are lost. If you keep seeing it, raise <code>fileIntervalSecs</code> on every Smeltr destination
      that writes to the table, or make the table’s other writers commit less often. New rows then take
      longer to appear in the table.
    </dd>
    <dt><strong>Another error</strong></dt>
    <dd>The error gives the cause. Check that your query engine can read the table.</dd>
  </dl>
  <h3>Distinct-value count warnings</h3>
  <dl>
    <dt>
      <strong
        >recompute the table's statistics with a query engine, in Trino with ANALYZE: the table may
        hold rows that its distinct-value counts do not include</strong
      >
    </dt>
    <dd>
      Recompute the table’s statistics with your query engine. Rows can be missing from the counts
      if they were added:
      <ul>
        <li>before Smeltr began counting</li>
        <li>while <code>countDistinctValues</code> was off</li>
        <li>by another tool that does not update the statistics</li>
      </ul>
    </dd>
    <dt>
      <strong
        >the commit's distinct-value counts could not be added to the table's: the commit goes on
        without them</strong
      >
    </dt>
    <dd>
      The rows are written. Check that the destination can read and write the table’s metadata path.
      Then recompute the table’s statistics, because the counts do not include that commit’s rows.
    </dd>
    <dt>
      <strong
        >recompute the table's statistics with a query engine, in Trino with ANALYZE: a statistics
        file is missing or damaged, so the distinct-value counts are too low</strong
      >
    </dt>
    <dd>
      Recompute the table’s statistics once with your query engine. The rows are written. Smeltr no
      longer uses the missing or damaged file.
    </dd>
    <dt>
      <strong
        >a statistics file of the table could not be read, so the distinct-value counts are too low
        until a later commit reads it</strong
      >
    </dt>
    <dd>
      If this warning repeats, check that the destination can read the table’s metadata path. The
      rows are written. Each commit tries to read the file again.
    </dd>
    <dt>
      <strong
        >if the table's statistics were recomputed at about the time of this warning, recompute them
        again: this commit may have removed them</strong
      >
    </dt>
    <dd>
      The rows are written. If the table’s statistics were recomputed at about the time of this
      warning, recompute them again. Smeltr’s commit may have removed them, and Smeltr could not
      restore them. Otherwise, you don’t need to do anything.
    </dd>
  </dl>
  <h2 id="settings">Settings</h2>

  <p>See also the <a href="/docs/destinations#settings">settings common to all destinations</a>.</p>
  <KindSettings group={DESTINATIONS} type="iceberg" />
  <h3>Storage region and endpoint</h3>
  <p>For S3, Smeltr uses the first available value in each list.</p>
  <ul>
    <li>
      <strong>Region</strong> — <code>region</code>, the catalog’s table region, the region in the
      catalog URL, the worker’s AWS region, then <code>us-east-1</code>.
    </li>
    <li>
      <strong>Endpoint</strong> — <code>endpoint</code>, the catalog’s table endpoint, the worker’s
      AWS endpoint (if no access key is configured), then the regional AWS endpoint.
    </li>
  </ul>
  <p>
    For Google Cloud Storage and Azure, Smeltr uses the provider’s default address unless you set <code
      >endpoint</code
    >.
  </p>
  <h2 id="fields-it-reads">Per-record overrides</h2>

  <p>
    Smeltr writes to the configured <code>table</code> unless the record specifies another table in
    the same namespace. A <a href="#bloom-filters">bloom filter</a> and a
    <a href="#sort-order">sort order</a> belong to the whole table, not only to the record that names
    them.
  </p>
  <FieldsTable names={kind(DESTINATIONS, 'iceberg').reads ?? []} />
  <h2 id="columns">Schema and partitions</h2>

  <p>
    Smeltr builds new tables from the route’s record type. Nested objects become structs and arrays
    become lists. <code>partitionBy</code> applies only when creating a table. Existing tables keep
    their partition scheme. Supported transforms are identity, <code>year</code>,
    <code>month</code>, <code>day</code>, <code>hour</code>, <code>bucket</code> and
    <code>truncate</code>.
  </p>
  <ul>
    <li>
      <strong>New fields.</strong> Smeltr adds missing fields, including nested fields, as optional
      columns before writing files. With <code>evolveSchema</code> off, missing columns prevent
      startup. If <code>otherKeys</code> is <code>each</code>, Smeltr also rejects rows with
      unexpected keys that lack columns.
    </li>
    <li>
      <strong>Omitted columns.</strong> Smeltr uses the column’s write default or null. This also applies
      to version 3 nanosecond timestamp, geometry, geography and variant columns.
    </li>
    <li>
      <strong>Required columns.</strong> Suppose the table requires <code>user_id</code>. If your
      pipeline includes that field but one record supplies <code>null</code>, Smeltr refuses that
      record. Other valid records can still be written.
    </li>
    <li>
      <strong>Incompatible columns.</strong> If your pipeline omits a required column and the column has
      no write default, the destination cannot start. Incompatible field types also prevent startup.
    </li>
  </ul>
  <p>
    By default, Smeltr retries <a href="/docs/delivery#refused">refused records</a> while the source
    waits. To send refused records to another destination for investigation or drop them, configure
    <strong>Exceptions</strong> on the Routes page.
  </p>
  <p>
    Iceberg <code>unknown</code> columns are always null and absent from data files. Smeltr skips
    fields that can only hold <code>null</code>, including lists and closed structs made up entirely
    of such fields.
  </p>
  <h3>How <a href="/docs/code-reference#types">record types</a> map to Iceberg</h3>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Record type</th><th scope="col">Iceberg type</th></tr></thead>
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
            ><code>variant</code> in a table of format version 3, JSON <code>string</code> in version
            2</td
          ></tr
        >
        <tr><th scope="row"><code>datetime</code></th><td><code>timestamptz</code></td></tr>
        <tr><th scope="row"><code>bytes</code></th><td><code>binary</code></td></tr>
        <tr><th scope="row"><code>array&lt;T&gt;</code></th><td><code>list</code></td></tr>
        <tr
          ><th scope="row"><code>{'{name: T, ...}'}</code></th><td
            ><code>struct</code>. By default, additional keys go in
            <code>rest</code>, a map of strings in a new table</td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <h2 id="how-it-works">Commits and retries</h2>

  <p>
    Smeltr acknowledges a batch only after the catalog commits its snapshot. Closing a Parquet file
    alone does not make the rows visible to queries.
  </p>
  <ul>
    <li>
      <strong>File size.</strong> Smeltr keeps one file open per partition across batches, up to 64
      files. It closes the least recently written file to open a 65th. Files also close at
      <code>maxObjectBytes</code>.
    </li>
    <li>
      <strong>Commit timing.</strong> Smeltr closes all files and commits when
      <code>fileIntervalSecs</code> elapses, buffered records approach the worker’s memory allocation
      for the destination, or the worker waits for all pending acknowledgements.
    </li>
    <li>
      <strong>Snapshot metadata.</strong> Smeltr writes manifests and a manifest list, merging small
      manifests according to <code>commit.manifest.*</code>. Version 3 snapshots use
      <code>next-row-id</code>
      for <a href="https://iceberg.apache.org/spec/#row-lineage">row lineage</a>.
    </li>
  </ul>
  <p>
    To see when Smeltr started a data file, decode the
    <a href="https://www.rfc-editor.org/rfc/rfc9562#name-uuid-version-7">UUIDv7</a> in its name. In
    <code>3f9a1c07-01a2b4e8-7940-7d42-a335-0e9f71bc2d48.parquet</code>, the UUIDv7 starts after the
    first dash. Files that compaction wrote together have the same UUIDv7, so they show the same
    time. The 8 characters before the first dash identify the worker that wrote the file. They are
    left out when <code>maintainTable</code> is off, so the name then starts with the UUIDv7.
  </p>
  <h3>When a commit fails</h3>
  <p>
    If another writer commits first, Smeltr waits a short random time, then commits again on the
    latest snapshot. After any other temporary failure, it waits longer before each new attempt.
    Smeltr keeps trying for up to <code>stallAfterSecs</code>. If the catalog response is lost,
    Smeltr checks the table for the commit before retrying.
  </p>
  <p>
    <strong>Duplicate rows are possible</strong> if Smeltr still cannot confirm a commit after
    <code>stallAfterSecs</code>. At that point it aborts open uploads and rewrites the batches. It
    deletes completed files unless the catalog may have committed them.
    <a href="#maintenance">Orphan removal</a> can later clear unreferenced files.
  </p>
  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/destinations/s3">Amazon S3 destination</a></li>
    <li><a href="/docs/destinations/gcs">Google Cloud Storage destination</a></li>
    <li><a href="/docs/destinations/azure-blob">Azure Blob Storage destination</a></li>
    <li><a href="/docs/delivery">Delivery</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
