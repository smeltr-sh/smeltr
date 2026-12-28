<!--
  An SQL source's page. The PostgreSQL and MySQL pages share the engine, so they share every section but what one
  database does its own way: what to set up, its column types, its own problems and links.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from './GuideLayout.svelte';
  import KindSettings from './KindSettings.svelte';
  import FieldsTable from './FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';

  let {
    type,
    name,
    title,
    description,
    example,
    statement,
    clock,
    lede,
    exampleNote,
    screenshot,
    beforeYouStart,
    types,
    troubleshooting,
    seeAlso,
  }: {
    /** The bundle type. */
    type: string;
    /** The database, as a reader names it. */
    name: string;
    title: string;
    description: string;
    example: unknown;
    /** What the example runs on a poll after its first row is sent. */
    statement: string;
    /** The database's clock, as the statement spells it. */
    clock: string;
    lede: Snippet;
    exampleNote: Snippet;
    screenshot?: Snippet;
    beforeYouStart: Snippet;
    types: Snippet;
    troubleshooting: Snippet;
    seeAlso: Snippet;
  } = $props();

  const sections = [
    { id: 'before-you-start', title: 'Prepare database access' },
    { id: 'modes', title: 'Choose a polling mode' },
    { id: 'example', title: 'Configure the query' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'types', title: 'Column types' },
    { id: 'start-and-stop', title: 'Choose the starting row' },
    { id: 'how-it-works', title: 'Polling and checkpoints' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout {title} {description} {sections}>
  {@render lede()}

  <h2 id="before-you-start">Prepare database access</h2>
  {@render beforeYouStart()}

  <h2 id="modes">Choose a polling mode</h2>
  <p>
    Choose <code>mode</code> based on how the table changes. The form suggests a mode after you run the
    query and lists the least expensive options first.
  </p>
  <dl>
    <dt><strong>Incrementing</strong></dt>
    <dd>
      Use this for append-only data. Set <code>position</code> to a field that increases as rows
      arrive, such as a sequential ID. Smeltr reads rows in that order and resumes after the last
      value it sent. A row that appears later with a smaller value can be skipped. See
      <a href="#skipped-rows">Prevent skipped rows</a>.
    </dd>
    <dt><strong>Updated at</strong></dt>
    <dd>
      Sends each row when it is added and again each time it changes. <code>position</code> starts with
      a datetime that every insert and every update sets. A deleted row sends nothing.
    </dd>
    <dt><strong>Comparing</strong></dt>
    <dd>
      Sends each row whose <code>key</code> is new, or whose fields changed since the last poll. Each
      poll reads the whole result, up to 1,000,000 rows, and the leader keeps a hash of each row. Use
      it for a table with no column that grows, such as a list of accounts. A deleted row sends nothing;
      a row whose key comes back is sent again.
    </dd>
    <dt><strong>Every poll</strong></dt>
    <dd>
      Sends the whole result on every poll, and remembers nothing. Use it for a small table read as
      a whole, such as current settings.
    </dd>
  </dl>
  <h3 id="skipped-rows">Prevent skipped rows</h3>
  <p>
    Set <code>settleSecs</code> longer than your longest transaction that writes these rows. The source
    waits this long for transactions to commit before it reads their rows. The default is 30 seconds.
    A longer wait delays every row.
  </p>
  <p>The source can still skip:</p>
  <ul>
    <li>A row whose transaction commits after the wait.</li>
    <li>
      A row inserted late with an ID lower than ones already read, such as an ID from a sequence's
      cache.
    </li>
    <li>
      With an integer <code>position</code> and <code>start</code> set to <code>now</code>, a row
      that is not yet committed when the source starts, if its ID is lower than the highest
      committed ID.
    </li>
  </ul>
  <p>
    If several rows can share a timestamp, add a unique ID as the next field in <code>position</code
    >. This lets Smeltr resume within a group of rows that share a timestamp.
  </p>
  <p>
    Without a tie-breaker, Smeltr defers rows tied at the end of a full batch and reads up to twice <code
      >batch</code
    > on the next poll. If more rows share that value, Smeltr skips the excess and logs a warning.
  </p>
  <p>
    <code>:last.&lt;field&gt;</code> in the query is the value that field held in the last row sent,
    and <code>NULL</code> before the first. Use it to filter where the statement's own test cannot
    reach, such as inside a <code>GROUP BY</code>. Keep rows with the last value (<code>&gt;=</code
    >, not <code>&gt;</code>), because rows sharing it may not all have been sent.
  </p>

  <h2 id="example">Configure the query</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong> and
    select {name}. Enter the connection details and query. Choose <strong>Run</strong> to inspect the
    result before you select a polling mode.
  </p>
  {@render exampleNote()}
  <pre><code>{@html highlight(json(example))}</code></pre>
  {@render screenshot?.()}

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      In the form, choose <strong>Run</strong>. It shows the first rows the query returns, the
      record the pipeline sees for the first, and, once you choose a position, whether a poll reads
      through an index.
    </li>
    <li>
      Once the source is deployed, add a row the query returns. It reaches the destination within
      <code>pollIntervalSecs</code>, plus <code>settleSecs</code> in Incrementing and Updated at. If
      <code>pollIntervalSecs</code> is shorter than <code>settleSecs</code>, a row read by an
      integer position can take up to twice <code>settleSecs</code>. On the Routes page, the
      <strong>worker</strong> column names the worker the source is assigned to.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <p>
    The form shows what the {name} server answered to <strong>Run</strong>, and the worker log shows
    it for a poll.
  </p>
  <dl>
    {@render troubleshooting()}
    <dt><strong>The result has no column <code>x</code>, which the record declares</strong></dt>
    <dd>
      An entry of <code>fields</code> names a column the query does not return. Rename the entry, or
      give the column that name with <code>AS</code> in the query.
    </dd>
    <dt><strong>The result has two columns named <code>x</code></strong></dt>
    <dd>Give one of them another name with <code>AS</code> in the query.</dd>
    <dt><strong>Each poll scans all of a table</strong></dt>
    <dd>
      The database reads the whole table on each poll to find the new rows. Index the first field of
      <code>position</code>, or filter inside the query with <code>:last.&lt;field&gt;</code>.
    </dd>
    <dt><strong>More rows share one position value than twice the batch</strong></dt>
    <dd>
      Add a field to <code>position</code> that tells those rows apart, such as an id. If you set
      <code>batch</code> below 100,000, you can raise it instead.
    </dd>
    <dt><strong>Two rows have the key …</strong></dt>
    <dd>
      In Comparing, <code>key</code> must be unique in the result. Add fields to <code>key</code> until
      it is.
    </dd>
    <dt><strong>Every poll reads at most … rows</strong></dt>
    <dd>
      In Every poll, the result holds more rows than <code>batch</code>. If you set
      <code>batch</code> below 100,000, raise it. Otherwise, choose another mode.
    </dd>
    <dt><strong>This poll's result is too large</strong></dt>
    <dd>
      One poll returned more data than the worker has memory for. Give the worker more memory, or
      make each poll smaller:
      <ul>
        <li>
          <strong>Incrementing or Updated at</strong>: make sure the last field in
          <code>position</code>
          is a unique id, then lower <code>batch</code>. Without a unique id, the source can skip
          rows.
        </li>
        <li>
          <strong>Comparing or Every poll</strong>: change the query to return fewer rows or fewer
          columns.
        </li>
      </ul>
    </dd>
    <dt><strong>The position's first column is of a type smeltr reads only as text</strong></dt>
    <dd>
      Cast the column in the query to a type in the table under
      <a href="#types">Column types</a>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    The add source dialog asks for the connection first, then the query. Its
    <strong>Run</strong> button runs the query on a worker of the group and shows the rows it read,
    so you choose the mode and the fields from the real result. The source also takes the settings
    <a href="/docs/sources#settings">common to all sources</a>.
  </p>
  <KindSettings group={SOURCES} {type} />

  <h2 id="fields-it-gives">Source fields</h2>
  <p>
    Each record is one row. It holds a field for each entry of <code>fields</code>, read from the
    result column of the same name and held as the type the entry declares. A column no entry names
    is not read.
  </p>
  <FieldsTable names={kind(SOURCES, type).fields ?? []} />

  <h2 id="types">Column types</h2>
  {@render types()}

  <h2 id="start-and-stop">Choose the starting row</h2>
  <p>
    A source in Incrementing or Updated at with no progress begins where <code>start</code> says:
  </p>
  <ul>
    <li>
      <code>now</code>, the default: at the largest position the query returns on its first poll. It
      sends the rows that hold that value, then the rows added after them.
    </li>
    <li><code>beginning</code>: every row the query returns.</li>
    <li><code>from</code>: the rows whose position is at or past <code>startFrom</code>.</li>
  </ul>
  <p>
    Comparing sends every row on its first poll. After that, the leader keeps how far every
    destination has taken, and a restarted worker, or another worker that takes the source over,
    resumes there. It may send a row twice and never skips one. Changing the connection's host, port
    or database, the query, the mode, or the fields of <code>position</code> or <code>key</code>
    starts the source afresh from <code>start</code>. The other settings keep its progress. The
    source keeps reading until you remove it.
  </p>

  <h2 id="how-it-works">Polling and checkpoints</h2>
  <p>
    One worker of the group is assigned the source. Each poll runs your query inside a statement of
    Smeltr's own, which adds the position test, the order and the batch limit. After the example's
    first row, each of its polls runs:
  </p>
  <pre><code>{statement}</code></pre>
  <p>
    The form shows the exact statement for your settings under <strong
      >what smeltr runs instead</strong
    >. The query is one <code>SELECT</code> or <code>WITH</code>, with no <code>ORDER BY</code>,
    <code>LIMIT</code> or placeholders of its own. The source runs the statement in a read-only transaction,
    with the session's time zone set to UTC, and reads a time without a zone as UTC.
  </p>
  <p>
    For an integer position, each poll first finds the highest new value. It waits
    <code>settleSecs</code>, then runs the statement above to read up to that value. For a datetime
    position, the statement reads rows at least <code>settleSecs</code> behind <code>{clock}</code>,
    the database's own clock.
  </p>
  <p>
    A poll that fills <code>batch</code> reads the next at once. Otherwise the next poll starts
    <code>pollIntervalSecs</code> after this one. When <strong>Run</strong> checks a poll's plan and
    finds that each poll would read a whole table of more than about 100,000 rows, the form warns.
    Index the first field of <code>position</code>, or filter inside the query with
    <code>:last.&lt;field&gt;</code>.
  </p>
  <p>
    In Incrementing and Updated at, the source sends rows while the database is still returning
    them. If the destination falls behind, the source waits for room, for at most 10 seconds in
    total during one statement. After that, it stops the statement. A slow destination therefore
    cannot keep a transaction open for long. Once it has room, the source continues after the last
    row it sent.
  </p>
  <p>
    In Comparing and Every poll, the source reads a poll's whole result before it sends any of it.
    The worker's memory limits how large that result can be.
  </p>
  <p>
    In every mode, the source has the database stop a statement after 290 seconds, or sooner if the
    database's own limit is shorter, and drops a connection that has not answered in 300. After a
    failure, the source asks again after one second, then waits twice as long each time, up to five
    minutes. It opens a new connection after one breaks.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/secrets">Credentials</a></li>
    {@render seeAlso()}
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
