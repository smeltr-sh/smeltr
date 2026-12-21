<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import { DESTINATIONS } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Create the table and the user' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'columns', title: 'Columns' },
    { id: 'how-it-works', title: 'Transactions and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
  const table = `CREATE TABLE web.access_log (
  occurred_at timestamptz NOT NULL,
  host text,
  status smallint,
  request jsonb,
  rest jsonb
);
GRANT USAGE ON SCHEMA web TO smeltr_writer;
GRANT INSERT ON web.access_log TO smeltr_writer;`;
</script>

<GuideLayout
  title="PostgreSQL destination"
  description="Smeltr writes each record as a row of a PostgreSQL table you create. Create the table, configure the destination and verify the first write."
  {sections}
>
  <h1>PostgreSQL</h1>
  <p class="lede">
    Smeltr writes each record as a row of a table you create, each field to the column of the same
    name. It never changes the table.
  </p>

  <h2 id="before-you-start">Create the table and the user</h2>
  <ol>
    <li>
      Create the table. Give it a column for each field of the record the routes write here. See
      <a href="#columns">Columns</a>.
    </li>
    <li>
      Create a user for smeltr. Grant it <code>INSERT</code> on the table, and
      <code>USAGE</code> on the table's schema. See PostgreSQL's
      <a href="https://www.postgresql.org/docs/current/sql-grant.html">GRANT</a>.
    </li>
    <li>
      Let the user connect from the workers' addresses in
      <a href="https://www.postgresql.org/docs/current/auth-pg-hba-conf.html">pg_hba.conf</a>.
    </li>
    <li>
      With <code>tls</code> <code>require</code>, the default, turn on the server's
      <a href="https://www.postgresql.org/docs/current/ssl-tcp.html">SSL</a>, with a certificate
      that names <code>host</code>.
    </li>
    <li>Put the password in a <a href="/docs/secrets">credential</a>.</li>
  </ol>
  <pre><code>{table}</code></pre>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>, then <strong>PostgreSQL</strong>. Set <code>table</code> to the
    table you created.
  </p>
  <p>Set <code>PG_PASSWORD</code> on each worker to the user's password.</p>
  <pre><code>{@html highlight(json(examples.postgresDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send a record with a value you can recognize.</li>
    <li>Query the table for the value.</li>
    <li>If the row is missing, check the worker's log for the record's refusal.</li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The record has fields the table has no columns for</strong></dt>
    <dd>
      Add a column for each field the message names, or remove the field in the pipeline. Every
      record is refused until then.
    </dd>
    <dt><strong>A column is of one type in the table, and the record writes another</strong></dt>
    <dd>
      Change the column's type, or the field's type in the pipeline. See <a href="#columns"
        >Columns</a
      >.
    </dd>
    <dt><strong>Permission denied</strong></dt>
    <dd>Grant the user <code>INSERT</code> on the table and <code>USAGE</code> on its schema.</dd>
    <dt><strong>Duplicate key refusals after a failure</strong></dt>
    <dd>
      A batch sent again can repeat rows that were already written. A unique column refuses the
      repeats. See <a href="#how-it-works">Transactions and retries</a>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="postgres" />

  <h2 id="columns">Columns</h2>
  <p>
    Each field is written to the column of the same name. A column with no field is left to its
    default, or null. Each column must be of a type that takes its field's
    <a href="/docs/code-reference#types">record type</a>:
  </p>
  <div class="table-scroll">
    <table>
      <thead><tr><th scope="col">Record type</th><th scope="col">PostgreSQL types</th></tr></thead>
      <tbody>
        <tr><th scope="row"><code>bool</code></th><td><code>boolean</code></td></tr>
        <tr
          ><th scope="row"><code>i64</code></th><td
            ><code>smallint</code>, <code>integer</code>, <code>bigint</code>, <code>oid</code></td
          ></tr
        >
        <tr
          ><th scope="row"><code>f64</code></th><td
            ><code>real</code>, <code>double precision</code></td
          ></tr
        >
        <tr
          ><th scope="row"><code>str</code></th><td
            ><code>text</code>, <code>varchar</code>, <code>char</code>, <code>numeric</code>,
            <code>uuid</code>, <code>inet</code>, <code>cidr</code>, an enum</td
          ></tr
        >
        <tr
          ><th scope="row"><code>datetime</code></th><td
            ><code>timestamptz</code>, <code>timestamp</code> in UTC, <code>date</code> as the day in
            UTC</td
          ></tr
        >
        <tr
          ><th scope="row"><code>duration</code></th><td
            ><code>time</code>, <code>interval</code></td
          ></tr
        >
        <tr><th scope="row"><code>bytes</code></th><td><code>bytea</code></td></tr>
        <tr
          ><th scope="row"><code>array&lt;T&gt;</code></th><td
            >An array of a type that takes <code>T</code>, <code>json</code>, <code>jsonb</code></td
          ></tr
        >
        <tr
          ><th scope="row"><code>{'{name: T, ...}'}</code>, <code>variant</code></th><td
            ><code>json</code>, <code>jsonb</code></td
          ></tr
        >
        <tr
          ><th scope="row">The other keys</th><td
            ><code>text</code>, <code>varchar</code>, <code>char</code>, <code>json</code>,
            <code>jsonb</code></td
          ></tr
        >
      </tbody>
    </table>
  </div>
  <p>A domain takes what its base type takes.</p>
  <p>
    A value its column cannot hold refuses its record alone: a number past a
    <code>smallint</code>, a string that is no <code>uuid</code>, a null in a
    <code>NOT NULL</code> column. So does a value the table's constraints refuse.
  </p>

  <h2 id="how-it-works">Transactions and retries</h2>
  <p>
    Each batch is written in one transaction. The rows the table refuses are refused alone, and the
    rest are committed together.
  </p>
  <p>
    A batch that fails is sent again, so a row can be written twice. To keep one copy, give the table
    a unique column the record fills, such as an event id. The table then refuses the second copy as
    a duplicate key.
  </p>
  <p>
    If a column the destination writes is dropped or changes type, the destination reads the table
    again and sends the batch again, checked against the new columns.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/postgres">PostgreSQL source</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
    <li><a href="/docs/secrets">Secrets & credentials</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
