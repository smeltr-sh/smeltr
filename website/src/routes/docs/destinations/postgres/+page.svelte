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
    Smeltr inserts one row per record. It matches fields to columns by name. You create the table
    and manage its schema.
  </p>

  <h2 id="before-you-start">Create the table and the user</h2>
  <ol>
    <li>
      Create the table. Give it a column for each field of the record the routes write here. See
      <a href="#columns">Columns</a>.
    </li>
    <li>
      Create a user for Smeltr. Grant it <code>INSERT</code> on the table, and
      <code>USAGE</code> on the table's schema. See PostgreSQL's
      <a href="https://www.postgresql.org/docs/current/sql-grant.html">GRANT</a>.
    </li>
    <li>
      Let the user connect from the workers' addresses in
      <a href="https://www.postgresql.org/docs/current/auth-pg-hba-conf.html">pg_hba.conf</a>.
    </li>
    <li>
      <code>tls</code> defaults to <code>require</code>. Turn on the server's
      <a href="https://www.postgresql.org/docs/current/ssl-tcp.html">SSL</a>, with a certificate
      that names <code>host</code>.
    </li>
    <li>Put the password in a <a href="/docs/secrets">credential</a>.</li>
  </ol>
  <p>
    This example assumes you've created the <code>web</code> schema and the
    <code>smeltr_writer</code> user in the <code>logs</code> database. The <code>rest</code> column
    stores extra keys from the input object by default. To discard those keys instead, set
    <code>otherKeys</code> to <code>drop</code>.
  </p>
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
    <li>
      Send a record through the route with a valid <code>occurred_at</code> timestamp and
      <code>host</code> set to <code>smeltr-test-01</code>.
    </li>
    <li>
      In the <code>logs</code> database, run
      <code>SELECT * FROM web.access_log WHERE host = 'smeltr-test-01';</code> using an account with read
      access.
    </li>
    <li>If the row is missing, check the worker's log for the record's refusal.</li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>The record has fields the table has no columns for</strong></dt>
    <dd>
      Add a column for each field the refusal names, or remove the field in the pipeline. Smeltr
      refuses all records until the fields match the table. After you add the missing columns,
      Smeltr checks the table again on the next batch. You don't need to restart the worker. Send a
      new test record and check that it appears in the table.
    </dd>
    <dt><strong>A field's type does not fit its column</strong></dt>
    <dd>
      Change the column's type, or the field's type in the pipeline. See <a href="#columns"
        >Columns</a
      >.
    </dd>
    <dt><strong>A required column has no field</strong></dt>
    <dd>Add the field in the pipeline, or give the column a default.</dd>
    <dt><strong>PostgreSQL says the relation does not exist</strong></dt>
    <dd>
      Smeltr refuses every record if it can't find the table. Check that <code>database</code>
      points to the database where you created it and that <code>table</code> includes the schema,
      for example <code>web.access_log</code>. If the table is missing, create it before sending
      another test record.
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
    Each field is written to the column of the same name. You can omit identity columns and let
    PostgreSQL assign their values. For generated columns, PostgreSQL calculates the value itself.
    If your pipeline outputs a field with the same name as a generated column, Smeltr refuses every
    record. Remove that field from the pipeline before sending another test record. For other
    columns, a missing field uses the column default, or NULL if there's no default. If a required
    column has no default and your pipeline omits the field, Smeltr refuses every record. If the
    field exists but one record supplies NULL, only that record is refused. Each column must be of a
    type that takes its field's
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
  <p>Smeltr refuses a record alone when one of its values cannot go in its column. For example:</p>
  <ul>
    <li>a number too large for a <code>smallint</code> column;</li>
    <li>a string that is no <code>uuid</code>, for a <code>uuid</code> column;</li>
    <li>a null, for a <code>NOT NULL</code> column;</li>
    <li>a value one of the table's constraints refuses.</li>
  </ul>

  <h2 id="how-it-works">Transactions and retries</h2>
  <p>
    Each batch is written in one transaction. The rows the table refuses are refused alone, and the
    rest are committed together.
  </p>
  <p>
    A batch that fails is sent again, so a row can be written twice. To keep one copy, give the
    table a unique column the record fills, such as an event id. The table then refuses the second
    copy as a duplicate key.
  </p>
  <p>
    If a column Smeltr writes is dropped or changes type, Smeltr reads the table again and sends the
    batch again, checked against the new columns.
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
