<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import CodeExample from '#lib/components/CodeExample.svelte';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import examplesText from '#lib/code-steps-examples.json?raw';
  import { parse } from '#lib/json-text.ts';
  // The example is run against the engine by `tests/website-reference-tests.rs`.
  const blocks = parse(examplesText).blocks;
  const sections = [
    { id: 'how-it-works', title: 'How it works' },
    { id: 'index', title: 'Prepare the search index' },
    { id: 'pipeline', title: 'Write the search pipeline' },
    { id: 'route', title: 'Send both copies' },
    { id: 'search', title: 'Search' },
    { id: 'limits', title: 'Limits' },
    { id: 'see-also', title: 'See also' },
  ];
  const template = JSON.stringify(
    {
      index_patterns: ['search-*'],
      template: {
        mappings: {
          properties: {
            value: { type: 'keyword' },
            table: { type: 'keyword' },
            day: { type: 'date' },
          },
        },
      },
    },
    null,
    2,
  );
</script>

<GuideLayout
  title="Find a value in every table"
  description="Build a small Elasticsearch index that says which tables and days hold an IP address, a user or a hash, so a search does not read every table."
  {sections}
>
  <h1>Find a value in every table</h1>
  <p class="lede">
    Send the values people search for, such as IP addresses, to a small search index. The index says
    which tables and days hold a value, so a search reads only those.
  </p>

  <h2 id="how-it-works">How it works</h2>
  <p>
    This guide keeps full records in <a href="/docs/destinations/iceberg">Apache Iceberg</a> tables
    and the search index in <a href="/docs/destinations/elasticsearch">Elasticsearch</a>. Each
    source has two routes:
  </p>
  <ul>
    <li>The first route sends full records to a table.</li>
    <li>
      The second route sends the search index one small document for each value: the value, the
      table and the day.
    </li>
  </ul>
  <p>
    The index keeps one document for each value, table and day, however many records hold the value.
  </p>

  <h2 id="index">Prepare the search index</h2>
  <p>
    Create the index template before you send any records. It makes <code>value</code> a
    <code>keyword</code>, which matches whole values.
  </p>
  <pre><code>{@html highlight(template)}</code></pre>
  <p>
    The pipeline below writes one index per day. To limit how long you can search, delete the older
    indexes, for example with
    <a href="https://www.elastic.co/docs/manage-data/lifecycle/index-lifecycle-management"
      >index lifecycle management</a
    >.
  </p>

  <h2 id="pipeline">Write the search pipeline</h2>
  <p>
    Create a pipeline with a JSON parser that declares <code>time</code> and <code>message</code> as
    <code>str</code>. Then add this <a href="/docs/steps/code">Code step</a>:
  </p>
  <CodeExample {...blocks.searchValues} />
  <ul>
    <li>
      <strong>Find the values.</strong> The code splits the message twice, because an IPv6 address
      contains colons and an IPv4 address can have a port after one. <code>isIp</code> keeps the pieces
      that are addresses.
    </li>
    <li>
      <strong>Use one spelling.</strong> <code>ipNormalize</code> writes each address one way, so one
      search finds every spelling of it.
    </li>
    <li>
      <strong>Keep one document.</strong> <code>__destination.id</code> is the same each time a
      value appears in a table on a day. With the <code>create</code> action, Elasticsearch keeps the
      first document.
    </li>
    <li>
      <strong>Match the table's days.</strong> Take <code>day</code> from the field the table is partitioned
      by, so the day in the index is the day to read in the table.
    </li>
  </ul>
  <p>
    A message with no address sends nothing. In each source's pipeline, set <code>table</code> to the
    table that source's records go to.
  </p>

  <h2 id="route">Send both copies</h2>
  <ol>
    <li>
      Add a route from the source to its usual pipeline, delivering to the Iceberg destination.
    </li>
    <li>
      Add a second route from the same source to the search pipeline, delivering to the
      Elasticsearch destination. <a href="/docs/routing/records#matches">Both routes run</a>.
    </li>
    <li>Preview the search pipeline on a sample, then deploy.</li>
  </ol>
  <p>
    The index covers records that arrive after you deploy. To search older records, load their
    values into the index from the tables.
  </p>

  <h2 id="search">Search</h2>
  <ol>
    <li>
      Search the index for the value. To find part of a value, use a
      <a
        href="https://www.elastic.co/docs/reference/query-languages/query-dsl/query-dsl-wildcard-query"
        >wildcard query</a
      >. The result lists tables and days.
    </li>
    <li>Query each table in the result for the value, on the days listed.</li>
  </ol>
  <p>
    A query engine that reads both systems can run both steps. Trino has connectors for
    <a href="https://trino.io/docs/current/connector/elasticsearch.html">Elasticsearch</a> and
    <a href="https://trino.io/docs/current/connector/iceberg.html">Iceberg</a>.
  </p>

  <h2 id="limits">Limits</h2>
  <ul>
    <li>
      <strong>Index only values people search for.</strong> Good choices repeat often: addresses, hostnames,
      users and file hashes. Values that are nearly always new, such as session IDs, make the index grow
      almost as fast as the tables.
    </li>
    <li>
      <strong>Expect a short delay.</strong> A value can appear in the index before its record is in
      the table, because the Iceberg destination commits
      <a href="/docs/destinations/iceberg#how-it-works">every five minutes by default</a>.
    </li>
  </ul>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations/iceberg">Apache Iceberg destination</a></li>
    <li><a href="/docs/destinations/elasticsearch">Elasticsearch destination</a></li>
    <li><a href="/docs/steps/unroll">Unroll step</a></li>
    <li><a href="/docs/routing/records">Routing records</a></li>
  </ul>
</GuideLayout>
