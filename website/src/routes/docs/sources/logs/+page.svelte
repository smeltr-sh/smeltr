<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'example', title: 'Choose a log level' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'how-it-works', title: 'Worker log verbosity' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Smeltr logs source"
  description="Smeltr collects logs locally on each worker. Configure the source and verify delivery."
  {sections}
>
  <h1>Smeltr logs</h1>
  <p class="lede">
    Smeltr collects logs locally on each worker. No credentials are required. The worker’s logging
    configuration determines which messages are available to the source.
  </p>

  <h2 id="example">Choose a log level</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>. Set
    <code>minLevel</code> to the least severe messages you want to forward. For debug logs, also enable
    debug logging for the relevant worker component.
  </p>
  <p>This example forwards messages at <code>info</code> and above.</p>
  <pre><code>{@html highlight(json(examples.logsSource))}</code></pre>
  <ProductScreenshot
    source="logs-source-form"
    height={2000}
    crop={{ x: 608, y: 756, width: 1664, height: 488 }}
    alt="The smeltr logs form in the add source dialog: id worker-logs, min level info."
    caption="The same source in the add source dialog, as it is added."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>
      Find a new worker log entry at or above <code>minLevel</code>. A quiet worker may have no new
      messages.
    </li>
    <li>
      Match the timestamp and message at the destination. If debug entries are missing, check both
      the worker’s log verbosity and the source threshold.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <p>
    If the worker logs a message but the destination never receives it, compare its severity with <code
      >minLevel</code
    >. If the worker itself has no matching entry, check
    <a href="/docs/operations#logs">worker log verbosity</a>.
  </p>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="logs" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 'logs').fields ?? []} />

  <h2 id="how-it-works">Worker log verbosity</h2>
  <p>
    The source reads only the log lines its worker keeps. To read debug log lines, also give their
    class, their class and type, or their service an override at debug. See
    <a href="/docs/operations#logs">Change log verbosity</a>.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/sources/metrics">Smeltr metrics source</a></li>
    <li><a href="/docs/logs-metrics">Logs &amp; metrics</a></li>
    <li><a href="/docs/operations#logs">Change log verbosity</a></li>
  </ul>
</GuideLayout>
