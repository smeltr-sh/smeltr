<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import StartAndStop from '#lib/components/StartAndStop.svelte';
  import { SOURCES, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the topic and consumer group' },
    { id: 'example', title: 'Configure the source' },
    { id: 'verify', title: 'Verify delivery' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-gives', title: 'Source fields' },
    { id: 'start-and-stop', title: 'Choose the read range' },
    { id: 'how-it-works', title: 'Offsets and commits' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Kafka source"
  description="Smeltr reads Kafka topics continuously or over a range you specify. Configure the source and verify delivery."
  {sections}
>
  <h1>Kafka</h1>
  <p class="lede">
    Smeltr reads Kafka topics continuously or over a range you specify. Choose the consumer group
    carefully because it determines which workers share records and offsets.
  </p>
  <p>
    Workers in the same consumer group share the records. Different groups read the same stream
    independently.
  </p>

  <h2 id="before-you-start">Prepare the topic and consumer group</h2>
  <ul>
    <li>Create the input topic.</li>
    <li>
      Leave the group ID blank to use <code>smeltr.&lt;worker group&gt;</code>. Each worker group
      then reads the full stream and balances work among its own workers. Specify a group ID if this
      source needs independent offsets. Smeltr rejects two sources that share a topic, consumer
      group and brokers.
    </li>
    <li>
      Allow workers to reach the initial broker addresses you enter and every broker address Kafka
      returns when they connect.
    </li>
    <li>Give the Kafka account permission to read the topics and use the consumer group.</li>
    <li>
      For an authenticated broker, configure <a href="/docs/secrets#kafka">Kafka security</a>. For a
      private CA or a client certificate, fill in the
      <a href="/docs/certificates#connectors">TLS settings</a>.
    </li>
  </ul>

  <h2 id="example">Configure the source</h2>
  <p>
    In <a href="/docs/sources#create">Build → Routes</a>, choose <strong>+ Add source</strong>.
    Enter the bootstrap addresses and input topics. Check the starting position before deploying,
    especially if the topic contains a backlog.
  </p>
  <p>
    This example reads UTF-8 records from a plaintext test broker. Replace <code
      >localhost:9092</code
    >
    with an address reachable from each worker. On a worker, <code>localhost</code> points to that worker
    itself.
  </p>
  <pre><code>{@html highlight(json(examples.kafkaSource))}</code></pre>
  <ProductScreenshot
    source="kafka-source-form"
    height={2600}
    crop={{ x: 608, y: 348, width: 1664, height: 1904 }}
    alt="The Kafka form in the add source dialog: id events-in, broker localhost:9092, topic smeltr-events-in."
    caption="The same source in the add source dialog."
  />

  <h2 id="verify">Verify delivery</h2>
  <ol>
    <li>Produce a record with a unique value to the input topic.</li>
    <li>
      Find that value at the destination. See the <a href="/docs/first-pipeline#verify"
        >Kafka test commands</a
      >.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Kafka connects, then times out</strong></dt>
    <dd>
      Check the brokers' advertised addresses from the worker host, plus DNS, firewall rules and TLS
      names.
    </dd>
    <dt><strong>Authentication or authorization fails</strong></dt>
    <dd>
      Check the security protocol, mechanism, secret availability, and topic and group permissions.
      See <a href="/docs/secrets#kafka">Kafka security</a>.
    </dd>
    <dt><strong>Old records do not replay</strong></dt>
    <dd>
      Check the group's saved positions and the topic's retention. To read old records again, <a
        href="#move">move</a
      > the source.
    </dd>
    <dt><strong>Slower than the network allows</strong></dt>
    <dd>
      We recommend setting the brokers' <a
        href="https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_socket.send.buffer.bytes"
        ><code>socket.send.buffer.bytes</code></a
      >
      to <code>-1</code>, so that Linux tunes the buffer itself, up to its
      <a href="https://docs.kernel.org/networking/ip-sysctl.html#tcp-variables"
        ><code>tcp_wmem</code></a
      >.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>See also the settings <a href="/docs/sources#settings">common to all sources</a>.</p>
  <KindSettings group={SOURCES} type="kafka" />

  <h2 id="fields-it-gives">Source fields</h2>
  <FieldsTable names={kind(SOURCES, 'kafka').fields ?? []} />

  <h2 id="start-and-stop">Choose the read range</h2>
  <StartAndStop topic="topic" topics="topics" record="record" />

  <h2 id="how-it-works">Offsets and commits</h2>
  <p>
    Smeltr commits consumer offsets. Leave auto-commit and other settings that Smeltr manages out of
    the extra Kafka properties. Smeltr rejects conflicting settings.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/sources">Sources</a></li>
    <li><a href="/docs/destinations/kafka">Kafka destination</a></li>
    <li><a href="/docs/secrets#kafka">Kafka security</a></li>
    <li><a href="/docs/delivery#recovery">Recover and replay</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
