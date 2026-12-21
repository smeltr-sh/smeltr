<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the output topic' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Kafka destination"
  description="Smeltr publishes each record to a Kafka topic. Configure the destination and verify the first write."
  {sections}
>
  <h1>Kafka</h1>
  <p class="lede">
    Smeltr publishes each record to a Kafka topic. Use a separate output topic if your route also
    reads from Kafka to avoid feeding records back into the same route.
  </p>
  <p>
    Smeltr manages the Kafka producer and protects against duplicate writes caused by producer
    retries.
  </p>

  <h2 id="before-you-start">Prepare the output topic</h2>
  <ul>
    <li>Create the output topic.</li>
    <li>Allow workers to reach every broker address Kafka advertises.</li>
    <li>Give the Kafka account permission to write to the topic.</li>
    <li>
      For an authenticated broker, configure <a href="/docs/secrets#kafka">Kafka security</a>. For a
      private CA or a client certificate, fill in the
      <a href="/docs/certificates#connectors">TLS settings</a>.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Enter the bootstrap addresses in <code>brokers</code> and
    set <code>defaultTopic</code> to the output topic. Match the broker’s authentication and TLS settings.
  </p>
  <p>
    This example uses a plaintext test broker. Replace the address with one the workers can reach.
  </p>
  <pre><code>{@html highlight(json(examples.kafkaDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send a record with a unique value through the route.</li>
    <li>
      Consume the output topic and check the record’s value and fields. See the <a
        href="/docs/first-pipeline#verify">Kafka test commands</a
      >.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Timeout or authorization error</strong></dt>
    <dd>
      Check advertised addresses, that the topic exists, write permissions and <a
        href="/docs/secrets#kafka">Kafka security</a
      >.
    </dd>
    <dt><strong>Slower than the network allows</strong></dt>
    <dd>
      We recommend setting the brokers' <a
        href="https://kafka.apache.org/44/configuration/broker-configs/#brokerconfigs_socket.receive.buffer.bytes"
        ><code>socket.receive.buffer.bytes</code></a
      >
      to <code>-1</code>, so that Linux tunes the buffer itself, up to its
      <a href="https://docs.kernel.org/networking/ip-sysctl.html#tcp-variables"
        ><code>tcp_rmem</code></a
      >.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="kafka" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <FieldsTable names={kind(DESTINATIONS, 'kafka').reads ?? []} />

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/kafka">Kafka source</a></li>
    <li><a href="/docs/secrets#kafka">Kafka security</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
