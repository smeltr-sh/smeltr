<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import EntraSignIn from '#lib/components/EntraSignIn.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import FieldsTable from '#lib/components/FieldsTable.svelte';
  import { DESTINATIONS, kind } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Grant send access' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'fields-it-reads', title: 'Per-record overrides' },
    { id: 'how-it-works', title: 'Publishing and delivery' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Azure Event Hubs destination"
  description="Smeltr publishes records to Azure Event Hubs through the namespace’s Kafka endpoint. Configure the destination and verify the first write."
  {sections}
>
  <h1>Azure Event Hubs</h1>
  <p class="lede">
    Smeltr publishes records to Azure Event Hubs through the namespace’s Kafka endpoint. Workers
    need network access to port 9093 and permission to send events.
  </p>

  <h2 id="before-you-start">Grant send access</h2>
  <ul>
    <li>
      Use a namespace with a
      <a href="https://learn.microsoft.com/azure/event-hubs/azure-event-hubs-apache-kafka-overview"
        >Kafka endpoint</a
      >. Microsoft
      <a href="https://learn.microsoft.com/azure/event-hubs/event-hubs-create"
        >recommends the Standard tier</a
      > for Kafka.
    </li>
    <li>Create every event hub that the route can select.</li>
    <li>
      <EntraSignIn who="destination">
        <li>
          a connection string: copy one from a
          <a href="https://learn.microsoft.com/azure/event-hubs/event-hubs-get-connection-string"
            >shared access policy</a
          >
          on the namespace with the Send right, and put it in a
          <a href="/docs/secrets">credential</a>. Use a namespace connection string. Exclude strings
          that contain
          <code>EntityPath=</code>.
        </li>
      </EntraSignIn>
      Give a service principal or identity the
      <a href="https://learn.microsoft.com/azure/event-hubs/authorize-access-azure-active-directory"
        >Azure Event Hubs Data Sender</a
      >
      role on the namespace.
    </li>
    <li>
      Allow workers to reach the namespace on port 9093, such as
      <code>acme-logs.servicebus.windows.net:9093</code>.
    </li>
    <li>
      Set <code>compression</code> to <code>gzip</code> only on a namespace that takes it. See
      Microsoft's
      <a href="https://learn.microsoft.com/azure/event-hubs/apache-kafka-configurations"
        >Kafka client settings for Event Hubs</a
      >.
    </li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Enter the namespace name and set
    <code>defaultEventHub</code>
    to the hub that should receive records by default. Check any route that sets
    <code>__destination.topic</code> because it overrides that choice.
  </p>
  <p>
    To send to <code>alerts</code> in <code>acme-logs</code>, put the namespace connection string in
    <code>EVENT_HUBS_CONNECTION_STRING</code> on each worker.
  </p>
  <pre><code>{@html highlight(json(examples.eventHubsDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>
      Start a reader on the target hub, then send a uniquely identifiable record through the route.
    </li>
    <li>
      Find the event in the reader and inspect its body. If it went to another hub, check <code
        >__destination.topic</code
      > on the outgoing record.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Authentication fails</strong></dt>
    <dd>
      Check that the namespace has a Kafka endpoint. With a connection string, check that it is the
      namespace's and that its policy has the Send right. Otherwise, check that the service
      principal or identity has the Azure Event Hubs Data Sender role.
    </dd>
    <dt><strong>Connecting times out</strong></dt>
    <dd>
      Check that the worker host reaches port 9093 on the namespace, through its firewall and any
      network rules on the namespace.
    </dd>
    <dt><strong>The destination stalls saying the namespace does not take gzip</strong></dt>
    <dd>
      The namespace does not take gzip. Set <code>compression</code> to <code>none</code>.
    </dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="eventHubs" />

  <h2 id="fields-it-reads">Per-record overrides</h2>
  <p><code>__destination.topic</code> names the event hub a record goes to.</p>
  <FieldsTable names={kind(DESTINATIONS, 'eventHubs').reads ?? []} />

  <h2 id="how-it-works">Publishing and delivery</h2>
  <p>
    The destination writes through the namespace's Kafka endpoint, as the
    <a href="/docs/destinations/kafka">Kafka destination</a> does, over TLS, signed in with the
    connection string, the service principal or the host's identity. A batch is acknowledged once
    Event Hubs has every record in it. A record Event Hubs will not take is
    <a href="/docs/delivery#refused">refused</a>.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/sources/event-hubs">Azure Event Hubs source</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
