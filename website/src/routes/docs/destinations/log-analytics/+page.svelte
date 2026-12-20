<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import EntraSignIn from '#lib/components/EntraSignIn.svelte';
  import KindSettings from '#lib/components/KindSettings.svelte';
  import { DESTINATIONS } from '#lib/connector-reference.ts';
  import examples from '#lib/connector-examples.json';
  const sections = [
    { id: 'before-you-start', title: 'Prepare the workspace and rule' },
    { id: 'example', title: 'Configure the destination' },
    { id: 'verify', title: 'Verify the first write' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'settings', title: 'Settings' },
    { id: 'how-it-works', title: 'Ingestion and retries' },
    { id: 'see-also', title: 'See also' },
  ];
  const json = (value: unknown) => JSON.stringify(value, null, 2);
</script>

<GuideLayout
  title="Log Analytics workspace destination"
  description="Smeltr sends records to Azure Monitor’s Logs Ingestion API. Configure the destination and verify the first write."
  {sections}
>
  <h1>Log Analytics workspace</h1>
  <p class="lede">
    Smeltr sends records to Azure Monitor’s Logs Ingestion API. A data collection rule maps the
    incoming stream to a table in your Log Analytics workspace.
  </p>

  <h2 id="before-you-start">Prepare the workspace and rule</h2>
  <ul>
    <li>
      Create the table and a data collection rule with a stream that sends to it. See Microsoft's
      <a href="https://learn.microsoft.com/azure/azure-monitor/logs/tutorial-logs-ingestion-portal"
        >Logs Ingestion API tutorial</a
      >.
    </li>
    <li>
      <EntraSignIn who="destination" />
      See Microsoft's
      <a href="https://learn.microsoft.com/azure/azure-monitor/logs/logs-ingestion-api-overview"
        >Logs Ingestion API docs</a
      > for the role it needs.
    </li>
    <li>Allow workers to reach the endpoint on port 443.</li>
  </ul>

  <h2 id="example">Configure the destination</h2>
  <p>
    In <a href="/docs/destinations#create">Build → Destinations</a>, choose
    <strong>+ Add destination</strong>. Copy the ingestion endpoint and rule ID into
    <code>endpoint</code>
    and <code>ruleId</code>. Set <code>stream</code> to the input stream declared by the rule. Check that
    its columns match the records you send.
  </p>
  <p>
    This example uses the worker’s managed identity and the <code>Custom-Events_CL</code> stream. Grant
    that identity access to the rule.
  </p>
  <pre><code>{@html highlight(json(examples.logAnalyticsDestination))}</code></pre>

  <h2 id="verify">Verify the first write</h2>
  <ol>
    <li>Send a record with a unique field value and allow time for ingestion.</li>
    <li>
      Query the destination table in the workspace for that value. If the row is missing, check the
      rule’s stream mapping and any transformation that filters rows.
    </li>
  </ol>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>Records are refused with a 401 or 403, or the sign-in is refused</strong></dt>
    <dd>Check that the identity it signs in as has the role the rule needs.</dd>
    <dt><strong>Records are refused with a 404</strong></dt>
    <dd>Check the rule id, the stream, and that the endpoint is the rule's.</dd>
  </dl>

  <h2 id="settings">Settings</h2>
  <p>
    See also the settings <a href="/docs/destinations#settings">common to all destinations</a>.
  </p>
  <KindSettings group={DESTINATIONS} type="logAnalytics" />

  <h2 id="how-it-works">Ingestion and retries</h2>
  <p>
    The destination sends each batch as one gzipped JSON array to the rule's stream, signed in
    through Entra ID. It reads no <code>__destination</code> field. It handles each answer as the
    <a href="/docs/destinations/http#answers">HTTP destination</a> does.
  </p>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/destinations">Destinations</a></li>
    <li><a href="/docs/destinations/http">HTTP destination</a></li>
    <li><a href="/docs/delivery#refused">Handle refused records</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
