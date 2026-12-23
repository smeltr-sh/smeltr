<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  const sections = [
    { id: 'attention', title: 'Start with what needs attention' },
    { id: 'read', title: 'Read the Map' },
    { id: 'path', title: 'Follow one path' },
    { id: 'panel', title: 'Read an object’s panel' },
    { id: 'search', title: 'Search the Map' },
    { id: 'stacks', title: 'Open a stack' },
  ];
  const terms = [
    ['orders', 'Objects whose name or id contains the word'],
    ['id:orders', 'Objects with exactly this id'],
    ['kind:source', 'Sources'],
    ['kind:pipeline', 'Pipelines'],
    ['kind:destination', 'Destinations'],
    ['system:kafka', 'Sources and destinations of one system'],
    ['shared', 'Objects from the shared configuration'],
    ['calls:geo', 'Pipelines that call a pipeline whose id contains the word'],
    ['warning:', 'Objects with any warning'],
    ['pressure:held', 'Destinations with a full buffer'],
    ['pressure:near', 'Destinations with a buffer that is almost full, 90% or more'],
    ['unmatched:', 'Sources with records that no route takes'],
    ['stale:', 'Sources and destinations whose readings are out of date'],
    ['nodata:', 'Sources and destinations with no readings'],
  ];
</script>

<GuideLayout
  title="Map"
  description="Follow records through your fleet on Smeltr's Map, and find what needs attention."
  {sections}
>
  <h1>Map</h1>
  <p>
    The Map shows how records travel from your sources, through your pipelines, to your
    destinations. It draws the configuration saved on the branch you have selected, with the fleet's
    latest readings on it.
  </p>
  <h2 id="attention">Start with what needs attention</h2>
  <p>
    <strong>Needs attention</strong> lists every problem on the Map, with failures first. Select a row
    to open the problem. If the list is not there, close the open panel.
  </p>
  <ProductScreenshot
    source="map-overview"
    height={2100}
    crop={{ x: 0, y: 60, width: 2880, height: 2040 }}
    alt="The Map of the Network security worker group: sources, pipelines and destinations in three columns, joined by lines. Needs attention lists cisco-asa and fortigate-traffic, whose cards are amber."
    caption="Needs attention lists cisco-asa and fortigate-traffic, the two amber cards on this Map."
  />
  <h2 id="read">Read the Map</h2>
  <p>
    Each worker group has a section of its own. Select the arrow beside its name to fold it. On a
    large fleet, a group with no problems starts folded.
  </p>
  <ul>
    <li>
      <strong>Columns:</strong> sources are on the left, pipelines in the middle and destinations on the
      right.
    </li>
    <li>
      <strong>Source cards</strong> show the records read each second. The card shows this as rows/s.
      It also shows one more reading, such as a failure, the records that no route takes, the lag or the
      assigned worker.
    </li>
    <li>
      <strong>Destination cards</strong> show the records the destination accepted each second. The bar
      shows how full the buffer is on the worker where it is fullest.
    </li>
    <li><strong>Colors:</strong> red marks a failure, and amber marks a warning.</li>
    <li>
      <strong>Lines</strong> show which objects are connected. They do not show how many records travel
      between them.
    </li>
    <li>
      <strong>The shared tag</strong> marks an object from the shared configuration. It appears in each
      worker group that uses it.
    </li>
  </ul>
  <p>
    The readings refresh on their own. When <strong>The layout is out of date</strong> appears,
    select <strong>Update layout</strong> to draw what has changed.
  </p>
  <h2 id="path">Follow one path</h2>
  <ol>
    <li>Select a card. Its path stays bright, and everything else dims.</li>
    <li>
      Look for dashed lines, which appear only on a selected path. They show where records go when
      they cannot take their normal route:
      <ul>
        <li><strong>Amber:</strong> records that no route matched.</li>
        <li>
          <strong>Red:</strong> records that had an
          <a href="/docs/routing/exceptions#answers">exception</a>, that no delivery condition took,
          that were in a batch nothing could process, or that a destination refused.
        </li>
      </ul>
    </li>
    <li>Select <strong>Show this path</strong> in the panel to hide everything else.</li>
    <li>To clear the selection, press Escape or select an empty part of the Map.</li>
  </ol>
  <ProductScreenshot
    source="map-path"
    height={1460}
    crop={{ x: 0, y: 60, width: 2880, height: 1400 }}
    alt="The Map with the source panw-firewalls selected. Its path runs through panos-traffic to es-network, with red dashed lines to kafka-dlq. Its panel is open beside the Map."
    caption="The path of panw-firewalls, and its panel. Records that es-network refuses go to kafka-dlq."
  />
  <p>The page's address holds your selection, so you can send somebody the link.</p>
  <h2 id="panel">Read an object's panel</h2>
  <p>
    Selecting a card opens its panel. <strong>Overview</strong> shows its warnings and its throughput
    over time. The other tabs depend on the object:
  </p>
  <ul>
    <li>
      <strong>Buffers:</strong> how full a destination's buffer is on each worker.
    </li>
    <li><strong>Backlog:</strong> how much is still waiting for a source to read.</li>
    <li><strong>History:</strong> a source's warnings and quiet spells over the past year.</li>
    <li><strong>Senders:</strong> which senders a source's records come from.</li>
    <li>
      <strong>Steps:</strong> how long each of a pipeline's steps takes, and how many records it drops.
    </li>
    <li><strong>Routes:</strong> the routes the object is on.</li>
  </ul>
  <p>
    From the panel, you can also edit the object, open its logs or
    <a href="/docs/capture-sample">capture</a> records from a source or a destination. If a source
    has records that no route takes, the panel lists their streams under
    <strong>Unrouted streams</strong>. Select <strong>+ Add route</strong> to route them.
  </p>
  <h2 id="search">Search the Map</h2>
  <p>
    Select the search box to see suggested searches. Type more than one term to find only the
    objects that match all of them. The objects connected to a match stay on the Map, dimmed.
  </p>
  <div class="table-scroll">
    <table>
      <thead><tr><th>Type</th><th>To find</th></tr></thead>
      <tbody>
        {#each terms as [term, finds] (term)}
          <tr><th><code>{term}</code></th><td>{finds}</td></tr>
        {/each}
      </tbody>
    </table>
  </div>
  <p>To see one worker group, choose it in the list beside the search box.</p>
  <h2 id="stacks">Open a stack</h2>
  <p>
    A stack is one card for three or more sources or destinations whose names start alike, that use
    the same system and that connect to the same pipelines. Select the stack to list its objects,
    then select one to see that object's path. An object that needs attention has a card of its own.
  </p>
</GuideLayout>
