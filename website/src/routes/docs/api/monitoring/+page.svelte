<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'leader', title: 'Check that the leader is up' },
    { id: 'health', title: 'Distinguish a silent worker from a missing one' },
    { id: 'logs', title: 'Page through log entries' },
    { id: 'series', title: 'Query a chart' },
  ];
</script>

<GuideLayout
  title="Workers, logs and metrics"
  description="Check heartbeats, page through logs and query time series with Viewer access."
  {sections}
  ><h1>Workers, logs and metrics</h1>
  <p>
    Check heartbeats, page through logs and query time series with Viewer access. <a
      href="/docs/api#key">Set up the curl helper</a
    > before running the examples.
  </p>
  <h2 id="leader">Check that the leader is up</h2>
  <p>
    Point a load balancer's health check at <code>GET /api/health</code> on the leader. It needs no
    API key. It answers 200 with the leader's <code>version</code>, or 503 when the leader cannot
    read its database, <code>leader.db</code>. On Kubernetes, use it as the
    <a href="/docs/install-leader/kubernetes#leader">leader's readiness probe</a>.
  </p>
  <pre><code>{'curl -sS "https://leader.example.com/api/health" | jq \'.version\' '}</code></pre>
  <h2 id="health">Distinguish a silent worker from a missing one</h2>
  <p>
    <code>GET /api/workers</code> lists every enrolled worker you can view, including those that
    have stopped reporting. Check each worker's <code>status</code>.
  </p>
  <ul>
    <li>
      <code>silent</code>: the leader has received no heartbeat from it for longer than
      <code>silentAfterMs</code> milliseconds.
    </li>
    <li><code>stopped</code>: the last heartbeat from it said that it was stopping.</li>
    <li>
      <code>neverHeartbeated</code>: the leader has received no heartbeat from it since the leader
      started.
    </li>
  </ul>
  <p>
    Each entry in <code>threads</code> is the last heartbeat of one of the worker's threads.
  </p>
  <pre><code
      >{'smeltr "https://leader.example.com/api/workers" | jq \'.workers[] | {workerId,status,revoked,kind}\'\nsmeltr "https://leader.example.com/api/warnings?info=true" | jq \'.warnings\' '}</code
    ></pre>
  <p>
    A worker that has never reported a group is visible only to administrators. An ephemeral worker
    can disappear from the roster after its retention period. A worker’s optional <code
      >accepts</code
    >
    lists actions it can take now. <code>asked</code> describes a pending action.
  </p>
  <p>
    <code>GET /api/warnings</code> omits informational entries by default. Set
    <code>info=true</code>
    to include them. For a Prometheus scrape, use <code>GET /api/metrics</code> with a key scoped to the
    desired groups. The success body is text.
  </p>
  <h2 id="logs">Page through log entries</h2>
  <p>
    <code>GET /api/logs</code> returns <code>rows</code>. Pass a comma-separated <code>level</code>
    because levels do not include one another. Narrow by <code>worker</code>, <code>group</code>,
    <code>source</code>, <code>destination</code> or <code>pipelineId</code>. The <code>q</code>
    parameter matches message text. The optional <code>sinceMillis</code> and
    <code>untilMillis</code> use milliseconds.
  </p>
  <p>
    To find a pipeline’s entries from before and after a rename, set <code>pipelineId</code> and
    leave out <code>pipeline</code>. The <code>pipeline</code> parameter matches the name the
    pipeline had when the entry was logged. To find entries logged before Smeltr 1.5.1, set
    <code>pipeline</code>
    to the pipeline’s ID instead. Those entries have no <code>pipelineId</code>.
  </p>
  <pre><code
      >{'logs="https://leader.example.com/api/logs?level=warn,error&limit=50"\nsmeltr "$logs" > logs.json\njq \'.rows\' logs.json\nif cursor=$(jq -er \'.nextBefore\' logs.json); then\n  smeltr "$logs&before=$cursor"\nfi'}</code
    ></pre>
  <p>
    The default limit is 200, bounded to 1–1000. Keep the filters fixed. Use <code>nextBefore</code>
    as <code>before</code> for older rows or <code>nextAfter</code> as <code>after</code> for newer rows.
    Stop when the corresponding cursor has no value, even if the last page was full.
  </p>
  <h2 id="series">Query a chart</h2>
  <p>
    Discover available metric names and label values with <code>GET /api/series/metrics</code>.
    Choose a metric from the first response before running the second command.
  </p>
  <pre><code
      >{'smeltr "https://leader.example.com/api/series/metrics" | jq \'.metrics[] | {name,counter,labels}\'\nmetric=REPLACE_WITH_METRIC_NAME\nsmeltr -G "https://leader.example.com/api/series" --data-urlencode "metric=$metric" --data-urlencode "windowMinutes=60"'}</code
    ></pre>
  <p>
    <code>metric</code> is required. The default window is 60 minutes. Move the end of the window
    back with <code>agoMinutes</code>. Supply comma-separated <code>label:value</code> pairs in
    <code>filter</code>
    to require every pair. Use <code>by</code> with comma-separated label names to split the result.
    Without it, matching subjects are added together. Read <code>series</code> using
    <code>fromMillis</code>
    as the start and <code>pointMillis</code> as the interval.
  </p>
  <p><a href="/docs/api/routes#monitoring">Related methods and paths</a></p></GuideLayout
>
