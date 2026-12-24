<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'key', title: 'Make a first request' },
    { id: 'choose', title: 'Choose a task' },
  ];
</script>

<GuideLayout
  title="Operator API"
  description="Connect a script to your leader and make a read-only request."
  {sections}
  ><h1>Operator API</h1>
  <p>
    Send requests to the HTTPS address of your Smeltr leader. In every example, replace <code
      >https://leader.example.com</code
    >
    with the host and port you use to open the console, such as
    <code>https://smeltr.example.com:8443</code>. Use Bash, curl 7.82 or later and jq. Run each
    example in the same shell as the helper below. Stop on an error and inspect the response before
    continuing.
  </p>
  <h2 id="key">Make a first request</h2>
  <p>
    Ask an administrator to <a href="/docs/accounts#keys">create a key</a> for a key account with Viewer
    access in at least one area. Store the key in your secret manager. For an interactive test, paste
    the key at the hidden prompt.
  </p>
  <pre><code
      >{`read -rs -p 'Smeltr key: ' SMELTR_KEY
echo
smeltr() {
  curl --silent --show-error --fail-with-body \\
    -H "Authorization: Bearer $SMELTR_KEY" "$@"
}
smeltr "https://leader.example.com/api/branches"`}</code
    ></pre>
  <p>
    <code>GET /api/branches</code> lists work outside <code>main</code>. A leader with no branches
    in progress can return this result.
  </p>
  <pre><code>{`{"ok":true,"errors":[],"branches":[],"approvePushes":false}`}</code></pre>
  <p>
    For each branch, <code>head</code> identifies the latest save and <code>base</code> identifies
    where it left main. <code>touches</code> lists changed files. If <code>behind</code> is positive,
    main has advanced since the branch last caught up.
  </p>
  <p>
    Send only one credential. Browser sessions use a cookie and, for writes, a matching Origin and
    the session’s <code>x-smeltr-csrf</code> header. Bearer keys need neither browser header.
    Workers use a separate enrollment token under <code>/api/worker/</code>.
  </p>
  <h2 id="choose">Choose a task</h2>
  <ul>
    <li>
      <a href="/docs/api/access">Authentication and errors</a> — Choose a credential, scope its permissions
      and handle failed requests.
    </li>
    <li>
      <a href="/docs/api/configuration">Areas and pipelines</a> — Read a configuration revision, replace
      a pipeline and resolve competing saves.
    </li>
    <li>
      <a href="/docs/api/preview">Captures and previews</a> — Use synthetic records to exercise a pipeline
      before saving a sample.
    </li>
    <li>
      <a href="/docs/api/deployment">Review and deployment</a> — Test a branch, record a review and verify
      the revision the fleet should run.
    </li>
    <li>
      <a href="/docs/api/monitoring">Workers, logs and metrics</a> — Check heartbeats, page through logs
      and query time series with Viewer access.
    </li>
    <li>
      <a href="/docs/api/admin">Keys, secrets and enrollment</a> — Rotate API keys, choose secret custody
      and manage worker enrollment as an administrator.
    </li>
    <li>
      <a href="/docs/api/docs">Documentation and agents</a> — Search the documentation shipped with the
      leader and read conversation history.
    </li>
    <li>
      <a href="/docs/api/routes">API reference</a> — Look up HTTP methods and paths by resource.
    </li>
  </ul></GuideLayout
>
