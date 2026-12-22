<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'key', title: 'Make a first request' },
    { id: 'history', title: 'Check what is running' },
    { id: 'edit', title: 'Edit a pipeline for review' },
    { id: 'errors', title: 'Handle errors' },
    { id: 'routes', title: 'Route index' },
  ];
</script>

<GuideLayout
  title="Operator API"
  description="Call the Smeltr leader with a key, inspect deployed configuration and submit a pipeline edit for review."
  {sections}
>
  <h1>Operator API</h1>
  <p>
    Send requests to the HTTPS address of your Smeltr leader. Use the same host and port you use to
    open the console. The examples use Bash, curl and, for the pipeline edit, jq.
  </p>
  <h2 id="key">Make a first request</h2>
  <p>
    Ask an administrator to <a href="/docs/accounts#keys">create a key</a> for a key account with Viewer
    access in at least one area. Store the key in your secret manager. For an interactive test, replace
    the example address and paste the key at the hidden prompt.
  </p>
  <pre><code
      >{`leader=https://leader.example.org
read -rs -p 'Smeltr key: ' SMELTR_KEY
echo
smeltr() {
  curl --silent --show-error --fail-with-body \\
    -H "Authorization: Bearer $SMELTR_KEY" "$@"
}
smeltr "$leader/api/branches"`}</code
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
  <h2 id="history">Check what is running</h2>
  <pre><code>smeltr "$leader/api/main/history?limit=5"</code></pre>
  <p>
    <code>GET /api/main/history</code> requires Viewer access in at least one area. The optional
    integer <code>limit</code> defaults to 50 and is bounded to 1–500. The <code>commits</code>
    array lists visible commits newest first. Each entry includes its commit ID, subject, author,
    changed files and <code>time</code> in Unix seconds.
  </p>
  <p>
    Read <code>deployed</code> for the deployed commit when available. A rollback can leave the
    fleet running an older revision even when newer commits appear first. In that case
    <code>held</code>
    describes the hold. See <a href="/docs/operations#changes">deployment and rollback</a>.
  </p>
  <h2 id="edit">Edit a pipeline for review</h2>
  <p>
    Use an account with Editor access to <code>shared</code> for this example. To edit a worker
    group instead, substitute its ID for <code>shared</code>. Start by listing pipelines on main and
    choose an existing ID.
  </p>
  <pre><code>smeltr "$leader/api/areas/shared/pipelines" | jq '.pipelines[] | [.id, .name]'</code
    ></pre>
  <p>
    <code>POST /api/branches</code> takes a unique string <code>name</code> and returns the new
    branch’s <code>head</code>. Run the following commands one at a time and stop on any error. The
    first request creates a real branch.
  </p>
  <pre><code
      >{`smeltr --json '{"name":"rename-logs"}' "$leader/api/branches"
id=REPLACE_WITH_PIPELINE_ID
url="$leader/api/areas/shared/pipelines/$id?branch=rename-logs"
smeltr "$url" > current.json
base=$(jq -er '.commit' current.json)
jq -e '.pipeline | select(. != null) | .name = "Application logs"' current.json > pipeline.json`}</code
    ></pre>
  <p>
    Check <code>pipeline.json</code> before saving. The individual GET returns <code>pipeline</code>
    and the revision read as <code>commit</code>. For a historical read, use <code>?at=</code> with a
    commit ID. PUT replaces the whole pipeline at the ID in the path. Send the edited object alone, without
    the surrounding response fields.
  </p>
  <pre><code
      >{`smeltr -X PUT -H "x-smeltr-base-commit: $base" \\
  --json @pipeline.json "$url"`}</code
    ></pre>
  <p>
    Keep the returned <code>commit</code> for the next save. If the branch moved, the leader can
    return HTTP 409 with <code>conflict</code>. Fetch the pipeline again and reconcile the edits
    before resubmitting. Replacing only the header could overwrite another editor’s work.
  </p>
  <p>
    After a successful save, open the change with a required <code>title</code> and optional
    <code>description</code>. This requests <a href="/docs/review">review</a>. The fleet continues
    running its deployed configuration.
  </p>
  <pre><code
      >{`smeltr --json '{"title":"Rename the application logs pipeline"}' \\
  "$leader/api/branches/rename-logs/open"`}</code
    ></pre>
  <h2 id="errors">Handle errors</h2>
  <p>
    For JSON responses, use the HTTP status to decide whether a request succeeded. A 2xx response
    has <code>ok</code> set to true. Read <code>errors[].message</code> even then, because
    successful requests can carry warnings. On failure, <code>ok</code> is false. A validation error can
    also identify a field, pipeline or step. Ignore unfamiliar response fields.
  </p>
  <ul>
    <li>
      <strong>400, 413, 415, 422</strong> Check request syntax, body size, JSON content type and
      validation messages, respectively. The examples use curl 7.82 or later for
      <code>--json</code>.
    </li>
    <li>
      <strong>401</strong> Supply a recognized key. <strong>403</strong> Check expiry, revocation, account
      status and access to the affected areas.
    </li>
    <li><strong>404, 405</strong> Check the path, resource ID and HTTP method.</li>
    <li>
      <strong>409</strong> Read the current state before retrying. A duplicate branch name can also cause
      a conflict.
    </li>
    <li><strong>429</strong> Wait as directed by <code>Retry-After</code>.</li>
    <li>
      <strong>500, 502, 503</strong> Check the leader and its dependencies. Retry reads with backoff.
      After an interrupted write, check whether it took effect first.
    </li>
  </ul>
  <h2 id="routes">Route index</h2>
  <p>
    Paths below include the API prefix. Replace each segment starting with a colon with the
    corresponding ID or name. Access varies by route. Account administration requires an
    administrator, and deployment requires Deployer access in the affected areas. Browser sign-in
    routes are included for reference.
  </p>
  <h3>Accounts and sign-in</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET, POST</td><td><code>/api/accounts</code></td></tr>
      <tr><td>PATCH, DELETE</td><td><code>/api/accounts/:id</code></td></tr>
      <tr><td>POST</td><td><code>/api/accounts/:id/keys</code></td></tr>
      <tr><td>DELETE</td><td><code>/api/accounts/:id/keys/:key</code></td></tr>
      <tr><td>POST</td><td><code>/api/accounts/:id/reset-password</code></td></tr>
      <tr><td>POST</td><td><code>/api/accounts/:id/revoke-sessions</code></td></tr>
      <tr><td>POST</td><td><code>/api/auth/login</code></td></tr>
      <tr><td>GET</td><td><code>/api/auth/oidc</code></td></tr>
      <tr><td>GET</td><td><code>/api/auth/oidc/callback</code></td></tr>
      <tr><td>GET</td><td><code>/api/auth/oidc/start</code></td></tr>
      <tr><td>PUT</td><td><code>/api/auth/password</code></td></tr>
      <tr><td>GET, DELETE</td><td><code>/api/auth/session</code></td></tr>
      <tr><td>POST</td><td><code>/api/auth/session/activity</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/me/agent-permissions</code></td></tr>
      <tr><td>GET</td><td><code>/api/roles</code></td></tr>
      <tr><td>PUT, DELETE</td><td><code>/api/roles/:name</code></td></tr>
    </tbody>
  </table>
  <h3>Administration</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET, POST</td><td><code>/api/certificates</code></td></tr>
      <tr><td>PUT</td><td><code>/api/certificates/:name</code></td></tr>
      <tr><td>GET, POST</td><td><code>/api/secrets</code></td></tr>
      <tr><td>DELETE</td><td><code>/api/secrets/:name</code></td></tr>
      <tr><td>POST</td><td><code>/api/secrets/:name/references</code></td></tr>
      <tr><td>POST</td><td><code>/api/secrets/:name/verify</code></td></tr>
      <tr><td>POST</td><td><code>/api/secrets/:name/versions</code></td></tr>
      <tr><td>DELETE</td><td><code>/api/secrets/:name/versions/:version</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/agent</code></td></tr>
      <tr><td>GET</td><td><code>/api/settings/alerts</code></td></tr>
      <tr><td>PUT</td><td><code>/api/settings/alerts/channels</code></td></tr>
      <tr><td>PUT</td><td><code>/api/settings/alerts/mail</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/alerts/test</code></td></tr>
      <tr><td>GET</td><td><code>/api/settings/encryption-key</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/encryption-key/regenerate</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/git-remote</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/git-remote/sync</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/log-levels</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/oidc</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/sessions</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/tls</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/tls/acme</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/tls/acme/order</code></td></tr>
      <tr><td>POST, DELETE</td><td><code>/api/settings/tls/rotation</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/tls/rotation/cutover</code></td></tr>
      <tr><td>PUT</td><td><code>/api/settings/tls/rotation/deadline</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/updates</code></td></tr>
      <tr><td>POST</td><td><code>/api/settings/updates/check</code></td></tr>
      <tr><td>GET, PUT</td><td><code>/api/settings/workers</code></td></tr>
    </tbody>
  </table>
  <h3>Agent and documentation</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET, POST</td><td><code>/api/agent/conversations</code></td></tr>
      <tr><td>GET, DELETE</td><td><code>/api/agent/conversations/:id</code></td></tr>
      <tr><td>POST</td><td><code>/api/agent/conversations/:id/context</code></td></tr>
      <tr><td>POST</td><td><code>/api/agent/conversations/:id/messages</code></td></tr>
      <tr><td>POST</td><td><code>/api/agent/conversations/:id/stop</code></td></tr>
      <tr><td>GET</td><td><code>/api/agent/models</code></td></tr>
      <tr><td>GET</td><td><code>/api/docs</code></td></tr>
      <tr><td>GET</td><td><code>/api/docs/page</code></td></tr>
    </tbody>
  </table>
  <h3>Configuration and sources</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET</td><td><code>/api/areas/:area</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/:section/:id/connections</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/destinations</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/grok-patterns</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/imports</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/lookups</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/lookups/columns</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/lookups/file</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/lookups/mmdb</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/lookups/upload</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/moves</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/pipeline-callers</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/pipelines</code></td></tr>
      <tr><td>GET, PUT, DELETE</td><td><code>/api/areas/:area/pipelines/:id</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/pipelines/:id/export</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/pipelines/:id/export/contents</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/preview/imports</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/preview/moves</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/preview/pipeline</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/preview/routes</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/preview/schema-import</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/samples</code></td></tr>
      <tr><td>GET, PUT, DELETE</td><td><code>/api/areas/:area/samples/:id</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/schemas</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/sources-and-routes</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/sources/:id/chart</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/sources/:id/mark</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/sources/:id/past</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/sources/:id/preset</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/sources/:id/reset-history</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/sources/:id/senders</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/sources/:id/senders/chart</code></td></tr>
      <tr><td>PUT</td><td><code>/api/areas/:area/sources/:id/senders/fields</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/sources/:id/senders/mark</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/sources/:id/senders/past</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/stats</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/test-runs</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/tests</code></td></tr>
      <tr><td>GET, PUT, DELETE</td><td><code>/api/areas/:area/tests/:id</code></td></tr>
      <tr><td>POST</td><td><code>/api/areas/:area/undo</code></td></tr>
      <tr><td>GET</td><td><code>/api/areas/:area/unreadable</code></td></tr>
      <tr><td>GET, POST</td><td><code>/api/worker-groups</code></td></tr>
      <tr><td>PUT, DELETE</td><td><code>/api/worker-groups/:id</code></td></tr>
      <tr><td>PUT</td><td><code>/api/worker-groups/:id/hue</code></td></tr>
    </tbody>
  </table>
  <h3>Fleet and monitoring</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET, POST</td><td><code>/api/enrollment-codes</code></td></tr>
      <tr><td>DELETE</td><td><code>/api/enrollment-codes/:id</code></td></tr>
      <tr><td>GET</td><td><code>/api/flow</code></td></tr>
      <tr><td>GET</td><td><code>/api/health</code></td></tr>
      <tr><td>GET</td><td><code>/api/logs</code></td></tr>
      <tr><td>GET</td><td><code>/api/map</code></td></tr>
      <tr><td>GET</td><td><code>/api/map/measurements</code></td></tr>
      <tr><td>GET</td><td><code>/api/metrics</code></td></tr>
      <tr><td>GET</td><td><code>/api/series</code></td></tr>
      <tr><td>GET</td><td><code>/api/series/metrics</code></td></tr>
      <tr><td>GET</td><td><code>/api/streams</code></td></tr>
      <tr><td>GET</td><td><code>/api/system</code></td></tr>
      <tr><td>GET</td><td><code>/api/warnings</code></td></tr>
      <tr><td>GET</td><td><code>/api/workers</code></td></tr>
      <tr><td>DELETE</td><td><code>/api/workers/:worker_id</code></td></tr>
      <tr><td>POST</td><td><code>/api/workers/:worker_id/restart</code></td></tr>
      <tr><td>POST</td><td><code>/api/workers/:worker_id/revoke</code></td></tr>
      <tr><td>POST</td><td><code>/api/workers/:worker_id/shutdown</code></td></tr>
    </tbody>
  </table>
  <h3>Review and deployment</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET, POST</td><td><code>/api/branches</code></td></tr>
      <tr><td>DELETE, PATCH</td><td><code>/api/branches/:name</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/bring-current</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/close</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/comments</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/deploy</code></td></tr>
      <tr><td>GET</td><td><code>/api/branches/:name/diff</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/open</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/overwrite</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/reviews</code></td></tr>
      <tr><td>GET</td><td><code>/api/branches/:name/schema-findings</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/test-runs</code></td></tr>
      <tr><td>GET</td><td><code>/api/branches/:name/tests</code></td></tr>
      <tr><td>POST</td><td><code>/api/branches/:name/threads/:id</code></td></tr>
      <tr><td>GET</td><td><code>/api/branches/:name/timeline</code></td></tr>
      <tr><td>POST</td><td><code>/api/main/deploy</code></td></tr>
      <tr><td>GET</td><td><code>/api/main/diff</code></td></tr>
      <tr><td>GET</td><td><code>/api/main/history</code></td></tr>
    </tbody>
  </table>
  <h3>Samples and previews</h3>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>POST</td><td><code>/api/captures</code></td></tr>
      <tr><td>GET, DELETE</td><td><code>/api/captures/:session</code></td></tr>
      <tr><td>GET</td><td><code>/api/captures/:session/records</code></td></tr>
      <tr><td>POST</td><td><code>/api/captures/:session/stop</code></td></tr>
      <tr><td>GET</td><td><code>/api/captures/mine</code></td></tr>
      <tr><td>POST</td><td><code>/api/captures/paste</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/certificate</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/format</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/line-breaker</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/onboard</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/schema-export</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/schema-read</code></td></tr>
      <tr><td>GET</td><td><code>/api/preview/schema-standards</code></td></tr>
      <tr><td>POST</td><td><code>/api/preview/sql</code></td></tr>
    </tbody>
  </table>
</GuideLayout>
