<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'scope', title: 'Choose access for a script' },
    { id: 'credentials', title: 'Send credentials' },
    { id: 'json', title: 'Read a response' },
    { id: 'errors', title: 'Handle errors' },
  ];
</script>

<GuideLayout
  title="Authentication and errors"
  description="Choose a credential, scope its permissions and handle failed requests."
  {sections}
  ><h1>Authentication and errors</h1>
  <p>Choose a credential, scope its permissions and handle failed requests.</p>
  <h2 id="scope">Choose access for a script</h2>
  <p>
    In Admin → Accounts, create a Key account, assign its <a href="/docs/accounts#roles">roles</a> and
    issue a key. All keys on one account share its access. Use separate accounts if a monitoring job and
    a deployment job need different permissions.
  </p>
  <ul>
    <li>
      <strong>Viewer</strong> can read configuration and preview records in an assigned area. Fleet reads
      show only the groups the caller can see.
    </li>
    <li>
      <strong>Editor</strong> can save work on a branch and run tests. A move needs access at both ends.
    </li>
    <li>
      <strong>Deployer</strong> can review and deploy changes in the affected areas. Having access to
      one group may let you list branches without letting you deploy a change across groups.
    </li>
    <li>
      <strong>Administrator</strong> manages accounts, credentials and leader settings. Keep these privileges
      out of routine monitoring jobs.
    </li>
  </ul>
  <h2 id="credentials">Send credentials</h2>
  <p>
    Send <code>Authorization: Bearer &lt;key&gt;</code> on each script request. Use HTTPS with a
    trusted certificate and keep the key out of query strings, source files and logs. See
    <a href="/docs/api/admin#rotate">key rotation</a>.
  </p>
  <p>
    For a local browser login, POST <code>username</code> and <code>password</code> as JSON to
    <code>/api/auth/login</code>. Keep the session cookie. Read <code>GET /api/auth/session</code>
    and check <code>authenticated</code>. For writes, send the session’s <code>csrf</code> in
    <code>x-smeltr-csrf</code>
    with a matching Origin. To sign out, send <code>DELETE /api/auth/session</code> with those protections.
  </p>
  <h2 id="json">Read a response</h2>
  <p>
    Send JSON with <code>Content-Type: application/json</code>. Result fields sit alongside
    <code>ok</code>
    and <code>errors</code>. For example, sending a key and a session together produces HTTP 400.
    These are the fields a client needs to display the problem.
  </p>
  <pre><code>{'{"ok":false,"errors":[{"message":"send a key or a session, not both"}]}'}</code
    ></pre>
  <p>
    The helper uses <code>--fail-with-body</code>. A failed HTTP request exits with a nonzero status
    and still writes the response body. When piping to jq, set <code>set -o pipefail</code> so a successful
    parse cannot hide a failed request. Check the content type before parsing downloads or Prometheus
    metrics.
  </p>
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
      <strong>500, 502, 503</strong> Any request can get a 500 or a 503, so the API reference does not
      list them. Check the leader and its dependencies. Retry reads with backoff. After an interrupted
      write, check whether it took effect first.
    </li>
  </ul>
  <p><a href="/docs/api/routes#access">Related methods and paths</a></p></GuideLayout
>
