<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'access', title: 'Accounts and sign-in' },
    { id: 'admin', title: 'Administration' },
    { id: 'docs', title: 'Agent and documentation' },
    { id: 'configuration', title: 'Configuration and sources' },
    { id: 'monitoring', title: 'Fleet and monitoring' },
    { id: 'deployment', title: 'Review and deployment' },
    { id: 'preview', title: 'Samples and previews' },
  ];
</script>

<GuideLayout
  title="Route index"
  description="Look up HTTP methods and paths by resource."
  {sections}
  ><h1>Route index</h1>
  <p>
    Paths below include the API prefix. Replace each segment starting with a colon with the
    corresponding ID or name. Access varies by route. Account administration requires an
    administrator, and deployment requires Deployer access in the affected areas. Browser sign-in
    routes are included for reference.
  </p>
  <h2 id="access">Accounts and sign-in</h2>
  <p><a href="/docs/api/access">Authentication and errors</a></p>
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
  <h2 id="admin">Administration</h2>
  <p><a href="/docs/api/admin">Keys, secrets and enrollment</a></p>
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
  <h2 id="docs">Agent and documentation</h2>
  <p><a href="/docs/api/docs">Documentation and agents</a></p>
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
  <h2 id="configuration">Configuration and sources</h2>
  <p><a href="/docs/api/configuration">Areas and pipelines</a></p>
  <table>
    <thead><tr><th>Method</th><th>Path</th></tr></thead><tbody>
      <tr><td>GET</td><td><code>/api/areas/:area</code></td></tr><tr
        ><td>GET, PUT, DELETE</td><td><code>/api/areas/:area/files/*path</code></td></tr
      >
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
      <tr><td>GET, POST</td><td><code>/api/areas/:area/samples</code></td></tr>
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
  <h2 id="monitoring">Fleet and monitoring</h2>
  <p><a href="/docs/api/monitoring">Workers, logs and metrics</a></p>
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
  <h2 id="deployment">Review and deployment</h2>
  <p><a href="/docs/api/deployment">Review and deployment</a></p>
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
  <h2 id="preview">Samples and previews</h2>
  <p><a href="/docs/api/preview">Captures and previews</a></p>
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
