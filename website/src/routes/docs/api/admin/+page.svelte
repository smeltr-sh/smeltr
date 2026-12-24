<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'rotate', title: 'Rotate an account key' },
    { id: 'secrets', title: 'Manage a named secret' },
    { id: 'enroll', title: 'Issue a worker enrollment code' },
  ];
</script>

<GuideLayout
  title="Keys, secrets and enrollment"
  description="Rotate API keys, choose secret custody and manage worker enrollment as an administrator."
  {sections}
  ><h1>Keys, secrets and enrollment</h1>
  <p>Rotate API keys, choose secret custody and manage worker enrollment as an administrator.</p>
  <h2 id="rotate">Rotate an account key</h2>
  <p>
    Use <code>GET /api/accounts</code> to identify the enabled key account. As an administrator,
    send <code>POST /api/accounts/&#123;id&#125;/keys</code> with the account ID in the path. Both
    fields below are optional. Set <code>expiresInDays</code> to the number of days the key works, 1
    or more. If you omit it, the key expires after 90 days. Set it to <code>null</code> for a key that
    never expires.
  </p>
  <pre><code>{'{"label":"nightly health report","expiresInDays":30}'}</code></pre>
  <p>
    HTTP 201 returns <code>id</code>, <code>label</code>, <code>createdAt</code>,
    <code>expiresAt</code>
    and the one-time <code>key</code>. Store the key directly in a secret manager. Keep its ID
    separately for revocation. Test the replacement against the job’s read workload, switch the job,
    then send <code>DELETE /api/accounts/&#123;id&#125;/keys/&#123;key&#125;</code> with the old key’s
    ID. Never put the Bearer value in the URL.
  </p>
  <h2 id="secrets">Manage a named secret</h2>
  <p>
    <code>GET /api/secrets</code> returns metadata in <code>secrets</code>. For
    <code>POST /api/secrets</code>, supply a <code>name</code>, a <code>custody</code> mode and an
    optional <code>description</code>. For <code>worker-local</code>, omit <code>value</code> and
    provision the secret on workers. For <code>leader-stored</code>, include the required
    <code>value</code> in the request body.
  </p>
  <pre><code
      >{'{"name":"archive-token","custody":"worker-local","description":"Archive destination"}'}</code
    ></pre>
  <p>
    For a leader-stored secret, POST a new <code>value</code> to
    <code>/api/secrets/&#123;name&#125;/versions</code>. To check a known value, POST an integer
    <code>version</code>
    and string <code>candidate</code> to <code>/api/secrets/&#123;name&#125;/verify</code>. Read the
    Boolean
    <code>matches</code>. Check which version the fleet uses before retiring a previous version. See
    <a href="/docs/secrets">Secrets and credentials</a>.
  </p>
  <h2 id="enroll">Issue a worker enrollment code</h2>
  <p>
    <code>POST /api/enrollment-codes</code> creates a credential for worker enrollment. For a single permanent
    worker, a request can limit both lifetime and use count.
  </p>
  <pre><code>{'{"kind":"permanent","maxUses":1,"lifetimeHours":1}'}</code></pre>
  <p>
    Deliver <code>code.value</code> securely when issued. Keep <code>code.id</code> to withdraw it
    with <code>DELETE /api/enrollment-codes/&#123;id&#125;</code>. Optional <code>groupId</code> pre-fills
    the enrollment command and does not restrict group membership. Ephemeral codes have no use cap or
    expiry. Withdraw an unused code promptly. Workers already enrolled have separate credentials.
  </p>
  <p><a href="/docs/api/routes#admin">Related methods and paths</a></p></GuideLayout
>
