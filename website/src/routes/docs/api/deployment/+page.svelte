<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'diff', title: 'Inspect a change' },
    { id: 'tests', title: 'Run tests' },
    { id: 'review', title: 'Discuss and review' },
    { id: 'deploy', title: 'Deploy a reviewed branch' },
    { id: 'history', title: 'Check what is running' },
    { id: 'rollback', title: 'Roll back or release a hold' },
  ];
</script>

<GuideLayout
  title="Review and deployment"
  description="Test a branch, record a review and verify the revision the fleet should run."
  {sections}
  ><h1>Review and deployment</h1>
  <p>
    Test a branch, record a review and verify the revision the fleet should run. <a
      href="/docs/api#key">Set up the curl helper</a
    > before running the examples.
  </p>
  <h2 id="diff">Inspect a change</h2>
  <p>
    Start with the branch from <a href="/docs/api/configuration#edit">the pipeline example</a>. A
    Viewer can inspect its changed files and unified diff. Add <code>?path=</code> with a
    URL-encoded repository path to focus on one file. To compare two revisions on main, call
    <code>GET /api/main/diff</code>
    with <code>from</code> and <code>to</code> commit IDs and an optional <code>path</code>.
  </p>
  <pre><code
      >{'change="https://leader.example.com/api/branches/rename-logs"\nsmeltr "$change/diff" | jq -r \'.diff\'\nsmeltr "$change/tests"'}</code
    ></pre>
  <h2 id="tests">Run tests</h2>
  <p>
    An Editor can POST an empty JSON object to <code>/api/branches/&#123;name&#125;/test-runs</code>
    to run all tests in the change’s scope. To run specific tests, pass their string IDs in
    <code>ids</code>. Use <code>touched</code> to focus on what the change reaches, including pipelines
    that depend on shared configuration.
  </p>
  <pre><code
      >{'smeltr --json \'{"touched":true}\' "$change/test-runs" | jq \'{results,touched}\' '}</code
    ></pre>
  <p>
    Inspect each entry in <code>results</code>. A successful request means the runner answered. It
    does not establish that every assertion passed. Compare <code>touched</code> with the results to find
    affected pipelines and routes without coverage.
  </p>
  <h2 id="review">Discuss and review</h2>
  <p>
    Read <code>GET /api/branches/&#123;name&#125;/timeline</code> before replying. The following
    POST paths are relative to <code>/api/branches/&#123;name&#125;</code>.
  </p>
  <ul>
    <li>
      <code>/comments</code> accepts a string <code>body</code>. Include <code>replyTo</code> with the
      opening comment ID for a threaded reply.
    </li>
    <li>
      <code>/threads/&#123;id&#125;</code> takes a Boolean <code>resolved</code>. Use the opening
      comment ID and set it to false to reopen the thread.
    </li>
    <li>
      <code>/reviews</code> takes <code>verdict</code> of <code>approve</code> or
      <code>request-changes</code>
      and optional <code>body</code>. A Deployer records a review. Neither verdict performs a
      deployment or blocks one.
    </li>
    <li>
      <code>/close</code> accepts an optional <code>reason</code>. Closing a review preserves the
      branch. Deleting the branch discards its work.
    </li>
  </ul>
  <h2 id="deploy">Deploy a reviewed branch</h2>
  <p>
    If the branch is behind main, an Editor can POST an empty JSON object to <code
      >/api/branches/&#123;name&#125;/bring-current</code
    >. If the merge needs a choice, it returns conflicts without writing. Resolve them in the
    editor, then check the new diff and run tests again.
  </p>
  <p>
    To deploy, a Deployer sends an empty JSON object to <code
      >POST /api/branches/&#123;name&#125;/deploy</code
    >. This changes running configuration. Leave <code>confirm</code> false unless you have reviewed the
    specific risk reported by the leader. A group that cannot load the new configuration keeps running
    its previous one. A group that loads it with errors runs it without the sources and destinations that
    the errors affect.
  </p>
  <h2 id="history">Check what is running</h2>
  <pre><code>smeltr "https://leader.example.com/api/main/history?limit=5"</code></pre>
  <p>
    <code>GET /api/main/history</code> requires Viewer access in at least one area. The optional
    integer <code>limit</code> defaults to 50 and is bounded to 1–500. The <code>commits</code>
    array lists visible commits newest first. Each entry includes its commit ID, subject, author, changed
    files and <code>time</code> in Unix seconds. To read older commits, send <code>nextBefore</code>
    from the answer as <code>before</code>. The last page has no <code>nextBefore</code>.
  </p>
  <p>
    Read <code>deployed</code> for the deployed commit when available. A rollback can leave the
    fleet running an older revision even when newer commits appear first. In that case
    <code>held</code>
    describes the hold. See <a href="/docs/operations#changes">deployment and rollback</a>.
  </p>

  <h2 id="rollback">Roll back or release a hold</h2>
  <p>
    To roll back, a Deployer sends <code>POST /api/main/deploy</code> with a JSON object whose
    <code>commit</code>
    is an earlier commit ID from main. Deploy the current tip of main through the same endpoint to release
    the hold. Read history again and compare the target with
    <a href="/docs/api/monitoring#health">worker health</a> before declaring recovery.
  </p>
  <p><a href="/docs/api/routes#deployment">Related methods and paths</a></p></GuideLayout
>
