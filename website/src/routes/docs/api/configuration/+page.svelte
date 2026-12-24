<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'area', title: 'Find an area' },
    { id: 'edit', title: 'Edit a pipeline for review' },
    { id: 'concurrency', title: 'Recover a rejected save' },
    { id: 'files', title: 'Read a file that failed to load' },
  ];
</script>

<GuideLayout
  title="Areas and pipelines"
  description="Read a configuration revision, replace a pipeline and resolve competing saves."
  {sections}
  ><h1>Areas and pipelines</h1>
  <p>
    Read a configuration revision, replace a pipeline and resolve competing saves. <a
      href="/docs/api#key">Set up the curl helper</a
    > before running the examples.
  </p>
  <h2 id="area">Find an area</h2>
  <p>
    Call <code>GET /api/worker-groups</code> with Viewer access. Each entry in <code>groups</code>
    has an <code>id</code> for URLs, a display <code>name</code> and a <code>deployed</code> flag.
    Use <code>?branch=</code> to include work on a branch. A group created there can have
    <code>deployed</code>
    set to false. The shared area is always named <code>shared</code> and sits outside that list.
  </p>
  <pre><code
      >{'smeltr "https://leader.example.com/api/worker-groups" | jq \'.groups[] | [.id, .name, .deployed]\'\nsmeltr "https://leader.example.com/api/areas/shared" | jq \'{commit, pipelines: [.config.pipelines[].id]}\' '}</code
    ></pre>
  <p>
    <code>GET /api/areas/&#123;area&#125;</code> returns the area’s <code>config</code> and its
    <code>commit</code>. Omit the branch to read main. To reproduce a particular version, use
    <code>?at=</code>
    with the commit ID. When investigating a rollback, take the ID from
    <a href="/docs/api/deployment#history">deployed history</a>.
  </p>
  <h2 id="edit">Edit a pipeline for review</h2>
  <p>
    Use an account with Editor access to <code>shared</code> for this example. To edit a worker
    group instead, substitute its ID for <code>shared</code>. Start by listing pipelines on main and
    choose an existing ID.
  </p>
  <pre><code
      >smeltr "https://leader.example.com/api/areas/shared/pipelines" | jq '.pipelines[] | [.id, .name]'</code
    ></pre>
  <p>
    <code>POST /api/branches</code> takes a unique string <code>name</code> and returns the new
    branch’s <code>head</code>. Run the following commands one at a time and stop on any error. The
    first request creates a real branch.
  </p>
  <pre><code
      >{`smeltr --json '{"name":"rename-logs"}' "https://leader.example.com/api/branches"
id=REPLACE_WITH_PIPELINE_ID
url="https://leader.example.com/api/areas/shared/pipelines/$id?branch=rename-logs"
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
  "https://leader.example.com/api/branches/rename-logs/open"`}</code
    ></pre>

  <h2 id="concurrency">Recover a rejected save</h2>
  <p>
    Send the last revision you read in <code>x-smeltr-base-commit</code> for every configuration
    write. The revision covers the branch, so an unrelated save can invalidate it. On a stale write,
    <code>conflict.base</code>
    identifies your revision and <code>conflict.now</code> identifies the new tip. If the branch
    disappeared, <code>now</code> can be absent. Keep your proposed JSON until you have compared it with
    a fresh read.
  </p>
  <h2 id="files">Read a file that failed to load</h2>
  <p>
    Start with <code>GET /api/areas/&#123;area&#125;/unreadable</code>. Each path it returns starts
    with
    <code>shared/</code> or <code>groups/ID/</code>. The file’s area is <code>shared</code> or that
    ID. Use that area and the rest of the path in
    <code>GET /api/areas/&#123;area&#125;/files/&#123;path&#125;</code>, which returns
    <code>path</code>, <code>text</code> and the commit read. Keep the directory separators in the
    relative path. To repair it on a branch, PUT a JSON object with the corrected
    <code>text</code>
    string to the same path with <code>?branch=</code> and the base header. Read the area again to check
    that it loads.
  </p>
  <p><a href="/docs/api/routes#configuration">Related methods and paths</a></p></GuideLayout
>
