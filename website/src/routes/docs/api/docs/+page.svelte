<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'search', title: 'Find a section for this build' },
    { id: 'read', title: 'Read by path and heading ID' },
    { id: 'agent', title: 'Inspect an agent conversation' },
  ];
</script>

<GuideLayout
  title="Documentation and agents"
  description="Search the documentation shipped with the leader and read conversation history."
  {sections}
  ><h1>Documentation and agents</h1>
  <p>Search the documentation shipped with the leader and read conversation history.</p>
  <h2 id="search">Find a section for this build</h2>
  <p>
    Use the leader’s copy of the documentation when the installed version differs from the website. <code
      >GET /api/docs</code
    >
    returns <code>pages</code>, each with a <code>path</code>, <code>title</code> and
    <code>headings</code>. With <code>q</code>, the response instead contains <code>hits</code> for sections
    matching every query word. You don't need to sign in or use an API key.
  </p>
  <pre><code
      >{'curl -sS -G "https://leader.example.com/api/docs" --data-urlencode "q=worker group" | jq \'.hits\'\ncurl -sS "https://leader.example.com/api/docs" | jq \'.pages[] | {path,title}\' '}</code
    ></pre>
  <h2 id="read">Read by path and heading ID</h2>
  <p>
    Use a returned path unchanged. <code>GET /api/docs/page</code> requires <code>path</code>. The
    first call returns the introduction in <code>text</code> and a list of headings. Choose an
    <code>id</code>
    from that list as <code>section</code> to read the corresponding text.
  </p>
  <pre><code
      >{'path=REPLACE_WITH_PAGE_PATH\ncurl -sS -G "https://leader.example.com/api/docs/page" --data-urlencode "path=$path" | jq \'.headings\'\nsection=REPLACE_WITH_HEADING_ID\ncurl -sS -G "https://leader.example.com/api/docs/page" --data-urlencode "path=$path" --data-urlencode "section=$section" | jq -r \'.text\' '}</code
    ></pre>
  <h2 id="agent">Inspect an agent conversation</h2>
  <p>
    <code>GET /api/agent/models</code> returns <code>models</code> and the configured
    <code>default</code>. A 409 can indicate that agents are disabled or unconfigured. A 502 means
    the upstream request failed.
  </p>
  <p>
    List your conversations with <code>GET /api/agent/conversations</code>. Read one with
    <code>GET /api/agent/conversations/&#123;id&#125;</code>. For example,
    <code>?from=0&amp;to=3</code>
    requests the first three turns. The end is exclusive. Supply <code>since</code> with the number
    already held for incremental reads, or search with <code>q</code> and use <code>skip</code> to page
    past newer hits.
  </p>
  <p><a href="/docs/api/routes#docs">Related methods and paths</a></p></GuideLayout
>
