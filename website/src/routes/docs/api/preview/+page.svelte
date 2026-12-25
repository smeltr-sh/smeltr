<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  const sections = [
    { id: 'paste', title: 'Hold test records' },
    { id: 'rows', title: 'Read the rows' },
    { id: 'run', title: 'Preview a pipeline' },
    { id: 'finish', title: 'Save or discard' },
  ];
</script>

<GuideLayout
  title="Captures and previews"
  description="Use synthetic records to exercise a pipeline before saving a sample."
  {sections}
  ><h1>Captures and previews</h1>
  <p>
    Use synthetic records to exercise a pipeline before saving a sample. <a href="/docs/api#key"
      >Set up the curl helper</a
    > before running the examples.
  </p>
  <h2 id="paste">Hold test records</h2>
  <p>
    With Viewer access, send a group ID and an array of record objects to <code
      >POST /api/captures/paste</code
    >. An optional <code>source</code> identifies the source they represent. Use synthetic data and the
    same account for the entire preview. Replace the group and pipeline IDs with ones you can read.
  </p>
  <p>
    Save any records you still need before you paste. An account holds one capture at a time.
    Pasting replaces it, even if it is still running or belongs to another group.
  </p>
  <pre><code
      >{'group=payments\npipeline=parse-logs\narea="https://leader.example.com/api/areas/$group"\npayload=$(jq -n --arg group "$group" \'{group:$group,records:[{message:"test",status:200}]}\')\nsession=$(smeltr --json "$payload" "https://leader.example.com/api/captures/paste" | jq -er \'.capture.session\')'}</code
    ></pre>
  <p>
    <code>GET /api/captures/&#123;session&#125;</code> reports <code>capture.done</code> and the
    count in
    <code>capture.records</code>. For a live capture, POST to
    <code>/api/captures/&#123;session&#125;/stop</code> to finish early and retain the rows.
  </p>
  <h2 id="rows">Read the rows</h2>
  <p>
    <code>GET /api/captures/&#123;session&#125;/records</code> returns <code>columns</code> and
    <code>rows</code>. A column that has a <code>value</code> has that value in every row, and the
    rows leave it out. A row’s <code>values</code> are for the other columns, in order. A missing
    field appears as null. On the next read, send the number of rows already held as
    <code>after</code>
    and echo the last <code>order</code>. If the response starts at <code>from</code> zero, replace
    your local rows to avoid duplicates. Match the columns by <code>name</code>, because the
    columns, and which of them have a <code>value</code>, can differ between answers.
  </p>
  <h2 id="run">Preview a pipeline</h2>
  <p>
    Send the complete configuration as a JSON <em>string</em> in <code>config</code>. The example
    uses jq’s <code>tojson</code> to encode it once. Supply the finished session as
    <code>capture</code>
    or an existing sample ID as <code>sample</code>. Set <code>pipeline</code> explicitly because omitting
    it selects the first pipeline.
  </p>
  <pre><code
      >{'smeltr "$area" > area.json\njq -e --arg pipeline "$pipeline" --arg capture "$session" \'\n  .config | select(. != null) |\n  {config:tojson, pipeline:$pipeline, capture:$capture, attribution:true}\n\' area.json > preview.json\nsmeltr --json @preview.json "$area/preview/pipeline"'}</code
    ></pre>
  <p>
    Read <code>rows</code> for output and inspect <code>warnings</code> for potential configuration
    mistakes. On failure, use <code>stage</code> with <code>errors</code> to locate the problem. An
    optional Boolean expression in <code>filter</code> narrows the output. Compare the returned row
    count with <code>unfiltered</code>. Turn off <code>attribution</code> when you no longer need to trace
    changes to individual steps.
  </p>
  <h2 id="finish">Save or discard</h2>
  <p>
    To discard temporary data, send <code>DELETE /api/captures/&#123;session&#125;</code>. To keep
    it instead, an Editor can POST to <code>/api/areas/&#123;area&#125;/samples?branch=...</code> with
    the base commit header and a body like the one below. Replace the session placeholder. A successful
    save commits the sample and releases the session.
  </p>
  <pre><code>{'{"capture":"SESSION_ID","id":"success","name":"Successful request"}'}</code></pre>
  <p><a href="/docs/api/routes#preview">Related methods and paths</a></p></GuideLayout
>
