<script lang="ts">
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import ConnectorIndex from '#lib/components/ConnectorIndex.svelte';
  import SettingsTable from '#lib/components/SettingsTable.svelte';
  import { stepPages } from '#lib/docs-nav/nav.ts';
  import { STEPS, kind } from '#lib/step-reference.ts';
  const sections = [
    { id: 'kinds', title: 'Kinds' },
    { id: 'how-it-works', title: 'How it works' },
    { id: 'settings', title: 'Settings' },
    { id: 'create', title: 'Add a step' },
    { id: 'verify', title: 'Verify' },
    { id: 'performance', title: 'Performance tips' },
    { id: 'troubleshooting', title: 'Troubleshooting' },
    { id: 'see-also', title: 'See also' },
  ];
  const entries = stepPages.map(({ href, title }) => {
    const type = href.split('/').at(-1) ?? '';
    return { id: type, type, name: title, summary: kind(STEPS, type).summary, href };
  });
</script>

<GuideLayout
  title="Pipeline steps"
  description="What a pipeline step is, every kind of step, the settings all steps share, and how to add and test one."
  {sections}
>
  <h1>Pipeline steps</h1>
  <p class="lede">
    A pipeline is a list of steps. Each step reads and changes the records that reach it, in order.
    Each kind of step has a page of its own.
  </p>

  <h2 id="kinds">Kinds</h2>
  <ConnectorIndex {entries} />

  <h2 id="how-it-works">How it works</h2>
  <p>
    Each record goes through the steps from first to last. A step sees what the steps before it
    wrote. A record a <a href="/docs/steps/drop">Drop</a> step removes goes no further, and an
    <a href="/docs/steps/unroll">Unroll</a> step turns one record into several.
  </p>
  <p>
    A step's <code>filter</code> selects the records it processes: where the filter is false or
    null, the record passes the step unchanged. An <a href="/docs/steps/if">If</a> step selects records
    for a whole list of steps, and gives the other records a list of their own. The pipeline skips a disabled
    step.
  </p>
  <p>
    A value a step cannot read or compute throws an exception on its record, such as a parse or math
    exception. The route's or the worker group's
    <a href="/docs/routing/exceptions#answers">exception answers</a> decide what happens to the record.
  </p>

  <h2 id="settings">Settings</h2>
  <p>A step is one entry of its pipeline's steps. Every step takes an <code>id</code>:</p>
  <SettingsTable settings={STEPS.common} />
  <p>Every step but If and Comment also takes these:</p>
  <SettingsTable settings={STEPS.shared ?? []} />

  <h2 id="create">Add a step</h2>
  <ol>
    <li>Select the worker group and work on a branch.</li>
    <li>
      Open the pipeline, click <strong>+ step</strong>, and choose the step type.
    </li>
    <li>
      Fill in its settings, choose a sample, and click <strong>Run now</strong> to preview the output.
    </li>
    <li>Save the pipeline, then <a href="/docs/review">review and deploy</a>.</li>
  </ol>

  <h2 id="verify">Verify</h2>
  <p>
    Once the preview is right, show the fields that matter with <strong>Fields</strong>, narrow the
    rows with the find box, and choose <strong>Lock this as a test</strong>. The test checks those
    fields on those rows, and whether each row is dropped, and nothing else, so an edit elsewhere
    leaves it passing. A sample can carry several tests, each checking its own fields and rows.
  </p>
  <p>
    Build → Resources → Tests runs every test again. A failing test names the row and the field,
    what it expected and what it got. <strong>Open</strong> shows a test where it was locked, on its
    sample with the fields and rows it checks, and <strong>Lock this test again</strong> locks what is
    on screen in its place. The sample menu in the pipeline editor lists the pipeline's tests above its
    samples, so you can open one from there too.
  </p>
  <ProductScreenshot
    source="build-tests"
    height={1800}
    crop={{ x: 0, y: 0, width: 2880, height: 960 }}
    alt="Tests page with two passing firewall pipeline tests, each listing the fields it checks on 10 rows."
    caption="Each test lists what it covers and the fields it checks."
  />

  <h2 id="performance">Performance tips</h2>
  <p>
    Start with the step that takes the most time. On the <a href="/docs/map#panel">Map</a>, select
    the pipeline and open <strong>Steps</strong> to see each step's share of the time. Then follow the
    tips for that step:
  </p>
  <ul>
    <li><a href="/docs/steps/parser#performance">Parser</a></li>
    <li><a href="/docs/steps/lookup#performance">Lookup</a></li>
    <li><a href="/docs/steps/unroll#performance">Unroll</a></li>
    <li><a href="/docs/steps/code#performance">Code</a></li>
    <li><a href="/docs/steps/eval#performance">Eval</a></li>
    <li><a href="/docs/steps/if#performance">If</a></li>
    <li><a href="/docs/steps/drop#performance">Drop</a></li>
    <li><a href="/docs/steps/remove#performance">Remove</a></li>
  </ul>

  <h2 id="troubleshooting">Troubleshooting</h2>
  <dl>
    <dt><strong>A step changes nothing</strong></dt>
    <dd>Check that it is not disabled and that its filter is true on the sample's records.</dd>
    <dt><strong>A save shows an error on a step</strong></dt>
    <dd>
      The pipeline is saved. The error shows on the step and names what is wrong, such as an If
      condition that is not a bool. Fix the step before you deploy. If you deploy with the error,
      Deploy asks you to confirm first and says what the error affects.
    </dd>
  </dl>

  <h2 id="see-also">See also</h2>
  <ul>
    <li><a href="/docs/code-reference">Language reference</a></li>
    <li><a href="/docs/first-pipeline">Build a first pipeline</a></li>
    <li><a href="/docs/routing/exceptions#answers">Exception answers</a></li>
  </ul>
</GuideLayout>

<style>
  dd {
    margin: 0.35rem 0 1.25rem;
  }
</style>
