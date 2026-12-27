<script lang="ts">
  import { highlight } from '#lib/highlight/highlight.ts';
  import GuideLayout from '#lib/components/GuideLayout.svelte';
  import ProductScreenshot from '#lib/components/ProductScreenshot.svelte';
  import WorkflowDiagram from '#lib/components/WorkflowDiagram.svelte';

  const sections = [
    { id: 'how', title: 'How schemas work' },
    { id: 'why', title: 'What schemas get you' },
    { id: 'add', title: 'Add a schema' },
    { id: 'ecs', title: 'Read ECS' },
    { id: 'ocsf', title: 'Read an OCSF class' },
    { id: 'otlp', title: 'Make one from an OpenTelemetry signal' },
    { id: 'csv', title: 'Read a CSV of fields' },
    { id: 'produces', title: 'Hold a pipeline to a schema' },
    { id: 'comments', title: 'Show descriptions in your tables' },
    { id: 'fields', title: "Fill in a schema's fields" },
    { id: 'findings', title: 'Read the findings' },
    { id: 'export', title: 'Export an Elasticsearch mapping' },
  ];
</script>

<GuideLayout
  title="Schemas"
  description="Hold pipelines to the fields the tools downstream expect, read ECS or OCSF, and export an Elasticsearch mapping."
  {sections}
>
  <h1>Schemas</h1>
  <p class="lede">
    A schema is a contract for the records a pipeline writes. It tells you about a missing or
    mistyped field before it reaches a dashboard.
  </p>

  <h2 id="how">How schemas work</h2>
  <p>
    A schema lists fields, their types, and whether each is required, recommended or optional. It
    sits between a pipeline and what reads its records.
  </p>
  <WorkflowDiagram kind="schemas" />
  <p>A pipeline names the schemas it produces.</p>

  <h2 id="why">What schemas get you</h2>
  <ul>
    <li>
      <strong>You know before a dashboard breaks.</strong> Dashboards and detections are built on field
      names. A schema tells you when a pipeline stops writing one.
    </li>
    <li>
      <strong>You see it while you edit.</strong> A sample run marks a missing field before the change
      deploys.
    </li>
    <li>
      <strong>Reviewers see it too.</strong> A change lists the pipelines that no longer fit their schemas.
    </li>
    <li>
      <strong>If you send to Elasticsearch, it gets the right types.</strong> The exported mapping
      sets each field's type, such as <code>ip</code> for an address, so Elasticsearch does not guess.
    </li>
  </ul>

  <h2 id="add">Add a schema</h2>
  <ol>
    <li>Work on your draft branch.</li>
    <li>
      Open Build → Resources → Schemas and choose <strong>+ Add schema</strong>.
    </li>
    <li>Choose how it starts, and its file if it reads one.</li>
    <li>Select <strong>Add</strong>, then <strong>Save</strong>.</li>
  </ol>
  <ul>
    <li><strong>ECS</strong> reads the Elastic Common Schema, built in or from a file.</li>
    <li>
      <strong>OCSF</strong> reads one class of the Open Cybersecurity Schema Framework, built in or from
      a file.
    </li>
    <li><strong>CSV of fields</strong> reads a CSV file with a row per field.</li>
    <li><strong>JSON Schema</strong> takes a JSON Schema you paste or upload.</li>
    <li>
      <strong>Import</strong> runs one of your pipelines over a file in any other format. Each
      record the pipeline writes becomes a field: <code>field</code> and <code>type</code>, and
      optionally
      <code>requirement</code>, <code>description</code> and <code>elasticsearch</code>. A
      <code>requirement</code> is <code>required</code>, <code>recommended</code> or
      <code>optional</code>. A field with none is optional.
    </li>
    <li><strong>Empty schema</strong> starts with no fields.</li>
  </ul>
  <ProductScreenshot
    source="schema-add"
    height={1800}
    crop={{ x: 600, y: 440, width: 1680, height: 920 }}
    alt="The Add schema dialog: Empty schema, CSV of fields, JSON Schema, Import, ECS and OCSF."
    caption="Each way a schema can start."
  />
  <p>
    Select a schema's field count to open its fields. Choose each field's requirement in the table,
    or edit the schema with <strong>Edit JSON</strong>. A starred field is required, and one marked
    ° is recommended. A schema in
    <code>shared/</code> can be named by every worker group.
  </p>

  <h2 id="ecs">Read ECS</h2>
  <p>
    Choose <strong>ECS</strong>. It reads the ECS release built into Smeltr, which the choice names.
    For another release, choose <strong>Upload a file</strong> and the <code>fields.csv</code> or
    <code>ecs_flat.yml</code> under the
    <a href="https://github.com/elastic/ecs/tree/main/generated"><code>generated/</code></a> folder
    of the <a href="https://github.com/elastic/ecs">ECS repository</a>, at that release. Each field
    keeps the Elasticsearch type ECS gives it, such as <code>ip</code> for an address.
  </p>
  <p>
    Under <strong>Requirements</strong>, choose whose rules the fields follow.
    <strong>ECS</strong> requires <code>@timestamp</code> and <code>ecs.version</code>, and
    recommends
    <a href="https://www.elastic.co/guide/en/ecs/current/ecs-guidelines.html#_ecs_field_levels"
      >ECS's core fields</a
    >. <strong>Elastic Security</strong> requires <code>@timestamp</code>, <code>ecs.version</code>,
    <code>event.kind</code>, <code>event.category</code> and <code>event.type</code>. It recommends
    the other fields its
    <a href="https://www.elastic.co/guide/en/security/current/siem-field-reference.html"
      >field reference</a
    >
    lists, such as <code>host.name</code> and <code>source.ip</code>. Choose Elastic Security if the
    records feed Elastic Security.
  </p>

  <h2 id="ocsf">Read an OCSF class</h2>
  <ol>
    <li>
      Choose <strong>OCSF</strong>, then the release the tools downstream read. Smeltr has more than
      one built in and starts on the newest. For a release it does not have, choose
      <strong>Upload a file</strong>, then the
      <a href="https://github.com/ocsf/ocsf-schema">OCSF schema</a> for that release, compiled into
      one file with
      <a href="https://pypi.org/project/ocsf-schema-compiler/"><code>ocsf-schema-compiler</code></a
      >: <code>ocsf-schema-compiler ocsf-schema &gt; schema.json</code>.
    </li>
    <li>Choose the <strong>Class</strong>, such as <strong>Authentication</strong>.</li>
    <li>
      If the class takes profiles, tick the <strong>Profiles</strong> your records name. A profile,
      such as Host or Cloud, adds fields to the class, and OCSF applies it only to a record that
      names it in
      <code>metadata.profiles</code>. With any profile ticked, the schema requires
      <code>metadata.profiles</code>. Leave them all unticked if your records name none.
    </li>
    <li>
      Leave <strong>Depth</strong> at 2 and <strong>Include fields that are</strong> at required and recommended.
      That is the list OCSF asks a producer to fill. Add optional, or a greater depth, only if your pipeline
      fills those fields.
    </li>
  </ol>
  <ProductScreenshot
    source="schema-ocsf"
    height={1800}
    crop={{ x: 608, y: 341, width: 1664, height: 1118 }}
    alt="The New schema from an OCSF class dialog: OCSF 1.9.0 built in, the Network Activity class, the Host profile ticked, depth 2, and required and recommended checked."
    caption="An OCSF class with the Host profile, read two levels deep, with the fields OCSF requires or recommends."
  />
  <p>Add a schema for each class you send.</p>

  <h2 id="otlp">Make one from an OpenTelemetry signal</h2>
  <p>
    Choose <strong>OTLP</strong> and the <strong>Signal</strong>: logs, metrics or traces. The
    schema holds that signal's records as the
    <a href="/docs/sources/otlp-receiver#records">OTLP receiver</a>
    gives them, and the <code>resource</code> and <code>scope</code> the
    <a href="/docs/destinations/otlp#records">OTLP destination</a> reads. A span's
    <code>traceId</code> and <code>spanId</code> and a metric data point's <code>type</code> are required,
    since the destination refuses a record without them. Every other field is optional.
  </p>
  <p>
    Choose this schema in the pipeline's Produces bar, and the editor offers its fields and says
    which ones the rows still lack.
  </p>

  <h2 id="csv">Read a CSV of fields</h2>
  <p>
    Choose <strong>CSV of fields</strong> and the file. The file needs a header row. Choose the column
    that holds each field's name and the one that holds its type. Columns for its requirement (required,
    recommended or optional, or yes and no), description, example value and Elasticsearch type are optional.
    If a type value is not one Smeltr knows, choose how to read it.
  </p>
  <ProductScreenshot
    source="schema-csv"
    height={1800}
    crop={{ x: 606, y: 352, width: 1668, height: 1100 }}
    alt="The New schema from a CSV of fields dialog: the columns for field, type, requirement and description, and how each type reads."
    caption="A CSV of fields, with the column each part comes from and how each type reads."
  />

  <h2 id="produces">Hold a pipeline to a schema</h2>
  <p>
    Open the pipeline. In the <strong>Produces</strong> bar under its name, choose
    <strong>+ add schema</strong>. If you add multiple, the pipeline must write the required fields
    for all of them, though not necessarily in the same record.
  </p>
  <ProductScreenshot
    source="schema-produces"
    height={1800}
    crop={{ x: 460, y: 418, width: 2384, height: 1066 }}
    alt="The logins pipeline produces Login. A sample run shows one schema finding, and activity_id as a missing column required by Login."
    caption="The pipeline produces Login. Its rows lack activity_id, which Login requires."
  />

  <h2 id="comments">Show descriptions in your tables</h2>
  <p>
    Describe a field in a schema, and add the schema to the pipeline that writes the table. Smeltr
    then makes the description the comment of that column in an Iceberg or Delta table.
  </p>
  <p>
    To describe a field in one pipeline only, open a record in the pipeline editor and click the
    description beside the field. If the field has none, point at the field and click
    <strong>+ describe</strong>. If the pipeline has no route to the table yet, add one first. Your
    text takes the place of the schema's. In a Code step, set
    <code>__destination.columnDescriptions</code>:
  </p>
  <pre><code
      >{@html highlight(
        '__destination.columnDescriptions.risk_score = "Risk from 0 to 100";',
      )}</code
    ></pre>
  <p>
    To describe the table itself, set <code>__destination.tableDescription</code> in the pipeline. Smeltr
    makes it the table's comment:
  </p>
  <pre><code>{@html highlight('__destination.tableDescription = "One row for each login";')}</code
    ></pre>
  <ul>
    <li>
      Keep <code>evolveSchema</code> on in the destination. With it off, Smeltr adds no comments.
    </li>
    <li>
      To change a comment that a table or column already has, use your query engine. Smeltr never
      changes it, even if you edit the description.
    </li>
    <li>
      To have Smeltr write the new description, clear the comment in your query engine. Smeltr fills
      it in the next time it opens the table, such as after a worker restarts.
    </li>
    <li>
      To leave a column without a comment, remove its field's description from every pipeline that
      writes the table, and from every schema those pipelines produce. Then clear the comment.
    </li>
    <li>
      To leave a table without a comment, remove <code>__destination.tableDescription</code> from every
      pipeline that writes it. Then clear the comment.
    </li>
    <li>
      If two of the pipeline's schemas describe one field, the column gets the description from the
      schema listed first in the <strong>Produces</strong> bar.
    </li>
    <li>
      If your catalog refuses a long description, shorten it. Until then, Smeltr logs a warning and
      adds no comments to the table.
    </li>
  </ul>
  <h2 id="fields">Fill in a schema's fields</h2>
  <p>
    While you build the pipeline, its name boxes offer the fields of the schemas it produces. Type
    in a field name, such as an eval step's target. The list shows one level at a time, each field
    with its type and requirement. The field you highlight shows in full beside it: its description,
    an example and its Elasticsearch type.
  </p>
  <ProductScreenshot
    source="schema-name-box"
    height={1800}
    crop={{ x: 500, y: 800, width: 1820, height: 850 }}
    alt="An eval step's target box with user. typed. The list shows Login's three fields under user, and the highlighted user.name in full beside it."
    caption="Login's fields under user, with user.name in full beside the list."
  />
  <p>
    <strong>Fields</strong>, above the records, lists the same fields. Choose
    <strong>Not set</strong> for those the rows still lack, and <strong>+ assign</strong> to write one
    in an eval step.
  </p>

  <h2 id="findings">Read the findings</h2>
  <p>
    Run a sample in the pipeline editor. The Produces bar says <strong>the rows fit</strong>, or how
    many findings there are. A field a schema requires and the records lack shows as a column of its
    own, marked with the schema that requires it.
  </p>
  <p>
    In review, the change's <strong>Schemas</strong> tab lists the findings by pipeline, with the step
    that wrote each field. It shows only what the change adds. None of them block the deploy.
  </p>
  <p>
    A recommended field the records lack is not a finding. The editor tells you of it under the
    steps, and the bar still says <strong>the rows fit</strong>. In review, that note comes after
    the pipeline's findings.
  </p>
  <ProductScreenshot
    source="schema-review"
    height={1800}
    crop={{ x: 446, y: 410, width: 980, height: 520 }}
    alt="A change's Schemas tab with a finding for the logins pipeline, and a field Login recommends."
    caption="A finding in review: fields Login requires. Below it, a field Login recommends."
  />

  <h2 id="export">Export an Elasticsearch mapping</h2>
  <p>
    Open a schema's fields and choose <strong>Export Elasticsearch mapping</strong>. Load it into
    the index template of the indexes the pipeline writes to. <strong>Export JSON Schema</strong> gives
    the same fields to other tools.
  </p>
  <p>
    Each field maps to the Elasticsearch type that matches its Smeltr type. To change one, set
    <strong>Fields shown as</strong> to <strong>Elasticsearch</strong> and choose its type, such as
    <code>ip</code> for an address held as a string. Save the change.
  </p>
  <ProductScreenshot
    source="schema-elasticsearch"
    height={1800}
    crop={{ x: 460, y: 540, width: 2380, height: 1260 }}
    alt="The ecs schema's fields searched for .ip and shown as Elasticsearch, each address field mapped as ip."
    caption="The ECS schema maps its address fields as ip. Search narrows the fields to the ones you want."
  />
</GuideLayout>
