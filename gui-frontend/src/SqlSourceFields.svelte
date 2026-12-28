<!--
  An SQL source's own fields, PostgreSQL's or MySQL's: where it connects, the query, and Run. Run
  is a capture of the source as it stands on the page, read by a worker in its group, which answers with the query's
  columns, its first rows and what the database plans for a poll. How rows are found and which
  columns become fields follow from that answer, so a source that has neither shows them only once
  Run has answered. The statement smeltr runs is the leader's, built as a poll builds it.
-->
<script lang="ts">
  import { Latest } from './latest.svelte';
  import Button, { BUSY } from './Button.svelte';
  import { unreported } from './errors.svelte';
  import Field from './Field.svelte';
  import InlineError from './InlineError.svelte';
  import Advanced from './Advanced.svelte';
  import SqlConnectionFields from './SqlConnectionFields.svelte';
  import ValidatedField from './ValidatedField.svelte';
  import SourceColumns, { shownColumns } from './SourceColumns.svelte';
  import { ColumnRun, RUN_ROWS, seconds } from './columnRun.svelte';
  import { highlight } from '../../website/src/lib/highlight/highlight';
  import { mintSampleId } from './ids';
  import {
    errorText,
    LIMITS,
    saveCapture,
    sqlStatement,
    type SourceDto,
    type SqlColumn,
    type SqlStatementsResult,
  } from './api';
  import {
    bindNotes,
    canOrder,
    DEFAULT_SETTLE_SECS,
    afterRun,
    highlightSql,
    uniqueInResult,
    MODES,
    setPosition,
    roleOf,
    suggestMode,
    switchMode,
    tieBreak,
    type ModeType,
  } from './sql';
  import LimitedInput from './LimitedInput.svelte';

  type SqlSource = Extract<SourceDto, { type: 'postgres' | 'mysql' }>;

  let {
    source,
    readAt,
    onsaved,
  }: {
    source: SqlSource;
    /** The commit the page read its sources at. A sample is saved against it, so its commit follows that one. */
    readAt?: string | null;
    /** Told the sample's commit, which the page's next save is made against: nothing else moved the branch. */
    onsaved?: (commit: string) => void;
  } = $props();
  /** The port the database listens on when none is named. */
  const defaultPort = $derived(source.type === 'mysql' ? 3306 : 5432);

  // The statement follows every edit. Asked again once typing pauses, and an answer that arrives after a later
  // question is dropped.
  let statements: SqlStatementsResult | null = $state(null);
  const composing = new Latest();
  $effect(() => {
    const body = JSON.stringify(source);
    const timer = setTimeout(() => {
      void composing.ask(
        () => sqlStatement(JSON.parse(body) as SourceDto),
        (res) => (statements = res),
        () => (statements = null),
      );
    }, 300);
    return () => clearTimeout(timer);
  });

  const run = new ColumnRun('Run', (found) => {
    const columns = uniqueInResult(found);
    const next = afterRun(source.fields, source.mode, columns);
    if (next.fields !== source.fields) {
      source.fields = next.fields;
      source.mode = next.mode;
    }
    return columns;
  });
  let ran = $derived(run.ran);
  let columns = $derived(run.columns);

  /** What Run's verdict holds for: the query, mode and connection it ran. */
  const runKey = () =>
    JSON.stringify([
      source.query,
      source.mode,
      source.host,
      source.port,
      source.database,
      source.user,
      source.tls,
      source.certificate,
      source.trustedAuthorities,
      source.trustPublic,
    ]);

  async function startRun() {
    sampled = '';
    await run.read($state.snapshot(source) as SourceDto, runKey());
  }

  /** Whether the choices that follow from Run are shown: Run has answered, or the source already has them. */
  let opened = $derived(columns.length > 0 || source.fields.length > 0);
  let positional = $derived(
    source.mode.type === 'incrementing' || source.mode.type === 'updatedAt',
  );

  let shown: SqlColumn[] = $derived(shownColumns(columns, source.fields));
  let suggested = $derived(columns.length > 0 ? suggestMode(columns) : undefined);

  const typeOf = (name: string) => source.fields.find((f) => f.name === name)?.type;

  function pickMode(type: ModeType) {
    if (type !== source.mode.type) source.mode = switchMode(source.mode, type, shown);
  }

  let orderable = $derived(shown.filter(canOrder));
  let positionColumn = $derived(
    positional && 'position' in source.mode ? source.mode.position[0] : undefined,
  );
  let positionIsTime = $derived(
    shown.find((c) => c.name === positionColumn)?.suggested === 'datetime',
  );
  /** Whether the position needs a column that tells apart rows sharing its value: when Run found it not unique,
   * or before any Run, when the source names one. */
  let needsTie = $derived.by(() => {
    if (positionColumn === undefined) return false;
    const found = columns.find((c) => c.name === positionColumn);
    return found ? !found.unique : 'position' in source.mode && source.mode.position.length > 1;
  });

  /** The last row Run read, by column: what a poll after it would bind. */
  let lastRow = $derived.by(() => {
    const row = ran?.rows.at(-1);
    return row ? Object.fromEntries(columns.map((c, i) => [c.name, row[i]])) : undefined;
  });
  let startText = $derived(
    'start' in source.mode
      ? source.mode.start === 'from'
        ? String(source.mode.startFrom ?? '')
        : (source.mode.start ?? 'now')
      : undefined,
  );

  /** The record the pipeline gets from Run's first row: the declared fields, as Run read them. */
  let firstRecord = $derived.by(() => {
    const row = ran?.rows[0];
    if (!row) return undefined;
    const record: Record<string, unknown> = {};
    columns.forEach((c, i) => {
      if (typeOf(c.name) !== undefined) record[c.name] = row[i];
    });
    return record;
  });

  /** Whether the verdict is the plan of the poll the page shows: nothing it depends on changed since Run. */
  let checked = $derived(ran !== null && ran.of === runKey());

  let sampled = $state('');
  let saving = $state(false);
  async function saveSample() {
    if (!run.capture.session) return;
    saving = true;
    run.error = '';
    try {
      const res = await saveCapture(run.capture.session, mintSampleId(), source.id, {
        base: readAt,
      });
      if (!res.ok) run.error = errorText(res.errors) || 'Could not save the rows.';
      else {
        // Without a read commit the save was checked against nothing, so it says nothing of what else moved.
        if (res.commit && readAt) onsaved?.(res.commit);
        run.capture.release();
        sampled = source.id;
      }
    } catch (e) {
      run.error = unreported(e);
    } finally {
      saving = false;
    }
  }
</script>

<SqlConnectionFields value={source} {defaultPort} farEnd="source">
  {#snippet userHelp()}
    A user that can only read. smeltr runs only a <code>SELECT</code> or a <code>WITH</code>, in a
    read-only transaction, but the database is what enforces it.
  {/snippet}
</SqlConnectionFields>

<Field required field="query" label="query" group>
  {#snippet help()}
    Yours, run as written inside smeltr's own statement. Leave out <code>ORDER BY</code> and
    <code>LIMIT</code>: the statement orders by the position and sets the batch size. A
    <code>SELECT</code> or a <code>WITH</code>, as the database accepts it.
  {/snippet}
  <ValidatedField
    bind:value={source.query}
    multiline
    rows={4}
    ariaLabel="query"
    required
    paint={(text: string) => highlightSql(text, source.type)}
    placeholder="SELECT event_id, occurred_at, user_name FROM auth.events"
  />
</Field>

{#snippet statement()}
  {#if statements && !statements.ok}
    <InlineError callout message={errorText(statements.errors)} />
  {:else if !statements?.first}
    <p class="dim">Type a query.</p>
  {:else if !opened}
    {#if statements.warning}<p class="banner callout warn">{statements.warning}</p>{/if}
    {#if statements.run}<pre class="statement">{@html highlightSql(
          statements.run.sql,
          source.type,
        )}</pre>{/if}
    <p class="dim">
      Your query, unchanged, inside smeltr's, limited to {RUN_ROWS} rows. Once you choose how new rows
      are found, the position test and the order join it here.
    </p>
  {:else}
    {@const poll = statements.later ?? statements.first}
    <div class="statement-box">
      <pre class="statement">{@html highlightSql(poll.sql, source.type)}</pre>
      {#if poll.binds.length > 0}
        <p class="bound">
          Bound {statements.later
            ? 'on each poll, from the last row sent'
            : 'from where the source starts'}:
          {bindNotes(poll, lastRow, startText, source.type).join(
            ', ',
          )}.{#if statements.later && statements.first.binds.length > 0}{' '}Before the first row,
            the start from value.{/if}
        </p>
      {/if}
      {#if statements.later}
        <details>
          <summary>The first poll, before any row is sent</summary>
          <pre class="statement">{@html highlightSql(statements.first.sql, source.type)}</pre>
          {#if statements.first.binds.length > 0}
            <p class="bound">
              Bound: {bindNotes(statements.first, undefined, startText, source.type).join(', ')}.
            </p>
          {/if}
        </details>
      {/if}
    </div>
    <p class="dim">
      Your query, unchanged, inside smeltr's. It follows the choices above. Run reads the result
      from the beginning, {RUN_ROWS} rows, and asks the database for the plan of a poll.
    </p>
  {/if}
{/snippet}

{#if !opened}
  <Field label="what smeltr runs instead" group>
    {@render statement()}
  </Field>
{/if}

<div class="run">
  <Button
    type="button"
    class={opened ? undefined : 'primary'}
    onclick={() => void startRun()}
    disabled={run.running ? BUSY : ''}
  >
    {run.running ? 'Running…' : 'Run'}
  </Button>
  {#if run.running}
    <Button type="button" onclick={() => void run.capture.stop()}>Stop</Button>
  {/if}
  <span class="dim">
    {#if run.running}
      {run.progress}
    {:else if ran}
      Ran on worker {ran.worker || '?'} in group {run.group} · {ran.rows.length} rows · {seconds(
        ran.ms,
      )}{run.capture.status?.stopped ? ' · stopped' : ''}
    {:else if run.failed && run.error}
      Ran on worker {run.failed.worker || '?'} in group {run.group} · failed after {seconds(
        run.failed.ms,
      )}
    {:else}
      Runs that, on a worker in {run.group ? `group ${run.group}` : 'the group'}.
    {/if}
  </span>
</div>
{#if run.error}
  <InlineError callout>
    <strong>Run failed.</strong>
    {run.error}{#if run.failed?.worker}{' '}(worker {run.failed.worker}{source.user
        ? `, as ${source.user}`
        : ''}){/if}. The query and the connection stay as they were; fix and run again.
  </InlineError>
{/if}

{#if opened}
  <Field field="mode" label="how rows are found" group>
    {#snippet help()}
      Cheapest first: each one down costs the database and the leader more, so the first that fits
      your data is the one to pick.
    {/snippet}
    <span class="uppercase-label">cheapest first</span>
    <div class="modes" role="radiogroup">
      {#each MODES as m (m.type)}
        {@const on = source.mode.type === m.type}
        <div class="mode" class:on>
          <label class="mode-head">
            <input
              type="radio"
              name="mode-{source.id}"
              checked={on}
              onchange={() => pickMode(m.type)}
            />
            <span class="mode-name">
              {m.name}
              {#if suggested?.type === m.type}<span class="suggested uppercase-label"
                  >suggested from the result</span
                >{/if}
              <span class="meter" title="cost {m.level} of 4" data-level={m.level}>
                {#each [1, 2, 3, 4] as step (step)}<i class:lit={step <= m.level}></i>{/each}
              </span>
            </span>
            <span class="mode-what">{m.what}</span>
            <span class="mode-cost">{m.cost}</span>
          </label>
          {#if on}
            <div class="mode-body">
              {#if source.mode.type === 'incrementing' || source.mode.type === 'updatedAt'}
                {@const mode = source.mode}
                <Field
                  field="mode.position"
                  label={mode.type === 'incrementing' ? 'incrementing column' : 'updated at column'}
                  help={suggested &&
                  'position' in suggested &&
                  suggested.position[0] === mode.position[0]
                    ? 'Picked for you from the columns the query returned.'
                    : undefined}
                >
                  <select
                    value={mode.position[0] ?? ''}
                    onchange={(e) => setPosition(mode, shown, e.currentTarget.value)}
                  >
                    {#if mode.position[0] === undefined}<option value="">choose a column</option
                      >{/if}
                    {#each orderable as c (c.name)}<option value={c.name}>{c.name}</option>{/each}
                  </select>
                </Field>
                {#if needsTie}
                  {@const tie = tieBreak(shown, mode.position[0])}
                  <Field
                    field="mode.position"
                    label="{mode.position[0]} repeats: tell rows apart by"
                  >
                    {#snippet help()}
                      A batch can end between two rows with the same <code>{mode.position[0]}</code
                      >. This column puts them in a fixed order, so the next poll resumes exactly
                      there. This is needed because {mode.position[0]} can repeat: it has no unique index.
                    {/snippet}
                    <span class="controls">
                      <select
                        value={mode.position[1] ?? ''}
                        onchange={(e) =>
                          (mode.position = [mode.position[0], e.currentTarget.value].filter(
                            Boolean,
                          ))}
                      >
                        <option value="">choose a column</option>
                        {#each shown.filter((c) => c.name !== mode.position[0]) as c (c.name)}
                          <option value={c.name}>{c.name}</option>
                        {/each}
                      </select>
                      {#if mode.position[1] === undefined && tie}
                        <button
                          type="button"
                          class="use"
                          onclick={() => (mode.position = [mode.position[0], tie])}
                          >Use {tie}</button
                        >
                      {/if}
                    </span>
                  </Field>
                {/if}
                {#if positionIsTime}
                  <Field optional field="mode.settleSecs" label="wait for late commits (seconds)">
                    {#snippet help()}
                      A poll reads only rows at least this far behind the database's clock, so a
                      transaction that commits late is still read.
                    {/snippet}
                    <LimitedInput
                      value={mode.settleSecs}
                      limit={{ min: 0, max: 2 ** 32 - 1, default: DEFAULT_SETTLE_SECS }}
                      onchange={(n) => (mode.settleSecs = n)}
                    />
                  </Field>
                {/if}
                <Field field="mode.start" label="start from">
                  {#snippet help()}
                    Where a source with no progress begins: now, the beginning, or a value you give.
                    A source with progress resumes from it.
                    {#if mode.start === 'from'}
                      {positionIsTime
                        ? 'The value is a time with its offset.'
                        : 'The value is an integer.'}
                    {/if}
                  {/snippet}
                  <span class="controls">
                    <select
                      value={mode.start ?? 'now'}
                      onchange={(e) => {
                        const v = e.currentTarget.value as 'now' | 'beginning' | 'from';
                        mode.start = v === 'now' ? undefined : v;
                        if (v !== 'from') mode.startFrom = undefined;
                      }}
                    >
                      <option value="now">now</option>
                      <option value="beginning">the beginning</option>
                      <option value="from">a value</option>
                    </select>
                    {#if mode.start === 'from'}
                      <input
                        type="text"
                        aria-label="start from value"
                        value={mode.startFrom ?? ''}
                        placeholder={positionIsTime ? '2026-10-01T00:00:00Z' : '0'}
                        oninput={(e) => {
                          const v = e.currentTarget.value.trim();
                          mode.startFrom =
                            v === ''
                              ? undefined
                              : !positionIsTime &&
                                  /^-?\d+$/.test(v) &&
                                  Number.isSafeInteger(Number(v))
                                ? Number(v)
                                : v;
                        }}
                      />
                    {/if}
                  </span>
                </Field>
              {:else if source.mode.type === 'comparing'}
                {@const mode = source.mode}
                <Field field="mode.key" label="key">
                  {#snippet help()}Tells rows apart: a column no two rows share.{/snippet}
                  <select
                    value={mode.key[0] ?? ''}
                    onchange={(e) => (mode.key = [e.currentTarget.value])}
                  >
                    {#if mode.key[0] === undefined}<option value="">choose a column</option>{/if}
                    {#each shown as c (c.name)}<option value={c.name}>{c.name}</option>{/each}
                  </select>
                </Field>
              {/if}
              <Field optional field="pollIntervalSecs" label="poll every (seconds)">
                <LimitedInput
                  value={source.pollIntervalSecs}
                  limit={LIMITS.pollIntervalSecs}
                  onchange={(n) => (source.pollIntervalSecs = n)}
                />
              </Field>
            </div>
          {/if}
        </div>
      {/each}
    </div>
  </Field>

  <Advanced label="Advanced" modified={source.batch !== undefined}>
    <Field optional field="batch" label="batch">
      {#snippet help()}
        The most rows one poll reads by a position, and the most a poll of every row may return.
      {/snippet}
      <LimitedInput
        value={source.batch}
        limit={LIMITS.sqlBatch}
        onchange={(n) => (source.batch = n)}
      />
    </Field>
  </Advanced>

  <SourceColumns
    bind:fields={source.fields}
    columns={shown}
    rows={ran?.rows ?? []}
    role={(name) => roleOf(source.mode, name)}
  >
    {#snippet help()}Names and types come from the database. ▾ changes a type or turns a column off.{/snippet}
  </SourceColumns>

  <Field label="what smeltr runs instead, on Run and on every poll" group>
    {@render statement()}
  </Field>

  {#if positional}
    <div class="run">
      <Button type="button" onclick={() => void startRun()} disabled={run.running ? BUSY : ''}
        >Run again</Button
      >
      {#if run.running}
        <Button type="button" onclick={() => void run.capture.stop()}>Stop</Button>
      {/if}
      <span class="dim">
        {checked ? "ran: the plan below is this poll's" : "checks this poll's plan; not run yet"}
      </span>
    </div>
    {#if !checked || !ran?.verdict}
      <p class="banner">
        This poll is not checked yet. Run again checks its plan and shows what it would read.
      </p>
    {:else if ran.verdict.type === 'indexed' && ran.verdict.indexes.length === 0}
      <p class="banner good">
        Each poll reads the table in full; this is fine for small tables. If the table grows, add an
        index.
      </p>
    {:else if ran.verdict.type === 'indexed'}
      <p class="banner good">
        Each poll reads through {ran.verdict.indexes.length === 1 ? 'the index' : 'the indexes'}
        {#each ran.verdict.indexes as index, i (index)}{i > 0 ? ', ' : ''}<code>{index}</code
          >{/each}
        and reads only the rows past the last one sent.
      </p>
    {:else}
      <p class="banner callout warn">
        <strong>Each poll scans all of <code>{ran.verdict.relation}</code></strong>, about
        {ran.verdict.rows.toLocaleString()} rows. Index the position, or filter inside your query with
        <code>:last.{positionColumn}</code>.
      </p>
    {/if}
  {/if}

  {#if firstRecord}
    <Field label="the pipeline sees, for the first row" group>
      <pre class="statement">{@html highlight(JSON.stringify(firstRecord, null, 2))}</pre>
    </Field>
  {/if}

  {#if ran && run.capture.session}
    <div class="run">
      <Button type="button" onclick={() => void saveSample()} disabled={saving ? BUSY : ''}
        >Save rows as sample</Button
      >
      <span class="dim">Keeps Run's {ran.rows.length} rows, to test the pipeline with.</span>
    </div>
  {:else if sampled}
    <p class="dim">Run's rows are saved as the sample <code>{sampled}</code>.</p>
  {/if}
{/if}

<style>
  input,
  select,
  .statement {
    font-family: var(--mono);
  }

  .statement {
    margin: 0;
    padding: 0.5rem 0.65rem;
    background: var(--field);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    font-size: var(--text-note);
    overflow-x: auto;
    white-space: pre;
  }

  .statement-box {
    display: flex;
    flex-direction: column;
    gap: 0.35rem;
  }

  .statement :global(.tok-keyword) {
    color: var(--tok-keyword);
  }
  .statement :global(.tok-string) {
    color: var(--tok-string);
  }
  .statement :global(.tok-number) {
    color: var(--tok-number);
  }
  .statement :global(.tok-literal) {
    color: var(--tok-literal);
  }
  .statement :global(.tok-comment) {
    color: var(--tok-comment);
  }
  .statement :global(.tok-key) {
    color: var(--tok-key);
  }

  .bound {
    margin: 0;
    font-size: var(--text-note);
    color: var(--dim);
  }

  details summary {
    cursor: pointer;
    font-size: var(--text-note);
    font-weight: 600;
  }

  details .statement {
    margin-top: 0.35rem;
  }

  .run {
    display: flex;
    gap: 0.6rem;
    align-items: center;
    flex-wrap: wrap;
    font-size: var(--text-note);
  }

  .dim {
    margin: 0;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .banner {
    margin: 0;
  }

  .banner:not(.callout) {
    padding: 0.5rem 0.75rem;
    border-left: 3px solid var(--border);
    border-radius: var(--radius);
    font-size: var(--text-label);
    background: var(--field);
  }

  .banner.good {
    border-left-color: var(--added);
    background: color-mix(in srgb, var(--added) 10%, var(--field));
  }

  .modes {
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--field);
  }

  .mode + .mode {
    border-top: 1px solid var(--border);
  }

  .mode-head {
    display: grid;
    grid-template-columns: 1rem minmax(10rem, 15rem) 1fr;
    gap: 0.15rem 0.6rem;
    align-items: baseline;
    padding: 0.5rem 0.65rem;
    cursor: pointer;
  }

  .mode-name {
    grid-row: span 2;
    display: flex;
    flex-direction: column;
    gap: 0.25rem;
    font-weight: 600;
    font-size: var(--text-label);
  }

  .meter {
    display: flex;
    gap: 2px;
  }

  .meter i {
    width: 0.5rem;
    height: 0.4rem;
    background: var(--border);
  }

  .meter[data-level='1'] i.lit {
    background: var(--added);
  }
  .meter[data-level='2'] i.lit,
  .meter[data-level='3'] i.lit {
    background: var(--warn);
  }
  .meter[data-level='4'] i.lit {
    background: var(--error);
  }

  .mode-what {
    font-size: var(--text-note);
  }

  .mode-cost {
    grid-column: 3;
    font-size: var(--text-note);
    color: var(--dim);
  }

  .mode-body {
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(11rem, 1fr));
    gap: 0.3rem 0.8rem;
    align-items: start;
    padding: 0.6rem 0.65rem 0.75rem 2.25rem;
    background: var(--panel);
    border-top: 1px solid var(--border);
  }

  /* Each field takes three rows of the body's grid, its name, its control and its note, so names that wrap to two
     lines do not push one field's control below its neighbours'. */
  .mode-body > :global(.field) {
    grid-row: span 3;
    grid-template-rows: subgrid;
  }

  .mode-body > :global(.field > label) {
    display: contents;
  }

  .mode-body > :global(.field .name) {
    align-self: end;
  }

  .controls {
    display: flex;
    flex-direction: column;
    gap: 0.3rem;
  }

  .use {
    align-self: start;
    font-size: var(--text-note);
  }

  @media (max-width: 40rem) {
    .mode-head {
      grid-template-columns: 1rem 1fr;
    }

    .mode-name {
      grid-row: auto;
    }

    .mode-what,
    .mode-cost {
      grid-column: 2;
    }
  }
</style>
