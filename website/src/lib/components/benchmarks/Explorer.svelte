<script lang="ts">
  import {
    MEASURES,
    describe,
    engineLabel,
    engines,
    harnessBound,
    PIPELINE_NAMES,
    pipelines,
    points,
    RESULTS,
    rowOf,
    TRANSPORT_NAMES,
    transports,
    type Line,
    type Picked,
    type Point,
    type Row,
  } from '#lib/benchmarks.ts';

  let {
    lines = $bindable(),
    picked = $bindable(),
    presets,
  }: { lines: Line[]; picked: Picked; presets: Record<string, Line[]> } = $props();

  const palette = [
    'var(--accent)',
    'oklch(56% 0.15 250)',
    'oklch(50% 0.13 145)',
    'oklch(52% 0.15 305)',
    'oklch(60% 0.13 85)',
    'oklch(55% 0.12 200)',
    'oklch(50% 0.17 20)',
    'oklch(45% 0.02 250)',
  ];
  const groups = ['Speed', 'Resources', 'Harness'] as const;

  // The first measure drawn takes the left axis, the second the right, and a line of a third is not drawn.
  const axes = $derived([...new Set(lines.map((l) => l.measure))].slice(0, 2));
  const series = $derived(
    lines.map((l, i) => {
      const row = rowOf(l);
      return {
        l,
        i,
        row,
        color: palette[i % palette.length],
        axis: axes.indexOf(l.measure),
        points: row ? points(row) : [],
      };
    }),
  );
  const threads = $derived(
    [...new Set(series.flatMap((s) => s.points.map((p) => p.threads)))].sort((a, b) => a - b),
  );

  const value = (row: Row, p: Point, measure: string) => MEASURES[measure].of(p.median, row);
  const range = (row: Row, p: Point, measure: string) => {
    const all = p.rounds.map((r) => MEASURES[measure].of(r, row));
    return [Math.min(...all), Math.max(...all)];
  };
  // An axis tops out at a round number, so its four ticks read as round numbers too.
  const nice = (v: number) => {
    const p = 10 ** Math.floor(Math.log10(v));
    return [1, 2, 4, 5, 10].map((m) => m * p).find((n) => n >= v)!;
  };
  const tops = $derived(
    axes.map((m) =>
      nice(
        1.05 *
          Math.max(
            1e-9,
            ...series
              .filter((s) => s.l.measure === m && s.row)
              .flatMap((s) =>
                s.points.map((p) =>
                  MEASURES[m].spread ? range(s.row!, p, m)[1] : value(s.row!, p, m),
                ),
              ),
          ),
      ),
    ),
  );

  const W = 760;
  const H = 360;
  const LEFT = 100;
  const x = (t: number) =>
    threads.length < 2
      ? W / 2
      : LEFT + (threads.indexOf(t) * (W - 2 * LEFT)) / (threads.length - 1);
  const y = (axis: number, v: number) => H - 34 - (v / tops[axis]) * (H - 60);
  const fmt = (n: number) =>
    Math.abs(n) < 20 && n % 1 ? n.toFixed(1) : Math.round(n).toLocaleString('en-US');

  const pick = (line: number, t: number) => (picked = { line, threads: t });
  function usePreset(name: string) {
    lines = presets[name].map((l) => ({ ...l }));
    const first = series[0]?.points.at(-1);
    picked = { line: 0, threads: first?.threads ?? 0 };
  }
  // A measure can be chosen while it fits an axis: one already drawn, a second, or this line's own when it is
  // the only line drawing it.
  const choosable = (l: Line, m: string) =>
    axes.length < 2 ||
    axes.includes(m) ||
    lines.filter((o) => o.measure === l.measure).length === 1;

  let copied = $state(false);
  async function share() {
    try {
      await navigator.clipboard.writeText(location.href);
      copied = true;
    } catch {
      copied = false;
    }
  }
</script>

<div class="explore">
  <aside>
    <fieldset>
      <legend>Start from</legend>
      <div class="presets">
        {#each Object.keys(presets) as name (name)}<button onclick={() => usePreset(name)}
            >{name}</button
          >{/each}
      </div>
    </fieldset>
    <fieldset>
      <legend>Lines</legend>
      {#each lines as l, i (i)}
        <div class="line-row" class:on={picked.line === i}>
          <svg width="26" height="10" aria-hidden="true">
            <line
              x1="0"
              x2="26"
              y1="5"
              y2="5"
              style:stroke={palette[i % palette.length]}
              stroke-width="3"
              stroke-dasharray={axes.indexOf(l.measure) === 1 ? '5 3' : ''}
            />
          </svg>
          <select class="engine" bind:value={l.engine} aria-label="Engine">
            {#each engines() as e (e)}<option value={e}>{engineLabel(e)}</option>{/each}
          </select>
          <button
            class="x"
            aria-label="Remove line"
            onclick={() => lines.splice(i, 1)}
            disabled={lines.length === 1}>×</button
          >
          <select class="pipeline" bind:value={l.pipeline} aria-label="Pipeline">
            {#each pipelines() as p (p)}<option value={p}>{PIPELINE_NAMES[p] ?? p}</option>{/each}
          </select>
          <select class="transport" bind:value={l.transport} aria-label="Transport">
            {#each transports() as t (t)}<option value={t}>{TRANSPORT_NAMES[t] ?? t}</option>{/each}
          </select>
          <select class="wide" bind:value={l.measure} aria-label="Measure">
            {#each groups as g (g)}
              <optgroup label={g}>
                {#each Object.entries(MEASURES).filter(([, m]) => m.group === g) as [k, m] (k)}
                  <option value={k} disabled={!choosable(l, k)}>{m.label}</option>
                {/each}
              </optgroup>
            {/each}
          </select>
          {#if !series[i].row}<p class="note wide">Not run.</p>
          {:else if series[i].row?.check_failed}<p class="note wide">
              Failed its check, so not timed.
            </p>
          {:else if series[i].axis < 0}<p class="note wide">
              Only two measures can be drawn at once.
            </p>{/if}
        </div>
      {/each}
      <button class="add" onclick={() => lines.push({ ...lines[lines.length - 1] })}
        >+ Add line</button
      >
    </fieldset>
    <button class="share" onclick={share}
      >{copied ? 'Link copied' : 'Copy a link to this view'}</button
    >
  </aside>

  <div class="main">
    <svg viewBox="0 0 {W} {H}" role="img" aria-label="The chosen lines by threads">
      {#each [0, 0.25, 0.5, 0.75, 1] as g (g)}
        <line
          x1={LEFT}
          x2={W - LEFT}
          y1={H - 34 - g * (H - 60)}
          y2={H - 34 - g * (H - 60)}
          class="grid"
        />
        {#if axes[0]}<text x={LEFT - 8} y={H - 30 - g * (H - 60)} text-anchor="end"
            >{fmt(g * tops[0])}</text
          >{/if}
        {#if axes[1]}<text x={W - LEFT + 8} y={H - 30 - g * (H - 60)}>{fmt(g * tops[1])}</text>{/if}
      {/each}
      {#if axes[0]}<text x={LEFT} y="12" class="axis">{MEASURES[axes[0]].label}</text>{/if}
      {#if axes[1]}<text x={W - LEFT} y="12" text-anchor="end" class="axis"
          >- - {MEASURES[axes[1]].label}</text
        >{/if}
      {#each threads as t (t)}<text x={x(t)} y={H - 12} text-anchor="middle">{t} threads</text
        >{/each}
      {#each series.filter((s) => s.row && s.axis >= 0) as s (s.i)}
        {@const row = s.row!}
        {@const m = s.l.measure}
        <path
          d={s.points
            .map((p, k) => `${k ? 'L' : 'M'}${x(p.threads)},${y(s.axis, value(row, p, m))}`)
            .join(' ')}
          style:stroke={s.color}
          class="line"
          stroke-dasharray={s.axis === 1 ? '7 5' : ''}
        />
        {#each s.points as p (p.threads)}
          {@const v = value(row, p, m)}
          {#if MEASURES[m].spread}
            {@const [lo, hi] = range(row, p, m)}
            <line
              x1={x(p.threads)}
              x2={x(p.threads)}
              y1={y(s.axis, lo)}
              y2={y(s.axis, hi)}
              style:stroke={s.color}
              class="whisker"
            />
          {/if}
          <circle
            cx={x(p.threads)}
            cy={y(s.axis, v)}
            r={picked.line === s.i && picked.threads === p.threads ? 8 : 5}
            style:fill={harnessBound(row, p) ? 'var(--bg)' : s.color}
            style:stroke={s.color}
            class="pt"
            role="button"
            tabindex="0"
            aria-label="{describe(s.l)}, {p.threads} threads, {fmt(v)} {MEASURES[m].label}"
            onclick={() => pick(s.i, p.threads)}
            onkeydown={(ev) => ev.key === 'Enter' && pick(s.i, p.threads)}
            ><title>{describe(s.l)} · {p.threads} threads · {fmt(v)} {MEASURES[m].label}</title
            ></circle
          >
        {/each}
      {/each}
    </svg>
    <p class="hint">
      {#if RESULTS.settings.ENGINE_ROUNDS === '1'}Each point is one run.{:else}Each point is the
        median of its rounds, or with an even number of rounds the slower of the middle two, and a
        whisker spans the slowest round to the fastest.{/if} A hollow point ran at more than 70% of the
      harness's ceiling, so the harness may have set its speed. Click a point to open its run.
    </p>

    <table>
      <thead
        ><tr
          ><th>Line</th><th>Showing</th>{#each threads as t (t)}<th>{t} threads</th>{/each}</tr
        ></thead
      >
      <tbody>
        {#each series as s (s.i)}
          <tr>
            <td><i style:background={s.color}></i>{describe(s.l)}</td>
            <td class="dim">{MEASURES[s.l.measure].label}</td>
            {#each threads as t (t)}
              {@const p = s.points.find((p) => p.threads === t)}
              <td>
                {#if s.row && p}
                  <button
                    class="cell"
                    class:on={picked.line === s.i && picked.threads === t}
                    onclick={() => pick(s.i, t)}
                  >
                    {fmt(value(s.row, p, s.l.measure))}{harnessBound(s.row, p) ? '*' : ''}
                  </button>
                {:else if s.row?.runs.some((r) => r.threads === t && r.failed)}
                  <span
                    class="dim"
                    title={s.row.runs.find((r) => r.threads === t && r.failed)?.failed}>failed</span
                  >
                {:else}<span class="dim">–</span>{/if}
              </td>
            {/each}
          </tr>
        {/each}
      </tbody>
    </table>
  </div>
</div>

<style>
  .explore {
    display: grid;
    grid-template-columns: 21rem minmax(0, 1fr);
    gap: 2rem;
  }
  @media (max-width: 60rem) {
    .explore {
      grid-template-columns: minmax(0, 1fr);
    }
  }
  fieldset {
    border: 0;
    padding: 0;
    margin: 0 0 1.4rem;
  }
  legend {
    color: var(--dim);
    text-transform: uppercase;
    letter-spacing: 0.06em;
    font-family: var(--mono);
    font-size: 0.7rem;
    margin-bottom: 0.5rem;
  }
  .presets {
    display: flex;
    flex-wrap: wrap;
    gap: 0.3rem;
  }
  .presets button,
  .add,
  .share {
    border: 1px solid var(--border);
    background: var(--field);
    color: var(--ink);
    padding: 0.3rem 0.6rem;
    font: inherit;
    font-size: 0.82rem;
    cursor: pointer;
    border-radius: var(--radius);
  }
  .line-row {
    display: grid;
    grid-template-columns: 26px 1fr 1fr auto;
    gap: 0.3rem;
    align-items: center;
    padding: 0.45rem;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    margin-bottom: 0.4rem;
  }
  .line-row.on {
    border-color: var(--accent);
  }
  .line-row select {
    font: inherit;
    font-size: 0.82rem;
    min-width: 0;
  }
  .engine,
  .wide {
    grid-column: 2 / 4;
  }
  .pipeline {
    grid-column: 2;
  }
  .transport {
    grid-column: 3;
  }
  .note {
    margin: 0;
    color: var(--dim);
    font-size: 0.8rem;
  }
  .x {
    border: 0;
    background: none;
    color: var(--dim);
    font-size: 1.1rem;
    cursor: pointer;
    grid-column: 4;
    grid-row: 1;
  }
  svg {
    width: 100%;
  }
  svg text {
    fill: var(--dim);
    font-size: 12px;
  }
  .axis {
    font-weight: 600;
    fill: var(--ink);
  }
  .grid {
    stroke: var(--border);
  }
  .line {
    fill: none;
    stroke-width: 2.5;
  }
  .whisker {
    stroke-width: 1.5;
    opacity: 0.6;
  }
  .pt {
    cursor: pointer;
    stroke-width: 2;
  }
  .hint,
  .dim {
    color: var(--dim);
    font-size: 0.88rem;
  }
  table {
    border-collapse: collapse;
    width: 100%;
    font-size: 0.92rem;
    margin-top: 0.5rem;
    font-variant-numeric: tabular-nums;
  }
  th,
  td {
    padding: 0.3rem 0.6rem;
    border-bottom: 1px solid var(--border);
    text-align: right;
  }
  th:first-child,
  td:first-child {
    text-align: left;
  }
  i {
    display: inline-block;
    width: 0.8rem;
    height: 0.8rem;
    border-radius: 2px;
    margin-right: 0.4rem;
  }
  .cell {
    border: 0;
    background: none;
    color: var(--ink);
    font: inherit;
    cursor: pointer;
    padding: 0.15rem 0.4rem;
    border-radius: var(--radius);
  }
  .cell.on {
    outline: 2px solid var(--accent);
  }
</style>
