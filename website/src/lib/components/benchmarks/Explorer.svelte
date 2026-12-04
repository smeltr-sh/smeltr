<script lang="ts">
  import {
    MEASURES,
    describe,
    harnessBound,
    points,
    RESULTS,
    rowOf,
    type Line,
    type Picked,
    type Point,
    type Row,
  } from '#lib/benchmarks.ts';

  let {
    view = $bindable(),
    picked = $bindable(),
    presets,
  }: { view: string; picked: Picked; presets: Record<string, Line[]> } = $props();

  const lines = $derived(presets[view] ?? []);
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
  // Each axis is logarithmic and spans whole powers of ten, from the one at or below its least value to the one at or
  // above its greatest, so a line that rises by the same ratio each time the threads double is straight.
  const bounds = $derived(
    axes.map((m) => {
      const vs = series
        .filter((s) => s.l.measure === m && s.row)
        .flatMap((s) =>
          s.points.flatMap((p) =>
            MEASURES[m].spread ? range(s.row!, p, m) : [value(s.row!, p, m)],
          ),
        )
        .filter((v) => v > 0);
      const lo = 10 ** Math.floor(Math.log10(vs.length ? Math.min(...vs) : 1));
      const hi = 10 ** Math.ceil(Math.log10(vs.length ? Math.max(...vs) : 10));
      return { lo, hi: hi > lo ? hi : lo * 10 };
    }),
  );
  const decades = (axis: number) => {
    const { lo, hi } = bounds[axis];
    return Array.from({ length: Math.round(Math.log10(hi / lo)) + 1 }, (_, k) => lo * 10 ** k);
  };

  const W = 1000;
  const H = 360;
  const LEFT = 100;
  const x = (t: number) =>
    threads.length < 2
      ? W / 2
      : LEFT + (threads.indexOf(t) * (W - 2 * LEFT)) / (threads.length - 1);
  const y = (axis: number, v: number) =>
    H -
    34 -
    (Math.log10(v / bounds[axis].lo) / Math.log10(bounds[axis].hi / bounds[axis].lo)) * (H - 60);
  const fmt = (n: number) =>
    Math.abs(n) < 20 && n % 1 ? n.toFixed(1) : Math.round(n).toLocaleString('en-US');

  const pick = (line: number, t: number) => (picked = { line, threads: t });
  function choose(name: string) {
    view = name;
    picked = { line: 0, threads: points(rowOf(presets[name][0])!).at(-1)?.threads ?? 0 };
  }
</script>

<div>
  <div class="presets" role="tablist" aria-label="Views">
    {#each Object.keys(presets) as name (name)}<button
        role="tab"
        aria-selected={view === name}
        class:on={view === name}
        onclick={() => choose(name)}>{name}</button
      >{/each}
  </div>

  <div>
    <svg viewBox="0 0 {W} {H}" role="img" aria-label="The chosen lines by threads">
      {#each axes as _, axis (axis)}
        {#each decades(axis) as d (d)}
          {#if axis === 0}<line
              x1={LEFT}
              x2={W - LEFT}
              y1={y(0, d)}
              y2={y(0, d)}
              class="grid"
            />{/if}
          <text
            x={axis === 0 ? LEFT - 8 : W - LEFT + 8}
            y={y(axis, d) + 4}
            text-anchor={axis === 0 ? 'end' : 'start'}>{fmt(d)}</text
          >
        {/each}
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
      Both axes are logarithmic. A line that rises by the same ratio each time the threads double is
      straight.
      {#if RESULTS.settings.ENGINE_ROUNDS === '1'}Each point is one run.{:else}Each point is the
        median of its rounds, or with an even number of rounds the slower of the middle two, and a
        whisker spans the slowest round to the fastest.{/if} A hollow point ran at more than 70% of the
      harness's ceiling, so the harness may have set its speed. Click a point to open its run.
    </p>

    <div class="scroll">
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
                      title={s.row.runs.find((r) => r.threads === t && r.failed)?.failed}
                      >failed</span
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
</div>

<style>
  .presets {
    display: flex;
    flex-wrap: wrap;
    gap: 0.3rem;
    margin-bottom: 1rem;
  }
  .presets button.on {
    background: var(--ink);
    color: var(--bg);
  }
  .presets button {
    border: 1px solid var(--border);
    background: var(--field);
    color: var(--ink);
    padding: 0.3rem 0.6rem;
    font: inherit;
    font-size: 0.82rem;
    cursor: pointer;
    border-radius: var(--radius);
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
  .scroll {
    overflow-x: auto;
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
