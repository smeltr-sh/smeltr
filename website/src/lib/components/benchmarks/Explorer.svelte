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

  // A view shows one measure, on one axis.
  const measure = $derived(MEASURES[lines[0]?.measure ?? 'rps']);
  const series = $derived(
    lines.map((l, i) => {
      const row = rowOf(l);
      return { l, i, row, color: palette[i % palette.length], points: row ? points(row) : [] };
    }),
  );
  const threads = $derived(
    [...new Set(series.flatMap((s) => s.points.map((p) => p.threads)))].sort((a, b) => a - b),
  );

  const value = (p: Point) => measure.of(p.median);
  const range = (p: Point) => {
    const all = p.rounds.map((r) => measure.of(r));
    return [Math.min(...all), Math.max(...all)];
  };
  // The axis is logarithmic and spans whole powers of ten, from the one at or below the least value to the one at or
  // above the greatest, so a line that rises by the same ratio each time the threads double is straight.
  const bounds = $derived.by(() => {
    const vs = series
      .flatMap((s) => s.points.flatMap((p) => (measure.spread ? range(p) : [value(p)])))
      .filter((v) => v > 0);
    const lo = 10 ** Math.floor(Math.log10(vs.length ? Math.min(...vs) : 1));
    const hi = 10 ** Math.ceil(Math.log10(vs.length ? Math.max(...vs) : 10));
    return { lo, hi: hi > lo ? hi : lo * 10 };
  });
  const decades = $derived(
    Array.from(
      { length: Math.round(Math.log10(bounds.hi / bounds.lo)) + 1 },
      (_, k) => bounds.lo * 10 ** k,
    ),
  );

  const W = 1000;
  const H = 360;
  const LEFT = 100;
  const x = (t: number) =>
    threads.length < 2
      ? W / 2
      : LEFT + (threads.indexOf(t) * (W - 2 * LEFT)) / (threads.length - 1);
  const y = (v: number) =>
    H - 34 - (Math.log10(v / bounds.lo) / Math.log10(bounds.hi / bounds.lo)) * (H - 60);
  const fmt = (n: number) =>
    Math.abs(n) < 20 && n % 1 ? n.toFixed(1) : Math.round(n).toLocaleString('en-US');

  const pick = (line: number, t: number) => (picked = { line, threads: t });
  function choose(name: string) {
    view = name;
    picked = { line: 0, threads: points(rowOf(presets[name][0])!).at(-1)?.threads ?? 0 };
  }
</script>

<div>
  <div class="choices" role="tablist" aria-label="Views">
    {#each Object.keys(presets) as name (name)}<button
        role="tab"
        aria-selected={view === name}
        class:on={view === name}
        onclick={() => choose(name)}>{name}</button
      >{/each}
  </div>

  <div>
    <svg viewBox="0 0 {W} {H}" role="img" aria-label="The chosen lines by threads">
      {#each decades as d (d)}
        <line x1={LEFT} x2={W - LEFT} y1={y(d)} y2={y(d)} class="grid" />
        <text x={LEFT - 8} y={y(d) + 4} text-anchor="end">{fmt(d)}</text>
      {/each}
      <text x={LEFT} y="12" class="axis">{measure.label}</text>
      {#each threads as t (t)}<text x={x(t)} y={H - 12} text-anchor="middle">{t} threads</text
        >{/each}
      {#each series.filter((s) => s.row) as s (s.i)}
        <path
          d={s.points.map((p, k) => `${k ? 'L' : 'M'}${x(p.threads)},${y(value(p))}`).join(' ')}
          style:stroke={s.color}
          class="line"
        />
        {#each s.points as p (p.threads)}
          {@const v = value(p)}
          {#if measure.spread}
            {@const [lo, hi] = range(p)}
            <line
              x1={x(p.threads)}
              x2={x(p.threads)}
              y1={y(lo)}
              y2={y(hi)}
              style:stroke={s.color}
              class="whisker"
            />
          {/if}
          <circle
            cx={x(p.threads)}
            cy={y(v)}
            r={picked.line === s.i && picked.threads === p.threads ? 8 : 5}
            style:fill={harnessBound(s.row!, p) ? 'var(--bg)' : s.color}
            style:stroke={s.color}
            class="pt"
            role="button"
            tabindex="0"
            aria-label="{describe(s.l)}, {p.threads} threads, {fmt(v)} {measure.label}"
            onclick={() => pick(s.i, p.threads)}
            onkeydown={(ev) => ev.key === 'Enter' && pick(s.i, p.threads)}
            ><title>{describe(s.l)} · {p.threads} threads · {fmt(v)} {measure.label}</title></circle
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
              <td class="dim">{measure.label}</td>
              {#each threads as t (t)}
                {@const p = s.points.find((p) => p.threads === t)}
                <td>
                  {#if s.row && p}
                    <button
                      class="cell"
                      class:on={picked.line === s.i && picked.threads === t}
                      onclick={() => pick(s.i, t)}
                    >
                      {fmt(value(p))}{harnessBound(s.row, p) ? '*' : ''}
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
