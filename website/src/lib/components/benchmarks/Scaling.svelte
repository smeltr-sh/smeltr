<script lang="ts">
  import { describe, engineLabel, engines, points, rowOf, type Row } from '#lib/benchmarks.ts';

  // Every engine's records a second on one pipeline and transport, at each thread count it ran.
  let { pipeline, transport }: { pipeline: string; transport: string } = $props();

  const palette = [
    'var(--accent)',
    'oklch(56% 0.15 250)',
    'oklch(50% 0.13 145)',
    'oklch(52% 0.15 305)',
    'oklch(60% 0.13 85)',
  ];
  const series = $derived(
    engines()
      .map((engine) => rowOf({ engine, pipeline, transport }))
      .filter((r): r is Row => r !== undefined)
      .map((row, i) => ({
        row,
        color: palette[i % palette.length],
        points: points(row).map((p) => ({ threads: p.threads, v: p.median.records_per_sec! })),
      })),
  );
  const threads = $derived(
    [...new Set(series.flatMap((s) => s.points.map((p) => p.threads)))].sort((a, b) => a - b),
  );
  // Both axes double per step, so a line that doubles its speed with its threads climbs evenly.
  const all = $derived(series.flatMap((s) => s.points.map((p) => p.v)));
  const lo = $derived(10 ** Math.floor(Math.log10(Math.min(...all))));
  const hi = $derived(10 ** Math.ceil(Math.log10(Math.max(...all))));
  const decades = $derived(
    Array.from({ length: Math.round(Math.log10(hi / lo)) + 1 }, (_, k) => lo * 10 ** k),
  );

  const W = 720;
  const H = 300;
  const L = 70;
  const R = 150;
  const x = (t: number) => L + (threads.indexOf(t) * (W - L - R)) / Math.max(1, threads.length - 1);
  const y = (v: number) => H - 30 - (Math.log10(v / lo) / Math.log10(hi / lo)) * (H - 50);
  // Each line is named at its last point, moved apart from its neighbours so no two names overlap.
  const GAP = 16;
  const names = $derived.by(() => {
    const at = series
      .map((s) => ({ s, last: s.points.at(-1)! }))
      .filter((n) => n.last)
      .map((n) => ({ ...n, y: y(n.last.v) }))
      .sort((a, b) => a.y - b.y);
    for (let k = 1; k < at.length; k++) at[k].y = Math.max(at[k].y, at[k - 1].y + GAP);
    return at;
  });
  // A value to three significant figures, in k or M: 2.60M, 105k, 98.9k.
  const short = (v: number) =>
    v >= 1e6
      ? `${(v / 1e6).toPrecision(3)}M`
      : v >= 1e3
        ? `${(v / 1e3).toPrecision(3)}k`
        : v.toPrecision(3);
  // A power of ten, as an axis tick: 10k, 1M.
  const decade = (v: number) => (v >= 1e6 ? `${v / 1e6}M` : v >= 1e3 ? `${v / 1e3}k` : `${v}`);
</script>

<svg viewBox="0 0 {W} {H}" role="img" aria-label="Records a second against threads, every engine">
  {#each decades as d (d)}
    <line class="grid" x1={L} x2={W - R} y1={y(d)} y2={y(d)} />
    <text class="tick" x={L - 8} y={y(d) + 4} text-anchor="end">{decade(d)}</text>
  {/each}
  {#each threads as t (t)}
    <text class="tick" x={x(t)} y={H - 8} text-anchor="middle">{t}</text>
  {/each}
  <text class="tick" x={W - R + 10} y={H - 8}>threads</text>
  {#each series as s (s.row.engine)}
    <polyline
      fill="none"
      style:stroke={s.color}
      stroke-width="3"
      points={s.points.map((p) => `${x(p.threads)},${y(p.v)}`).join(' ')}
    />
    {#each s.points as p (p.threads)}
      <circle cx={x(p.threads)} cy={y(p.v)} r="3.5" style:fill={s.color}>
        <title
          >{describe(s.row)} · {p.threads} threads: {Math.round(p.v).toLocaleString('en-US')} records/s</title
        >
      </circle>
    {/each}
  {/each}
  {#each names as n (n.s.row.engine)}
    <text class="name" x={x(n.last.threads) + 10} y={n.y + 4} style:fill={n.s.color}
      >{engineLabel(n.s.row.engine, transport)}: {short(n.last.v)}</text
    >
  {/each}
</svg>

<style>
  svg {
    display: block;
    width: 100%;
    height: auto;
    overflow: visible;
  }
  .grid {
    stroke: var(--border);
  }
  .tick {
    fill: var(--dim);
    font-size: 12px;
  }
  .name {
    font-size: 13px;
    font-weight: 600;
  }
</style>
