<!--
  A source's rows per second, or one of its sender's, against its range over a span, as the leader
  reads them (`throughput::chart`), with the warnings that held then. History draws one around each
  warning, at the width that warned, and a sender's page draws one over the chart range.
-->
<script lang="ts">
  import Sparkline from './Sparkline.svelte';
  import {
    errorText,
    getSourceChart,
    type Sender,
    type SourceChartResponse,
    type WarningReason,
  } from './api';
  import { expectedSlots } from './focus';
  import { Latest } from './latest.svelte';
  import { lasted } from './time';

  type Mark = {
    from: number;
    to: number | null;
    label: string;
    failed: boolean;
    reason?: WarningReason;
  };

  let {
    group,
    source,
    sender,
    fromMillis,
    toMillis,
    marks = [],
    windowMillis,
    left,
    right,
  }: {
    group: string;
    source: string;
    sender?: Sender;
    fromMillis: number;
    toMillis: number;
    marks?: Mark[];
    /** The width to draw the rate over and its range at, where a warning began at one. */
    windowMillis?: number;
    /** What the chart's left and right edges are, under it. */
    left: string;
    right: string;
  } = $props();

  let answer = $state<SourceChartResponse | null>(null);

  /** The chart keeps the last answer while the next is read, so a span that moves with now does not blink. */
  const chart = new Latest();
  $effect(() => {
    void chart.ask(
      () => getSourceChart(group, source, fromMillis, toMillis, sender, windowMillis),
      (got) => {
        answer = got.ok ? got : null;
        if (!got.ok) chart.error = errorText(got.errors);
      },
    );
  });

  /** When each point began, from the one `fromMillis` is in until `toMillis`. */
  let times = $derived.by(() => {
    if (!answer) return [];
    const step = answer.pointMillis;
    const first = Math.floor(fromMillis / step) * step;
    return Array.from(
      { length: Math.max(1, Math.ceil((toMillis - first) / step)) },
      (_, i) => first + i * step,
    );
  });
  let points = $derived.by(() => {
    const at = new Map(answer?.points ?? []);
    return times.map((t) => at.get(t) ?? null);
  });
</script>

{#if chart.error}
  <p class="problem">{chart.error}</p>
{:else if !answer}
  <p class="dim small">Reading&hellip;</p>
{:else if answer.points.length === 0}
  <p class="dim small">No rows are kept from then.</p>
{:else}
  <Sparkline
    series={[
      {
        label: windowMillis ? `rows/s over ${lasted(windowMillis)}` : 'rows/s',
        color: 'var(--ink)',
        points,
      },
    ]}
    band={expectedSlots(answer.expected, times)}
    {times}
    {marks}
  />
  <div class="axis mono dim" aria-hidden="true"><span>{left}</span><span>{right}</span></div>
{/if}

<style>
  .axis {
    display: flex;
    justify-content: space-between;
    margin-top: 0.2rem;
    font-size: var(--text-micro);
  }

  .small {
    font-size: var(--text-label);
  }
</style>
