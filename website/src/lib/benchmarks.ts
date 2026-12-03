// The benchmarks page's reading of `static/benchmarks/results.json`, the file `just engine-speed` writes
// (`tests/engines/results.rs`). Every number the page shows is derived here from that file's rounds.
import results from '../../static/benchmarks/results.json';

export interface Round {
  threads: number;
  round: number;
  failed: string | null;
  records_per_sec?: number;
  threads_used?: number;
  peak_bytes?: number;
  service_cores?: number;
  harness_busy?: number;
  documents?: number;
  seconds?: number;
  delivered?: number;
}

export interface Row {
  pipeline: string;
  transport: string;
  engine: string;
  check_failed: string | null;
  runs: Round[];
  published: Record<string, string>;
}

export interface Host {
  machine: string | null;
  cpu: string | null;
  threads: number | null;
  memory_bytes: number | null;
  kernel: string | null;
  os: string | null;
  docker: string | null;
}

export interface Results {
  complete: boolean;
  commit: string;
  changed: boolean;
  finished_unix_s: number;
  settings: Record<string, string>;
  threads_per_core: number;
  engine_host: Host;
  harness_host: Host;
  kafka_image: string;
  engines: { engine: string; image: string }[];
  ceilings: { input: string; pipeline: string; records_per_sec: number }[];
  pipelines: { name: string; record_bytes: number }[];
  rows: Row[];
  /** Present when the page merges several runs of the harness: which thread counts each gave, and its settings. */
  sources?: Source[];
}

export interface Source {
  file: string;
  transport: string;
  threads: number[];
  commit: string;
  settings: Record<string, string>;
  /** What of the file the page leaves out, and why. */
  note?: string;
}

// The file is the harness's, whose types `tests/engines/results.rs` declares; JSON's inferred literal types cannot
// say a field may be null.
export const RESULTS = results as unknown as Results;

/** A row's runs at one thread count: its rounds, and the median round by records a second, the slower of the middle
 * two when the rounds are even, so a point never shows the faster of two. */
export interface Point {
  threads: number;
  rounds: Round[];
  median: Round;
}

/** A row's points, by thread count; a thread count where any round failed has none. */
export function points(row: Row): Point[] {
  const counts = [...new Set(row.runs.map((r) => r.threads))].sort((a, b) => a - b);
  return counts.flatMap((threads) => {
    const rounds = row.runs.filter((r) => r.threads === threads);
    if (rounds.some((r) => r.failed !== null)) return [];
    const sorted = [...rounds].sort((a, b) => a.records_per_sec! - b.records_per_sec!);
    return [{ threads, rounds, median: sorted[Math.floor((sorted.length - 1) / 2)] }];
  });
}

/** What a line can show of a point. A measure with a spread draws the slowest and fastest rounds as a whisker. */
export interface Measure {
  label: string;
  group: 'Speed' | 'Resources' | 'Harness';
  of: (r: Round, row: Row) => number;
  spread?: boolean;
}

const recordBytes = (row: Row) =>
  RESULTS.pipelines.find((p) => p.name === row.pipeline)?.record_bytes ?? 0;
const ceiling = (row: Row) =>
  RESULTS.ceilings.find((c) => c.pipeline === row.pipeline && c.input === row.transport)
    ?.records_per_sec;

export const MEASURES: Record<string, Measure> = {
  rps: { label: 'records/s', group: 'Speed', of: (r) => r.records_per_sec!, spread: true },
  perThread: {
    label: 'records/s per thread used',
    group: 'Speed',
    of: (r) => r.records_per_sec! / r.threads_used!,
    spread: true,
  },
  mbps: {
    label: 'MiB/s of records',
    group: 'Speed',
    of: (r, row) => (r.records_per_sec! * recordBytes(row)) / 2 ** 20,
    spread: true,
  },
  threadsUsed: { label: 'threads used (mean)', group: 'Resources', of: (r) => r.threads_used! },
  memory: { label: 'peak memory (MiB)', group: 'Resources', of: (r) => r.peak_bytes! / 2 ** 20 },
  service: { label: 'broker cores used', group: 'Harness', of: (r) => r.service_cores! },
  busy: { label: 'harness busy (%)', group: 'Harness', of: (r) => r.harness_busy! * 100 },
  ceiling: {
    label: 'of harness ceiling (%)',
    group: 'Harness',
    of: (r, row) => (r.records_per_sec! / (ceiling(row) ?? Infinity)) * 100,
  },
};

/** The fastest round minus the slowest, over the median, as a share. */
export function spread(p: Point): number {
  const rps = p.rounds.map((r) => r.records_per_sec!);
  return (Math.max(...rps) - Math.min(...rps)) / p.median.records_per_sec!;
}

/** A line: one engine running one pipeline over one transport, showing one measure. */
export interface Line {
  engine: string;
  pipeline: string;
  transport: string;
  measure: string;
}

/** The point the run panel shows: a line, by its place among the lines, at a thread count. */
export type Picked = { line: number; threads: number };

export const rowOf = (l: Pick<Line, 'engine' | 'pipeline' | 'transport'>) =>
  RESULTS.rows.find(
    (r) => r.engine === l.engine && r.pipeline === l.pipeline && r.transport === l.transport,
  );

/** The rows the page leads with: smeltr's, on the pipeline that does the most to each record, over Kafka. */
export const FEATURED = { engine: 'smeltr', pipeline: 'suricata', transport: 'kafka' };

export const engines = () => [...new Set(RESULTS.rows.map((r) => r.engine))];
export const pipelines = () => [...new Set(RESULTS.rows.map((r) => r.pipeline))];
export const transports = () => [...new Set(RESULTS.rows.map((r) => r.transport))];

/** The view's lines as a link's query, and back, so a view can be shared. */
export function encodeLines(lines: Line[]): string {
  return lines.map((l) => [l.engine, l.pipeline, l.transport, l.measure].join('.')).join(',');
}

export function decodeLines(text: string): Line[] {
  return text
    .split(',')
    .map((part) => part.split('.'))
    .filter(
      (p) =>
        p.length === 4 &&
        rowOf({ engine: p[0], pipeline: p[1], transport: p[2] }) &&
        MEASURES[p[3]],
    )
    .map(([engine, pipeline, transport, measure]) => ({ engine, pipeline, transport, measure }));
}

/** The share of a harness ceiling above which a point may be the harness's speed, not the engine's (`HEADROOM`). */
export const HARNESS_BOUND = 0.7;

/** Whether a point ran so near the harness's ceiling that the harness may have set its speed. */
export function harnessBound(row: Row, p: Point): boolean {
  const c = ceiling(row);
  return c !== undefined && p.median.records_per_sec! > HARNESS_BOUND * c;
}

/** An engine as the page names it: its name and the version its image carries, or smeltr's commit. */
/** The commits smeltr ran at, over `transport` or over any. */
export function smeltrCommits(transport?: string): string[] {
  const sources = (RESULTS.sources ?? [RESULTS]).filter(
    (s) => !transport || !('transport' in s) || s.transport === transport,
  );
  return [...new Set(sources.map((s) => s.commit.slice(0, 7)))];
}

/** An engine's name and version; smeltr's version is its commit over `transport`, where that is one commit. */
export function engineLabel(engine: string, transport?: string): string {
  const name = ENGINE_NAMES[engine] ?? engine;
  if (engine === 'smeltr') {
    const commits = smeltrCommits(transport);
    return commits.length === 1 ? `${name} ${commits[0]}` : name;
  }
  const tag = RESULTS.engines
    .find((e) => e.engine === engine)
    ?.image.split(':')[1]
    ?.split('-')[0];
  return tag ? `${name} ${tag}` : name;
}

export const ENGINE_NAMES: Record<string, string> = {
  smeltr: 'smeltr',
  vector: 'Vector',
  logstash: 'Logstash',
  nifi: 'NiFi',
  'nifi-groovy': 'NiFi Groovy',
};

export const PIPELINE_NAMES: Record<string, string> = {
  passthrough: 'Passthrough',
  json_app: 'JSON app logs',
  suricata: 'Suricata EVE',
};

export const TRANSPORT_NAMES: Record<string, string> = { kafka: 'Kafka', http: 'HTTP' };

export const describe = (l: Pick<Line, 'engine' | 'pipeline' | 'transport'>) =>
  `${ENGINE_NAMES[l.engine] ?? l.engine} · ${PIPELINE_NAMES[l.pipeline] ?? l.pipeline} · ${TRANSPORT_NAMES[l.transport] ?? l.transport}`;

/** The point the page leads with: the featured row's fastest median. */
export function featured(): { row: Row; point: Point } | undefined {
  const row = rowOf(FEATURED);
  const best =
    row && points(row).sort((a, b) => b.median.records_per_sec! - a.median.records_per_sec!)[0];
  return row && best ? { row, point: best } : undefined;
}

/** Ready-made views, each only where the results hold its rows. */
export function presets(): Record<string, Line[]> {
  const { pipeline, transport } = FEATURED;
  const has = (l: Line) => rowOf(l) !== undefined;
  const others = engines().filter((e) => e !== 'smeltr');
  const all: Record<string, Line[]> = {
    'Engines on one pipeline': engines().map((engine) => ({
      engine,
      pipeline,
      transport,
      measure: 'rps',
    })),
    'smeltr on every pipeline': pipelines().map((p) => ({
      engine: 'smeltr',
      pipeline: p,
      transport,
      measure: 'perThread',
    })),
    'Speed against memory': ['smeltr', ...others.slice(0, 1)].flatMap((engine) =>
      ['rps', 'memory'].map((measure) => ({ engine, pipeline, transport, measure })),
    ),
    'Kafka against HTTP': transports().map((t) => ({
      engine: 'smeltr',
      pipeline,
      transport: t,
      measure: 'rps',
    })),
  };
  return Object.fromEntries(
    Object.entries(all)
      .map(([name, lines]) => [name, lines.filter(has)] as const)
      .filter(([name, lines]) => lines.length > (name === 'Engines on one pipeline' ? 0 : 1)),
  );
}

/** A file smeltr ran with, as deployed, and the page of the GUI a reader pastes it into. */
export interface Deployed {
  file: string;
  name: string;
  pasteInto: string;
}

/** The files smeltr's row was deployed with, in the order a reader loads them into their own smeltr. */
export function deployed(row: Row): Deployed[] {
  return [
    {
      file: 'deployed-lookup-tables.json',
      name: 'lookup-tables.json',
      pasteInto: 'Build › Lookup Tables › Edit JSON',
    },
    {
      file: 'deployed-sources.json',
      name: 'sources.json',
      pasteInto: 'Build › Sources › Edit JSON',
    },
    {
      file: 'deployed-destinations.json',
      name: 'destinations.json',
      pasteInto: 'Build › Destinations › Edit JSON',
    },
    {
      file: `deployed-pipelines-${row.pipeline}.json`,
      name: `pipelines/${row.pipeline}.json`,
      pasteInto: 'Build › Pipelines › Edit JSON',
    },
    { file: 'deployed-routes.json', name: 'routes.json', pasteInto: 'Build › Routes › Edit JSON' },
  ].filter((d) => d.file in row.published);
}

/** A step as the pipeline editor draws it, a card of its own; an If step's branches follow it, a level deeper. */
export interface Card {
  id: string;
  type: string;
  depth: number;
}

interface Step {
  id: string;
  type: string;
  then?: Step[];
  else?: Step[];
}

/** The cards of smeltr's deployed pipeline for a row, in the order `tools/screenshots/examples.py` shoots them. */
export function cards(row: Row): Card[] {
  const text = row.published[`deployed-pipelines-${row.pipeline}.json`];
  const walk = (steps: Step[], depth: number): Card[] =>
    steps.flatMap((s) => [
      { id: s.id, type: s.type, depth },
      ...walk(s.then ?? [], depth + 1),
      ...walk(s.else ?? [], depth + 1),
    ]);
  return text ? walk(JSON.parse(text).steps, 0) : [];
}

/** The published files that are an engine's own configuration, not samples of what it took and made. */
export function configFiles(row: Row): string[] {
  const samples = new Set(['sent.ndjson', 'expected.ndjson', 'made.ndjson']);
  return Object.keys(row.published).filter((f) => !samples.has(f) && !f.startsWith('deployed-'));
}

/** A row's sample: each record sent, beside the record every engine must deliver for it, or null for one it drops. */
export function samples(row: Row): { sent: unknown; expected: unknown }[] {
  const lines = (f: string) =>
    (row.published[f] ?? '')
      .split('\n')
      .filter(Boolean)
      .map((l) => JSON.parse(l));
  const expected = lines('expected.ndjson');
  return lines('sent.ndjson').map((sent, i) => ({ sent, expected: expected[i] ?? null }));
}

/** The commands that rerun one point of the sweep, from the settings it ran with. */
export function rerun(l: Pick<Line, 'engine' | 'pipeline' | 'transport'>, threads: number): string {
  const source = RESULTS.sources?.find(
    (s) => s.transport === l.transport && s.threads.includes(threads),
  );
  const ran = source?.settings ?? RESULTS.settings;
  // A run times what the engine's run before it made in 30 seconds, so a rerun runs the thread counts before it too.
  const counts = (ran.ENGINE_THREADS ?? String(threads))
    .split(',')
    .filter((t) => Number(t) <= threads);
  const settings: Record<string, string> = {
    ...ran,
    ENGINES: l.engine,
    ENGINE_PIPELINES: l.pipeline,
    ENGINE_TRANSPORTS: l.transport,
    ENGINE_THREADS: counts.join(','),
  };
  // The engine host's address was the run's own; a reader names theirs, on the same scheme and port.
  if (settings.ENGINE_DOCKER_HOST)
    settings.ENGINE_DOCKER_HOST = settings.ENGINE_DOCKER_HOST.replace(
      /^(\w+:\/\/)[^:/]+/,
      '$1<engine host>',
    );
  const vars = Object.entries(settings).map(([k, v]) => `${k}=${v}`);
  return `git checkout ${source?.commit ?? RESULTS.commit}\n${vars.join(' \\\n')} \\\njust engine-speed`;
}

export const SOURCE = 'https://github.com/smeltr-sh/smeltr';
export const at = (path: string) => `${SOURCE}/blob/${RESULTS.commit}/${path}`;
