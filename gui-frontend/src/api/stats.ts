// What the fleet measured: flow, the map, streams and each object's figures.

import type { Answer } from '../exceptions';
import { currentBranch, inArea, SHARED_SCOPE } from './branch';
import { apiJson, json, readJson, type ApiError } from './client';
import type { WarningCondition, WarningDto, WarningSeverity } from './fleet';
import type { DestinationDto, SourceDto } from './types';

// -- flow (E2), `src/leader/mod.rs` ----------------------------------------
//
// Each object's counts over a window the caller chooses -- the leader's own durable series,
// so they survive a reload.

/** The Status page's table over the window: its chart reads the same counters from `getSeries`
 * (`flow.ts`, `FLOW_METRICS`). */
export type FlowResponseDto = {
  /** Every source's reading against its normal. */
  normals: FlowNormalDto[];
};

/** What the Status page's flow table lists. */
export type FlowKind = 'source' | 'pipeline' | 'route' | 'destination';

/** One source's reading against its normal at the width it is shown at (`throughput::Reading::shown`), in rows
 * per second: its normal holds `low` to `high`. */
export type FlowNormalDto = {
  group: string;
  subjectId: string;
  now: number;
  low: number;
  high: number;
};

/** Clamped leader-side to at least one minute and at most thirty days. */
/** One log the fleet delivered. `fields` is the list of
 * `[name, {kind, value}]` pairs the call site passed, carried through
 * rather than reshaped -- see `logs.ts`'s `fields` for reading it. */
export type LogRowDto = {
  id: number;
  atMillis: number;
  workerId: string;
  group?: string | null;
  thread?: string | null;
  level: string;
  /** Absent on a library's line said outside any span. */
  class?: string | null;
  type: string;
  service?: string | null;
  message: string;
  fields: unknown[];
};

export type LogsResponseDto = {
  rows: LogRowDto[];
  /** The page size actually used, after clamping. */
  limit: number;
  /** How long a message may be before the heartbeat cuts it, so the screen
   * can say that search stops there. */
  messageLimit: number;
  /** The cursor for "older", present only while a row exists below the page.
   * Absent means these are the last rows the filter has. */
  nextBefore: number | null;
  /** The cursor for "newer", present only while a row exists above the page.
   * Absent from the head, which a page reached with no cursor already is. */
  nextAfter: number | null;
  /** Every class a line can be in, and every service one can name. */
  classes: string[];
  services: string[];
};

/** `query` is `logs.ts`'s `toQuery` output: the filters plus a limit. */
export function getLogs(query: string): Promise<LogsResponseDto> {
  return readJson(`/api/logs?${query}`);
}

export function getFlow(): Promise<FlowResponseDto> {
  return readJson('/api/flow');
}

/** How a counter is drawn: its rate, or what each minute, hour or day added up to (`leader::query::Draw`). */
export type SeriesDraw = 'perSecond' | 'totals';

/** One series of `GET /api/series`: the subjects whose split labels hold `values`, added together
 * (`leader::query::Split`). */
export type SeriesSplitDto = { name: string; values: string[]; points: [number, number][] };

/** `GET /api/series` (`leader::query::SeriesAnswer`). */
export type SeriesAnswerDto = {
  metric: string;
  counter: boolean;
  draw: SeriesDraw;
  pointMillis: number;
  fromMillis: number;
  series: SeriesSplitDto[];
};

/** One metric the leader keeps series of, each label with the values they hold (`leader::query::StoredMetric`). */
export type StoredMetricDto = { name: string; counter: boolean; labels: Record<string, string[]> };

export function getSeries(query: string): Promise<SeriesAnswerDto> {
  return readJson(`/api/series?${query}`);
}

export async function getSeriesMetrics(): Promise<StoredMetricDto[]> {
  return (await readJson<{ metrics: StoredMetricDto[] }>('/api/series/metrics')).metrics;
}

/** One span of a source's past year, or a sender's, and whether its normal learns from it
 * (`throughput::PastSpan`): a warning only once an editor answered it was normal. A warning's
 * `fromMillis` is when it began, which names it to `markWarning`, and `markedBy` who answered
 * what it was: Normal where it is `learned`, else Outage. `holds` on the warning that holds,
 * which runs until now. */
export type PastSpan = {
  fromMillis: number;
  toMillis: number;
  learned: boolean;
  holds?: boolean;
  markedBy?: string;
  reason?: WarningReason;
};

/** Why a below normal warning began (`throughput::Reason`): its rows per second over the width
 * that warned against that width's range then, or a quiet spell longer than the source may make. */
export type WarningReason =
  | { kind: 'width'; windowMillis: number; perSecond: number; low: number; high: number }
  | { kind: 'gap'; silenceMillis: number; edgeMillis: number };

/** One value of one field of a source's records that sends it rows (`senders::Sender`). */
export type Sender = { field: string; value: string };

/** The path under a source for it, or for one of its `sender`s, with `query`. */
function subjectPath(source: string, sender: Sender | undefined, path: string, query = {}): string {
  const q = new URLSearchParams(query);
  const at = `/sources/${encodeURIComponent(source)}${sender ? '/senders' : ''}/${path}`;
  return q.size > 0 ? `${at}?${q}` : at;
}

/** How soon a source, or its senders, warns of a drop against how often a brief dip warns too
 * (`throughput::Preset`). */
export type Preset = 'fast' | 'sensitive' | 'balanced' | 'quiet' | 'off';

/** A source's, or one of its senders', past year (`throughput::Past`): its below normal warnings,
 * newest first, which an editor may say were normal, and its longest quiet spells, longest first
 * (none for a sender); the preset it is judged at; and, while either is to come, when it is first
 * judged and when its weekdays are told apart. */
export type SourcePastResponse = {
  ok: boolean;
  errors: ApiError[];
  warnings: PastSpan[];
  silences: PastSpan[];
  preset: Preset;
  judgedFromMillis?: number;
  weekdaysFromMillis?: number;
  /** How long a source may go without a row before it warns, while its quiet spells judge it. */
  quietLimitMillis?: number;
};

/** `group`'s `source`'s past year, or its `sender`'s. */
export function getSourcePast(
  group: string,
  source: string,
  sender?: Sender,
): Promise<SourcePastResponse> {
  return apiJson(inArea(subjectPath(source, sender, 'past', sender), group));
}

/** Answers the below normal warning of `group`'s `source`, or of its `sender`, that began at
 * `sinceMillis` was normal, so its normal learns from it, or an outage, so it does not. Either
 * turns it into info. */
export function markWarning(
  group: string,
  source: string,
  sinceMillis: number,
  was: 'normal' | 'outage',
  sender?: Sender,
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(subjectPath(source, sender, 'mark'), group),
    json('POST', { ...sender, sinceMillis, was }),
  );
}

/** A source's rows, or a sender's, against its range over a span (`throughput::Chart`): rows per
 * second in each point, by when it began, and the range it was expected to read. */
export type SourceChartResponse = {
  ok: boolean;
  errors: ApiError[];
  pointMillis: number;
  points: [number, number][];
  expected: ExpectedPointDto[];
};

/** `group`'s `source`'s chart from `fromMillis` until `toMillis`, or its `sender`'s; at
 * `windowMillis`, the rate over that width against that width's range. */
export function getSourceChart(
  group: string,
  source: string,
  fromMillis: number,
  toMillis: number,
  sender?: Sender,
  windowMillis?: number,
): Promise<SourceChartResponse> {
  const query = {
    ...sender,
    fromMillis: String(fromMillis),
    toMillis: String(toMillis),
    ...(windowMillis ? { windowMillis: String(windowMillis) } : {}),
  };
  return apiJson(inArea(subjectPath(source, sender, 'chart', query), group));
}

/** Picks the preset `group`'s `source` is judged at (`rows`), the one its senders are, or both. */
export function putSourcePreset(
  group: string,
  source: string,
  picked: { rows?: Preset; senders?: Preset },
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(`/sources/${encodeURIComponent(source)}/preset`, group),
    json('PUT', picked),
  );
}

/** What the pick read of one field of a source today (`senders::FieldPick`). */
export type FieldPickDto =
  | { state: 'watched'; values: string[] }
  | { state: 'learning'; untilMillis: number }
  | { state: 'oneValue' }
  | { state: 'tooMany' };

/** One sender of a source, and what it reads (`senders::SenderNow`). `points` are rows per second
 * in each five-minute bucket of the last day, by when it began; `now`, `low` and `high` are null
 * while no width judges it. */
export type SenderNowDto = {
  value: string;
  points: [number, number][];
  expected: ExpectedPointDto[];
  now: number | null;
  low: number | null;
  high: number | null;
  below: boolean;
  /** When its warning that holds began, which names it to `markWarning`. */
  sinceMillis: number | null;
  /** Who answered what its warning that holds was; answered and not `saidNormal`, it was an outage. */
  markedBy: string | null;
  /** An editor answered its warning that holds was normal. */
  saidNormal: boolean;
  /** How many below normal warnings about it held in the last 30 days. */
  warned: number;
};

/** One field of a source and its watched senders, those below normal first (`senders::FieldNow`).
 * `pick` is null before the pick has read any of the field. */
export type FieldNowDto = {
  field: string;
  checked: boolean;
  added: boolean;
  new: boolean;
  pick: FieldPickDto | null;
  senders: SenderNowDto[];
};

export type SourceSendersResponse = {
  ok: boolean;
  errors: ApiError[];
  fields: FieldNowDto[];
  watchesNew: boolean;
  /** The preset its senders are judged at. */
  preset: Preset;
};

export function getSourceSenders(group: string, source: string): Promise<SourceSendersResponse> {
  return apiJson(inArea(`/sources/${encodeURIComponent(source)}/senders`, group));
}

/** Sets which of `group`'s `source`'s fields an editor stopped watching, which they added and, once
 * new fields are not watched, which stay watched (`locked`, null while new fields are watched), whole. */
export function putSenderFields(
  group: string,
  source: string,
  edits: { unchecked: string[]; added: string[]; locked: string[] | null },
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(
    inArea(`/sources/${encodeURIComponent(source)}/senders/fields`, group),
    json('PUT', edits),
  );
}

/** Resets `group`'s `source`'s history, so its normal is learned again from now. */
export function resetSourceHistory(
  group: string,
  source: string,
): Promise<{ ok: boolean; errors: ApiError[] }> {
  return apiJson(inArea(`/sources/${encodeURIComponent(source)}/reset-history`, group), {
    method: 'POST',
  });
}

// -- the topology map (design doc "The map", `src/leader/map.rs`) ---------
//
// The whole fleet's compiled topology, one band per worker group: every source, pipeline and
// destination a route or delivery rule actually names, marked by the warning catalog. Reads what
// is committed, not an editor's in-progress buffer -- there is no draft form of a map, and no
// area either: the map has its own group filter, below the branch chip, unrelated to the
// scope an editor is working in (design doc "One fleet, many groups": "a group is a filter on that view rather than a mode that hides the rest").

export type MapNodeKind = 'source' | 'pipeline' | 'destination';

/** The system behind a source or destination -- what its glyph on the map says. Mirrors
 * `leader::map::System`; a variant added there is added here. */
export type MapSystem =
  | 'kafka'
  | 'eventHubs'
  | 'elasticsearch'
  | 'splunkHec'
  | 'http'
  | 's3'
  | 's3Sqs'
  | 'azureBlobQueue'
  | 'gcsPubSub'
  | 'gcs'
  | 'azureBlob'
  | 'sftp'
  | 'postgres'
  | 'mysql'
  | 'metrics'
  | 'logs'
  | 'iceberg'
  | 'delta';

/** One source, pipeline or destination, compiled inside one worker group. `authorId` and `name`
 * coincide for a source or destination -- neither has a display name apart from the id its
 * author gave it; a pipeline's differ.
 *
 * `group` is part of a node's identity, not a label on it: an author id is unique only within
 * one group plus `shared/`, never across the fleet, so two groups holding a source of the same
 * id are two nodes here. `${group} ${authorId}` (`map.ts`'s `nodeKey`) is this map's actual key. */
export type MapNode = {
  group: string;
  authorId: string;
  name: string;
  kind: MapNodeKind;
  /** Absent for a pipeline, and for a source or destination whose settings do not load. */
  system?: MapSystem;
  /** A source's or destination's `type`, as its config names it. Absent for a pipeline. */
  type?: SourceDto['type'] | DestinationDto['type'];
  /** Declared in `shared/` rather than in this group's own subtree -- still one running thing
   * per group that merges it in, just not authored here. */
  shared: boolean;
  /** The warning catalog names this object in this group. Always `false` for a pipeline: no
   * catalog entry has one as its subject. */
  warning: boolean;
};

/** A source→pipeline edge: one route, inside one group. */
export type RouteEdge = {
  group: string;
  route: string;
  /** What a person reads: the route's `routeName`. */
  name: string;
  condition?: string;
  source: string;
  pipeline: string;
};

/** A pipeline→destination edge: one destination out of one delivery rule on one route, inside
 * one group. A rule naming several destinations is several edges. */
export type DeliverEdge = {
  group: string;
  route: string;
  when?: string;
  pipeline: string;
  destination: string;
};

/** A source→destination edge: one of the deployment's unmatched destinations, for a source a row can fall
 * through. No route and no pipeline sit on this path -- the row arrives as it was read, skipping
 * the map's middle column.
 *
 * Drawn from configuration: an unmatched row is an ongoing disposition, so the path exists
 * whether or not anything is on it right now. */
export type UnmatchedEdge = {
  group: string;
  source: string;
  destination: string;
};

/** A source→destination edge: a destination the deployment's `unprocessable` answer names, for a source that
 * has actually diverted a batch to it.
 *
 * Drawn from traffic, unlike `UnmatchedEdge`: every source can panic on a batch, so
 * configuration says "all of them", and every source lined up against one node says nothing. */
export type PoisonEdge = {
  group: string;
  source: string;
  destination: string;
  /** Batches, not rows: nothing processed a poisoned batch, so it has none to count. Always
   * present -- a reading is what draws this edge. */
  throughput: number;
};

/** A node→destination edge: an exception answer delivering there -- from a pipeline, for the kinds
 * its route answers with deliver; from a destination, for what it refuses. Drawn from
 * configuration, like `UnmatchedEdge`. */
export type ExceptionEdge = {
  group: string;
  fromKind: 'pipeline' | 'destination';
  from: string;
  /** The route whose answer this is; absent for a destination's. */
  route?: string;
  destination: string;
  kinds: string[];
};

/** What is wrong in one group: why it did not load, or why a worker would refuse some of its sources
 * and destinations. Plain strings: there is no second, structured form of the same message. */
export type MapGroupError = {
  group: string;
  errors: string[];
};

/** The fleet's map, or why it has none at all. `ok` is false only for a problem that kept every
 * group from being read at all; one group failing to load does not clear `nodes` -- it is named
 * in `groupErrors` while every other group still draws. */
export type MapResponse = {
  ok: boolean;
  errors: ApiError[];
  nodes: MapNode[];
  routes: RouteEdge[];
  delivers: DeliverEdge[];
  unmatched: UnmatchedEdge[];
  exceptions: ExceptionEdge[];
  poison: PoisonEdge[];
  groupErrors: MapGroupError[];
  /** The commit this was compiled from. `MeasurementsResponse.commit` moving away from it means
   * the topology has changed since. */
  commit?: string;
};

/** Branch only -- never an area, which names an editor's own bundle and has nothing to do with
 * what the fleet runs. */
export function getMap(): Promise<MapResponse> {
  return apiJson(`/api/map?branch=${encodeURIComponent(currentBranch())}`, undefined, 'quiet');
}

// -- map measurements (design doc "The map") -------------------------------
//
// What each source and destination reports now, read off the registry alone so the map can poll
// it without recompiling the fleet (`src/leader/measurements.rs`). A node with nothing to report
// is absent rather than zeroed.

/** One destination's queues, by its busiest current worker -- never an average, which would hide
 * one full worker among idle ones. */
export type QueueSummaryDto = {
  /** The fullest current worker's held bytes over its budget. Can pass 1. Absent when no current
   * worker reports. */
  busiest?: number;
  /** Current workers at or past 90% of their budget. */
  nearCapacity: number;
  /** Workers whose current heartbeat reports this queue. */
  fresh: number;
  /** Workers that reported it but whose last heartbeat is stale. */
  stale: number;
  /** Every worker the leader knows in the group, silent ones included. */
  workers: number;
};

/** One source or destination in one group, keyed like `MapNode` by group, kind and author id. */
export type NodeReadingDto = {
  group: string;
  kind: MapNodeKind;
  id: string;
  /** Rows per second over the newest closed bucket: read for a source, acknowledged for a
   * destination. Absent when that bucket is not current. */
  rate?: number;
  /** When the newest bucket with any traffic closed. Present without `rate`, it dates a stale
   * reading. */
  lastSeenMillis?: number;
  queue?: QueueSummaryDto;
  /** A source's lag, in what its system counts (`LAG_COUNTS`), summed over the partitions reporting now. */
  lag?: number;
  /** An estimate of how long the source needs to read the lag of its furthest-behind partition. Absent with `lag`
   * present: it finished nothing over the last 30 minutes. */
  behindMillis?: number;
  /** The worker a single-worker source is assigned to, which alone reads it. Absent when it is assigned to none. */
  assignedWorker?: string;
  /** When the leader last heard from `assignedWorker`. Absent with `assignedWorker` present: not heard since the
   * leader started. */
  assignedWorkerHeardMillis?: number;
  /** How many entries the assigned source's ledger has. Absent when it is assigned to no worker. */
  ledgerEntries?: number;
  /** A source's rows per second that no route claimed, over the same bucket as `rate`. Absent when
   * that bucket is not current. */
  unmatched?: number;
  /** A source's normal rows per second at this time of day, at the width it is shown at
   * (`throughput::Reading::shown`).
   * Absent while it has too little history to have one. */
  expected?: { low: number; high: number };
  /** The warning catalog's warnings naming this node, one per condition. */
  warnings: WarningDto[];
};

export type MeasurementsResponse = {
  ok: boolean;
  errors: ApiError[];
  /** The commit the branch is at now. */
  commit?: string;
  /** The leader's clock when it answered. */
  nowMillis: number;
  /** How many milliseconds a rate is read over. */
  bucketMillis: number;
  nodes: NodeReadingDto[];
  /** The catalog's warnings naming a group but no source or destination in it: a worker's. */
  groupWarnings: WarningDto[];
};

export function getMapMeasurements(): Promise<MeasurementsResponse> {
  return apiJson(
    `/api/map/measurements?branch=${encodeURIComponent(currentBranch())}`,
    undefined,
    'quiet',
  );
}

// -- streams (design doc, Observability: Streams) ----------------------------

/** One stream of rows a source received that no route took (`series::StoredStreamKey`). */
export type StreamKeyDto = {
  key: string;
  rows: number;
  firstSeenMs: number;
  lastSeenMs: number;
  /** The route condition that takes this stream. Absent where the group's deployed bundle does not declare the
   * source. */
  condition?: string;
  /** Rows came under it within the hour: its source's `streamUnrouted` warning names it. */
  recent: boolean;
};

/** What one group's workers saw arrive at one source that no route took (`series::StoredUnmatched`). */
export type UnmatchedStreamsDto = {
  groupId: string;
  source: string;
  rows: number;
  keysDropped: number;
  firstSeenMs: number;
  lastSeenMs: number;
  keys: StreamKeyDto[];
};

/** One field a Parser produced in production (`series::StoredFieldShape`). */
export type FieldShapeDto = {
  name: string;
  declared: boolean;
  suggested: string;
  present: number;
  bools: number;
  ints: number;
  floats: number;
  strings: number;
  arrays: number;
  objects: number;
  failed: number;
  times: number;
  firstSeenMs: number;
  lastSeenMs: number;
};

/** What one group's workers saw one Parser step produce, on one source's route (`series::StoredParserShape`). */
export type ParserShapeDto = {
  groupId: string;
  source: string;
  route: string;
  pipeline: string;
  step: string;
  rows: number;
  fieldsDropped: number;
  firstSeenMs: number;
  lastSeenMs: number;
  fields: FieldShapeDto[];
};

type StreamsDto = { parsers: ParserShapeDto[]; unmatched: UnmatchedStreamsDto[] };

/** `GET /api/streams` at the groups that run `scope`: its own group, or every group for `shared`. A Parser's counts
 * are those of the last `windowMinutes`, or of every bucket the leader keeps when it is absent. */
function streamsAt(scope: string, windowMinutes?: number): Promise<StreamsDto> {
  const at = (g: { groupId: string }) => scope === SHARED_SCOPE || g.groupId === scope;
  const query = windowMinutes === undefined ? '' : `?windowMinutes=${windowMinutes}`;
  // Best-effort everywhere it is read: what production saw is offered, never needed.
  return apiJson<StreamsDto>(`/api/streams${query}`, undefined, 'quiet').then((r) => ({
    parsers: r.parsers.filter(at),
    unmatched: r.unmatched.filter(at),
  }));
}

/** What arrived that no route took, at the groups that run `scope`. */
export function streamsIn(scope: string): Promise<UnmatchedStreamsDto[]> {
  return streamsAt(scope).then((r) => r.unmatched);
}

/** What the Parser steps of `scope`'s pipelines produced in production over the last `windowMinutes`, at the groups
 * that run `scope`. */
export function parsersIn(scope: string, windowMinutes: number): Promise<ParserShapeDto[]> {
  return streamsAt(scope, windowMinutes).then((r) => r.parsers);
}

// -- object stats (design doc "The map": the focus view) -------------------
//
// One node's counts over a window, for the view a stats control opens. Only one ratio here is
// exact: `unmatched / polled` counts the same rows twice at the same place. A route's `matched`
// is an upper bound on what it delivered -- the pipeline can drop a row and a delivery rule's
// `when` can decline it -- and every route sees every row, so the shares can sum past `polled`.
// That is routing, not an error to reconcile.

/** One route out of a source, and how much of that source it took. Named by the pipeline it
 * feeds, since a route's own id is minted rather than authored (`mintRouteId`). */
export type RouteShareDto = {
  route: string;
  pipeline: string;
  condition?: string;
  matched: number;
};

/** One bucket of a spread: when it started and what it measured. */
export type SpreadPointDto = { bucketMillis: number; value: number };

/** How one figure moved across the window's buckets, oldest first. The bucket holding now is left
 * out, since a rate off a part of a bucket reads low; a bucket nothing wrote is absent, so `mean`
 * is over the buckets present. Absent from its DTO when no bucket qualifies. */
export type SpreadDto = {
  min: number;
  max: number;
  mean: number;
  buckets: SpreadPointDto[];
};

export type SourceStatsDto = {
  polled: number;
  unmatched: number;
  unmatchedPolicy: Answer;
  routes: RouteShareDto[];
  /** Rows read per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Payload bytes read per second, bucket by bucket. */
  bytesRate?: SpreadDto;
  /** Microseconds inside the source's own read per row read, over the buckets that read a row. */
  pollPerRow?: SpreadDto;
  /** Its lag, bucket by bucket: each partition's highest reading, summed. Absent for a
   * source that reports no lag. */
  lag?: SpreadDto;
  /** What the source was expected to read per second, span by span, oldest first. Absent while it
   * has too little history (`throughput::expected_over`). */
  expected?: ExpectedPointDto[];
};

/** The rows per second a source was expected to read from `fromMillis` to `toMillis`. */
export type ExpectedPointDto = {
  fromMillis: number;
  toMillis: number;
  low: number;
  high: number;
};

/** One step of a pipeline, and what it did to the rows that reached it. `errored` is summed across
 * every kind of error; which kind is not broken out. */
export type StepShareDto = {
  step: string;
  dropped: number;
  errored: number;
  micros: number;
};

/** Both counts are exact: a route's matched mask is the batch the pipeline runs over, and a row
 * leaves only through a step that drops it. */
export type PipelineStatsDto = {
  rowsIn: number;
  rowsOut: number;
  /** Absent when no row reached it, where a rate would be a division by zero dressed as an
   * answer. Per row rather than a total, which would only say how busy the window was. */
  microsPerRow?: number;
  steps: StepShareDto[];
  /** Rows handed to it per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Microseconds its steps spent per row, over the buckets that took a row. */
  perRow?: SpreadDto;
};

/** Rows one source had refused by this destination -- the only count carrying both ends. */
export type SourceRefusalsDto = { source: string; rejected: number };

export type DestinationStatsDto = {
  /** Rows handed to this destination. Counted before dispatch, before any attempt has left. */
  received: number;
  /** Sends that failed for a reason that may pass: retried, not lost. */
  sendFailed: number;
  /** Refused for good, which no retry would change. */
  rejected: number;
  /** Acknowledged by the destination. The only count here that means a row actually arrived. */
  delivered: number;
  stalls: number;
  /** Worst first; empty when nothing was refused. What *arrived* cannot be split this way:
   * `received` names the destination alone. */
  rejectedBySource: SourceRefusalsDto[];
  /** What each worker's queue for this destination holds right now, fullest first. Empty where no
   * worker running it has heartbeated recently. */
  queues: QueueFillDto[];
  /** The mean round trip to the brokers in milliseconds, from the freshest worker reporting one.
   * `null` for a destination that does not measure it, or that nobody is running. */
  roundTripMs: number | null;
  /** Milliseconds the far end held requests back over the window, summed over concurrent requests. Above zero the
   * far end binds. */
  throttledMs: number;
  /** Rows acknowledged per second, bucket by bucket. */
  rate?: SpreadDto;
  /** Bytes acknowledged per second, bucket by bucket, as the queue measured them. */
  bytesRate?: SpreadDto;
  /** The round trip in milliseconds, bucket by bucket. A gauge's bucket keeps its highest reading,
   * so each point is that bucket's peak and `min` is the lowest peak, not the lowest sample. */
  roundTrip?: SpreadDto;
};

/** One worker's queue for a destination, as of its freshest heartbeat.
 *
 * The one figure on this panel that is not a total over the window. A queue's fill is a level: it
 * is true at the instant the worker read it and means nothing added up, so the leader takes it off
 * the latest beat rather than the series (`src/leader/stats.rs`, `Live`).
 *
 * That instant is not the beat. The egress thread reads its own queue, and stops while it sits out
 * a retry backoff, so a stalling destination reports the least it was holding. */
export type QueueFillDto = {
  /** The worker holding it. A destination has one queue per worker running it. */
  worker: string;
  /** Bytes held: queued, plus sent and not yet acknowledged. */
  bytes: number;
  /** What that worker may hold before it refuses an offer. */
  budget: number;
  /** The worker's last heartbeat is too old to count: this is the last fill it reported, not
   * what it holds now. Stale workers come after every current one. */
  stale: boolean;
};

/** `ok` is false for a subject the leader cannot answer for -- one the group does not declare --
 * rather than zeroes, which would read as "nothing happened". Exactly one of
 * `source`/`pipeline`/`destination` is present, the one matching `kind`. */
export type StatsResponse = {
  ok: boolean;
  errors: ApiError[];
  group: string;
  kind: MapNodeKind;
  id: string;
  windowMillis: number;
  /** The leader's clock when it answered: the clock the buckets are on, and where a spread's grid
   * ends. The browser's clock may sit a bucket off it. */
  nowMillis: number;
  /** The bucket width behind the totals: how coarse the answer is. */
  bucketMillis: number;
  source?: SourceStatsDto;
  pipeline?: PipelineStatsDto;
  destination?: DestinationStatsDto;
  /** The warnings about a source or destination that held at any time in the window, oldest
   * first (`warnings::WarningSpan`). */
  warnings?: WarningSpanDto[];
};

/** When one warning held. `endedMillis` is absent while it still holds. */
export type WarningSpanDto = {
  condition: WarningCondition;
  severity: WarningSeverity;
  startedMillis: number;
  endedMillis?: number;
  reason?: WarningReason;
};

export function getStats(
  group: string,
  kind: MapNodeKind,
  id: string,
  windowMinutes: number,
): Promise<StatsResponse> {
  const q = new URLSearchParams({
    branch: currentBranch(),
    kind,
    id,
    windowMinutes: String(windowMinutes),
  });
  return apiJson(`${inArea('/stats', group)}?${q}`);
}
