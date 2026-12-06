// The rows of the Workers tables: each worker as the leader serves it, with what its freshest thread says about the
// worker as a whole.

import type {
  DirectiveAction,
  Listening,
  PartitionRef,
  ResourceReport,
  ThreadHealth,
  WarningDto,
  WarningSeverity,
  WorkerDto,
  WorkerStatus,
} from './api';

/** How many of these are threads. A `worker` report is the process
 * itself -- the bootstrap placeholder, or the deploy-time gauges -- and
 * is no thread. A worker older than the pool states no kind, and its
 * report is a thread. */
export function runningThreads(threads: ThreadHealth[]): number {
  return threads.filter((t) => t.kind !== 'worker').length;
}

/** The worker's most recent word about itself. `threads` is ordered by id so
 * the table does not reshuffle, but a retired thread keeps its row in the
 * registry forever -- a worker's `-bootstrap` report outlives the heartbeat
 * that wrote it -- so the first by id can be the oldest answer. The freshest
 * thread is the one that spoke last, which is what a per-worker fact means. */
function freshest(threads: ThreadHealth[]): ThreadHealth | undefined {
  return threads.reduce<ThreadHealth | undefined>(
    (best, t) => (best === undefined || t.lastSeenMillisAgo < best.lastSeenMillisAgo ? t : best),
    undefined,
  );
}

/** One row of the Workers table. */
export type WorkerRow = WorkerDto & {
  /** What its threads own, while it is online. A worker that is not online owns nothing now,
   * whatever it last reported. */
  partitionsOwned: PartitionRef[];
  /** The group this worker's threads report, or `null` with no threads.
   * Every thread in a process takes its group from that process's
   * bootstrap config. */
  groupId: string | null;
  /** Freshest heartbeat across the worker's threads; `null` with none. */
  lastSeenMillisAgo: number | null;
  /** This worker's own startup setting (`smeltr.toml`), or `null` with no
   * threads or no limit -- a worker never stops on its own by default, and
   * two workers in the same group can set this differently. */
  stopAfterUnreachableSecs: number | null;
  /** The commit this worker reported running, or `null` with no threads or
   * nothing deployed. Every thread in a process reports its process's, so
   * the first is the worker's. */
  commit: string | null;
  /** This worker's own build, or `null` with no threads or one older than the field. */
  smeltrVersion: string | null;
  /** The release that build is, or `null` on any other build or one older than the field. */
  release: string | null;
  /** What this worker is spending against what it is allowed to run in -- its freshest thread's
   * word, the same as `commit`. `null` with no threads, or one older than the field. */
  resources: ResourceReport | null;
  /** Where each receiver it runs listens, by its freshest thread's word; empty while nothing runs. */
  listens: Listening[];
  /** The name its host goes by, or `null` where the host would not say. */
  hostName: string | null;
};

/** Each worker's row, in the leader's order. */
export function rowsOf(workers: WorkerDto[]): WorkerRow[] {
  return workers.map((w) => {
    const latest = freshest(w.threads);
    return {
      ...w,
      partitionsOwned: w.status === 'online' ? w.threads.flatMap((t) => t.partitionsOwned) : [],
      groupId: latest?.groupId ?? null,
      lastSeenMillisAgo: latest?.lastSeenMillisAgo ?? null,
      stopAfterUnreachableSecs: latest?.stopAfterUnreachableSecs ?? null,
      commit: latest?.commit ?? null,
      smeltrVersion: latest?.smeltrVersion ?? null,
      release: latest?.release ?? null,
      resources: latest?.resources ?? null,
      listens: latest?.supervising?.listens ?? [],
      hostName: latest?.supervising?.hostName ?? null,
    };
  });
}

/** What a worker can be asked right now: only while it is heartbeating. A
 * silent worker may be gone without a word, and would take the request
 * whenever it came back. */
export function canAsk(row: WorkerRow, action: DirectiveAction): boolean {
  return row.status === 'online' && !!row.accepts?.includes(action);
}

/** Whether a worker can be removed: not while it is heartbeating, since its
 * process would go on moving data with nobody able to see it. */
export function canRemove(row: WorkerRow): boolean {
  return row.status !== 'online';
}

/** How a worker's row reads on Status: the worst of its heartbeat and the issues on what it runs. */
export type WorkerHealth = 'healthy' | WarningSeverity;

/** Each row's health: the worst of the worker's heartbeat (silent, never heartbeated and revoked
 * are failed), the warnings about the worker itself, and the warnings about the sources,
 * destinations, pipelines and group of its group. A warning names a group, not the worker running
 * its subject, so a warning about a source, destination or pipeline, or the group itself, applies
 * to every worker in that group. */
export function workerHealths(
  rows: WorkerRow[],
  warnings: WarningDto[],
): Map<string, WorkerHealth> {
  // The worst warning on each worker and on each group, so a row's health is two lookups.
  const onWorker = new Map<string, WorkerHealth>();
  const onGroup = new Map<string, WorkerHealth>();
  for (const w of warnings) {
    const [worst, key] =
      w.subjectKind === 'worker'
        ? [onWorker, w.subjectId]
        : [onGroup, GROUP_OBJECTS.has(w.subjectKind) ? w.group : null];
    if (key !== null && worst.get(key) !== 'failed')
      worst.set(key, w.severity === 'failed' ? 'failed' : 'warning');
  }
  return new Map(
    rows.map((row) => {
      if (row.status === 'silent' || row.status === 'neverHeartbeated' || row.status === 'revoked')
        return [row.workerId, 'failed'];
      // A stopped worker runs nothing in its group.
      const found = [
        onWorker.get(row.workerId),
        row.status === 'online' && row.groupId !== null ? onGroup.get(row.groupId) : undefined,
      ];
      return [
        row.workerId,
        found.includes('failed') ? 'failed' : found.some(Boolean) ? 'warning' : 'healthy',
      ];
    }),
  );
}

const GROUP_OBJECTS: ReadonlySet<WarningDto['subjectKind']> = new Set([
  'source',
  'destination',
  'pipeline',
  'group',
]);

/** Counts a displayed roster by the same status labels the Status page uses. */
export type WorkerCounts = Record<WorkerStatus, number>;

export function countWorkers(rows: WorkerRow[]): WorkerCounts {
  return rows.reduce<WorkerCounts>(
    (counts, row) => {
      counts[row.status] += 1;
      return counts;
    },
    { revoked: 0, online: 0, silent: 0, neverHeartbeated: 0, stopped: 0 },
  );
}

/** Narrow the locally held roster. The leader already delivered every worker;
 * this only decides which rows are visible, so no status is inferred here. */
export function filterWorkers(
  rows: WorkerRow[],
  query: string,
  status: WorkerStatus | 'all',
): WorkerRow[] {
  const needle = query.trim().toLocaleLowerCase();
  return rows.filter((row) => {
    if (status !== 'all' && row.status !== status) return false;
    if (!needle) return true;
    return [row.workerId, row.groupId ?? '', row.commit ?? ''].some((value) =>
      value.toLocaleLowerCase().includes(needle),
    );
  });
}

/** How far a deploy has reached: of the online workers, how many report running `target`.
 * A worker that is not heartbeating cannot take a deploy, so it is left out rather than
 * holding the count short forever. */
export type Rollout = { on: number; of: number };

export function rollout(rows: WorkerRow[], target: string): Rollout {
  const online = rows.filter((w) => w.status === 'online');
  return { on: online.filter((w) => onCommit(w, target)).length, of: online.length };
}

/** Whether a worker runs `target`. Either side may be abbreviated. */
export function onCommit(row: WorkerRow, target: string): boolean {
  return (
    !!row.commit && !!target && (row.commit.startsWith(target) || target.startsWith(row.commit))
  );
}

/** Where a sender reaches `listening`: its address, or, on every address of the host, the host's name. A host with
 * no name reads `[::]`, every address of either family. */
export function listensAt(listening: Listening, hostName: string | null): string {
  const colon = listening.address.lastIndexOf(':');
  const ip = listening.address.slice(0, colon);
  const port = listening.address.slice(colon + 1);
  const every = ip === '0.0.0.0' || ip === '[::]';
  return `${every ? (hostName ?? '[::]') : ip}:${port}`;
}
