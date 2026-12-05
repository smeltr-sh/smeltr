import { describe, expect, it } from 'vitest';
import {
  canAsk,
  canRemove,
  countWorkers,
  filterWorkers,
  listensAt,
  rollout,
  rowsOf,
  runningThreads,
  workerHealths,
  type WorkerRow,
} from './workers';
import type {
  ResourceReport,
  ThreadHealth,
  ThreadKind,
  WarningDto,
  WorkerDto,
  WorkerStatus,
} from './api';

function thread(
  workerId: string,
  threadId: string,
  opts: {
    lastSeen?: number;
    groupId?: string;
    partitions?: number;
    kind?: ThreadKind;
    stopAfterUnreachableSecs?: number | null;
    commit?: string | null;
    resources?: ResourceReport;
  } = {},
): ThreadHealth {
  const {
    lastSeen = 100,
    groupId = 'ingest-1',
    partitions = 0,
    kind = 'reader',
    stopAfterUnreachableSecs = null,
    commit = null,
    resources,
  } = opts;
  return {
    workerId,
    threadId,
    groupId,
    kind,
    partitionsOwned: Array.from({ length: partitions }, (_, i) => ({
      topic: 'logs',
      partition: i,
    })),
    lastSeenMillisAgo: lastSeen,
    stopAfterUnreachableSecs,
    commit,
    ...(resources !== undefined ? { resources } : {}),
    metrics: [],
  };
}

/** One worker as the leader serves it. */
function worker(
  workerId: string,
  status: WorkerStatus,
  threads: ThreadHealth[] = [],
  more: Partial<WorkerDto> = {},
): WorkerDto {
  return { workerId, revoked: status === 'revoked', status, threads, ...more };
}

/** That worker's row. */
function row(...args: Parameters<typeof worker>): WorkerRow {
  return rowsOf([worker(...args)])[0];
}

describe('rowsOf', () => {
  it('sums partitions and reports the freshest heartbeat', () => {
    const r = row('w1', 'online', [
      thread('w1', 't0', { lastSeen: 9_000, partitions: 3 }),
      thread('w1', 't1', { lastSeen: 300, partitions: 2 }),
    ]);

    expect(r.partitionsOwned).toHaveLength(5);
    expect(r.lastSeenMillisAgo).toBe(300);
    expect(r.groupId).toBe('ingest-1');
  });

  it('a worker that is not online owns no partitions, whatever it last reported', () => {
    const r = row('w1', 'silent', [thread('w1', 't0', { lastSeen: 20_000, partitions: 1 })]);

    expect(r.partitionsOwned).toEqual([]);
  });

  it('a worker with no threads reads nothing off them', () => {
    const r = row('w1', 'neverHeartbeated');

    expect(r.lastSeenMillisAgo).toBeNull();
    expect(r.groupId).toBeNull();
    expect(r.stopAfterUnreachableSecs).toBeNull();
    expect(r.commit).toBeNull();
    expect(r.resources).toBeNull();
    expect(r.listens).toEqual([]);
  });

  it('reports what the worker itself started with and runs, off its freshest thread', () => {
    const resources: ResourceReport = {
      cpuPercent: 42,
      cpuLimited: true,
      memoryUsedBytes: 100,
      memoryLimitBytes: 200,
      memoryLimited: true,
    };
    const listens = [{ source: 'web', transport: 'tcp' as const, address: '[::]:8088' }];
    const r = row('w1', 'online', [
      {
        ...thread('w1', 't0', { stopAfterUnreachableSecs: 300, commit: 'c0ffee', resources }),
        supervising: { listens, hostName: 'host-a' },
      },
    ]);

    expect(r.stopAfterUnreachableSecs).toBe(300);
    expect(r.commit).toBe('c0ffee');
    expect(r.resources).toEqual(resources);
    expect(r.listens).toEqual(listens);
    expect(r.hostName).toBe('host-a');
  });

  it('reads a per-worker fact off the thread that spoke last, not the first by id', () => {
    // A worker's `-bootstrap` report is written once, before anything deploys, and the registry
    // never evicts it -- so it sits beside the live threads carrying no commit and a stale age.
    const r = row('w1', 'online', [
      thread('w1', 'a-bootstrap', { lastSeen: 90_000, commit: null }),
      thread('w1', 'z-reader', { lastSeen: 200, commit: 'c0ffee' }),
    ]);

    expect(r.commit).toBe('c0ffee');
    expect(r.lastSeenMillisAgo).toBe(200);
  });

  it('reads every address as the host, and as [::] on a host with no name', () => {
    const at = (address: string, host: string | null) =>
      listensAt({ source: 's', transport: 'tcp', address }, host);

    expect(at('[::]:8088', 'host-a')).toBe('host-a:8088');
    expect(at('0.0.0.0:8088', 'host-a')).toBe('host-a:8088');
    expect(at('0.0.0.0:8088', null)).toBe('[::]:8088');
    expect(at('10.0.0.5:8090', 'host-a')).toBe('10.0.0.5:8090');
    expect(at('[fe80::1]:514', 'host-a')).toBe('[fe80::1]:514');
  });
});

describe('runningThreads', () => {
  it('does not count the worker itself: the bootstrap report, or the deploy gauges', () => {
    expect(runningThreads([thread('w1', 'w1-bootstrap', { kind: 'worker' })])).toBe(0);
    expect(
      runningThreads([
        thread('w1', 'reader-0', { kind: 'reader' }),
        thread('w1', 'deploy', { kind: 'worker' }),
      ]),
    ).toBe(1);
  });

  it('counts every kind of real thread, and one that states no kind', () => {
    const threads = [
      thread('w1', 'reader-0', { kind: 'reader' }),
      thread('w1', 'transform-0', { kind: 'transform' }),
      thread('w1', 'egress-0', { kind: 'egress' }),
      // A worker older than the pool.
      { ...thread('w1', 'legacy'), kind: null },
    ];
    expect(runningThreads(threads)).toBe(4);
  });
});
describe('status page worker helpers', () => {
  const rows = rowsOf([
    worker('alpha', 'online', [thread('alpha', 't0', { groupId: 'edge', commit: 'c0ffee' })]),
    worker('bravo', 'silent', [
      thread('bravo', 't0', { lastSeen: 30_000, groupId: 'core', commit: 'deadbee' }),
    ]),
    worker('charlie', 'revoked', [thread('charlie', 't0', { groupId: 'edge' })]),
    worker('delta', 'stopped', [{ ...thread('delta', 't0'), stoppedAtMillis: 1 }]),
  ]);

  it('counts the roster by status', () => {
    expect(countWorkers(rows)).toEqual({
      online: 1,
      silent: 1,
      neverHeartbeated: 0,
      revoked: 1,
      stopped: 1,
    });
  });

  it('filters by status and any identifying worker field', () => {
    expect(filterWorkers(rows, '', 'silent').map((row) => row.workerId)).toEqual(['bravo']);
    expect(filterWorkers(rows, 'edge', 'all').map((row) => row.workerId)).toEqual([
      'alpha',
      'charlie',
    ]);
    expect(filterWorkers(rows, 'DEADBEE', 'all').map((row) => row.workerId)).toEqual(['bravo']);
  });
});

describe('worker actions', () => {
  const both: Partial<WorkerDto> = { accepts: ['restart', 'shutdown'] };
  const live = [thread('w1', 't0')];

  it('asks only a heartbeating worker, and only what it said it does', () => {
    expect(canAsk(row('w1', 'online', live, both), 'restart')).toBe(true);
    expect(canAsk(row('w1', 'online', live, both), 'shutdown')).toBe(true);
    expect(canAsk(row('w1', 'online', live, { accepts: ['restart'] }), 'shutdown')).toBe(false);
    expect(canAsk(row('w1', 'online', live), 'restart')).toBe(false);
    expect(canAsk(row('w1', 'neverHeartbeated', [], both), 'restart')).toBe(false);
  });

  it('removes only a worker that is not heartbeating', () => {
    expect(canRemove(row('w1', 'online', live, both))).toBe(false);
    expect(canRemove(row('w1', 'neverHeartbeated', [], both))).toBe(true);
    expect(canRemove(row('w1', 'revoked', [], both))).toBe(true);
  });
});

describe('rollout', () => {
  it('counts the online workers on the target, and leaves out a silent one', () => {
    const rows = rowsOf([
      worker('a', 'online', [thread('a', 't0', { commit: 'c0ffee1234' })]),
      worker('b', 'online', [thread('b', 't0', { commit: 'beef' })]),
      worker('c', 'silent', [thread('c', 't0', { commit: 'beef', lastSeen: 20_000 })]),
    ]);
    expect(rollout(rows, 'c0ffee1234')).toEqual({ on: 1, of: 2 });
  });

  it('matches an abbreviated commit either way round', () => {
    const rows = [row('a', 'online', [thread('a', 't0', { commit: 'c0ffee' })])];
    expect(rollout(rows, 'c0ffee1234')).toEqual({ on: 1, of: 1 });
  });

  it('a worker running nothing is not on it', () => {
    const rows = [row('a', 'online', [thread('a', 't0')])];
    expect(rollout(rows, 'c0ffee')).toEqual({ on: 0, of: 1 });
  });
});

describe('workerHealths', () => {
  const health = (r: WorkerRow, warnings: WarningDto[]) =>
    workerHealths([r], warnings).get(r.workerId);
  function warning(
    subjectKind: WarningDto['subjectKind'],
    subjectId: string,
    group: string | null,
    severity: WarningDto['severity'],
  ): WarningDto {
    return {
      condition: 'sourceBlocked',
      subjectKind,
      subjectId,
      group,
      severity,
      sinceMillis: null,
      message: '',
    };
  }
  const online = row('w1', 'online', [thread('w1', 't0', { groupId: 'g' })]);

  it('an online worker with no issues is healthy', () => {
    expect(health(online, [])).toBe('healthy');
  });

  it('a heartbeat that is not coming is failed', () => {
    const silent = row('w1', 'silent', [thread('w1', 't0', { lastSeen: 20_000 })]);
    const never = row('w1', 'neverHeartbeated');
    const revoked = row('w1', 'revoked');
    expect([silent, never, revoked].map((r) => health(r, []))).toEqual([
      'failed',
      'failed',
      'failed',
    ]);
  });

  it('a stopped worker is not marked for its heartbeat alone', () => {
    const stopped = row('w1', 'stopped', [
      { ...thread('w1', 't0', { groupId: 'g' }), stoppedAtMillis: 1 },
    ]);
    expect(health(stopped, [])).toBe('healthy');
    expect(health(stopped, [warning('source', 'in', 'g', 'failed')])).toBe('healthy');
  });

  it('an object in its group marks it, whatever the object is', () => {
    for (const kind of ['source', 'destination', 'pipeline', 'group'] as const) {
      expect(health(online, [warning(kind, 'x', 'g', 'warning')])).toBe('warning');
    }
  });

  it('takes the worst of them', () => {
    expect(
      health(online, [
        warning('destination', 'out', 'g', 'warning'),
        warning('source', 'in', 'g', 'failed'),
      ]),
    ).toBe('failed');
  });

  it('a warning about itself marks it, one about another worker does not', () => {
    expect(health(online, [warning('worker', 'w1', 'g', 'warning')])).toBe('warning');
    expect(health(online, [warning('worker', 'w2', 'g', 'failed')])).toBe('healthy');
  });

  it('another group, the leader and a worker with no group are not marked', () => {
    expect(
      health(online, [
        warning('source', 'in', 'other', 'failed'),
        warning('leader', 'leader', null, 'failed'),
      ]),
    ).toBe('healthy');
    expect(health(row('w1', 'online'), [warning('group', 'g', null, 'failed')])).toBe('healthy');
  });

  it('answers for every row at once, each from its own worker and group', () => {
    const rows = rowsOf(
      ['a1', 'a2', 'b1', 'b2'].map((id) =>
        worker(id, 'online', [thread(id, 't0', { groupId: id.startsWith('a') ? 'g' : 'h' })]),
      ),
    );
    const healths = workerHealths(rows, [
      warning('source', 'in', 'g', 'warning'),
      warning('worker', 'a2', 'g', 'failed'),
      warning('worker', 'b2', 'h', 'info'),
    ]);
    expect(Object.fromEntries(healths)).toEqual({
      a1: 'warning',
      a2: 'failed',
      b1: 'healthy',
      b2: 'warning',
    });
  });
});
