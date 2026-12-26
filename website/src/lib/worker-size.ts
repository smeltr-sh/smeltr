import sizes from './worker-sizes.json' with { type: 'json' };

/** Records a second that one core handles, near the lowest median the benchmarks measure, so the estimate errs on the
 * large side. */
const RECORDS_PER_CORE = 45_000;

/** What a worker group needs to process `gigabytes` a day in records of `recordBytes` each, with no extra room: one
 * worker, or several of the largest size once one is not enough. With `maintains`, one core of each worker is left for
 * table maintenance, since any worker may be assigned a table, and only sizes with enough memory to compact one are used. */
export function sizeFor(gigabytes: number, recordBytes: number, maintains: boolean) {
  const needed = (gigabytes * 1e9) / recordBytes / 86_400 / RECORDS_PER_CORE;
  const forMaintenance = maintains ? 1 : 0;
  const allowed = sizes.filter((size) => size.maintains || !maintains);
  const size =
    allowed.find(({ cores }) => cores - forMaintenance >= needed) ?? allowed[allowed.length - 1];
  return { ...size, workers: Math.ceil(needed / (size.cores - forMaintenance)) };
}
