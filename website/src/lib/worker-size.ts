/** Records a second that one core handles, near the lowest median the benchmarks measure, so the estimate errs on the
 * large side. */
const RECORDS_PER_CORE = 45_000;
const GIB_PER_CORE = 2;
const LARGEST_CORES = 32;

/** What a worker group needs to process `gigabytes` a day in records of `recordBytes` each, with no extra room: one
 * worker, or several of the largest size once one is not enough. */
export function sizeFor(gigabytes: number, recordBytes: number) {
  const needed = (gigabytes * 1e9) / recordBytes / 86_400 / RECORDS_PER_CORE;
  const cores = [2, 4, 8, 16].find((cores) => cores >= needed) ?? LARGEST_CORES;
  return { workers: Math.ceil(needed / cores), cores, gib: cores * GIB_PER_CORE };
}
