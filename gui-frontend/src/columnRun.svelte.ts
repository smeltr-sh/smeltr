// A read of a source's columns and first rows by a worker in its group: an SQL source's Run and a table source's Read
// columns.

import { valueAt } from './capture';
import { WorkerRead, type ReadOn } from './workerRead.svelte';
import type { SourceDto } from './api/types';
import type { SqlColumn, SqlVerdict } from './api/capture';

/** How many rows it reads. */
export const RUN_ROWS = 20;

/** How long a read may take, in seconds: the longest the leader allows a capture. */
const RUN_SECS = 300;

/** What a read answered. */
export interface Ran extends ReadOn {
  verdict?: SqlVerdict;
  rows: unknown[][];
  /** What `read` was told it reads. */
  of: string;
}

export const seconds = (ms: number) =>
  ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`;

export class ColumnRun extends WorkerRead {
  columns: SqlColumn[] = $state([]);
  /** What the last read answered. Its capture is kept, so its rows can be saved as a sample, until the next. */
  ran = $state<Ran | null>(null);
  #of = '';

  /** `found` gives the columns to show of those read, and takes them into the source. */
  constructor(name: string, found: (columns: SqlColumn[]) => SqlColumn[]) {
    super(name, RUN_SECS, (status, on) => {
      if (!status.sql) return false;
      const columns = found(status.sql.columns);
      this.columns = columns;
      this.ran = {
        ...on,
        verdict: status.sql.verdict,
        rows: status.records
          .slice(0, RUN_ROWS)
          .map(({ record }) => columns.map((c) => valueAt(record, c.name))),
        of: this.#of,
      };
      return true;
    });
  }

  /** Reads `source`, and `of` with it: what the answer holds for. */
  async read(source: SourceDto, of = '') {
    // What an earlier read found says nothing about this one's source.
    this.ran = null;
    this.columns = [];
    this.#of = of;
    await this.start(source, RUN_ROWS);
  }
}
