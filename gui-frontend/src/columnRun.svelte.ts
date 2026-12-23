// A read of a source's columns and first rows by a worker in its group: an SQL source's Run and a table source's Read
// columns. It is a capture of the source as it stands on the page.

import { onDestroy } from 'svelte';
import { settled, valueAt } from './capture';
import { CaptureSession, groupToAsk } from './captureSession.svelte';
import type { SourceDto, SqlColumn, SqlVerdict } from './api';

/** How many rows it reads. */
export const RUN_ROWS = 20;
/** How long it waits for a worker before it gives up. */
const RUN_SECS = 30;

/** What a read answered. */
export interface Ran {
  verdict?: SqlVerdict;
  rows: unknown[][];
  worker: string;
  ms: number;
  /** What `start` was told it reads. */
  of: string;
}

export const seconds = (ms: number) =>
  ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`;

/** Made as its component is, which it asks for its group and ends with. */
export class ColumnRun {
  group = $state('');
  error = $state('');
  columns: SqlColumn[] = $state([]);
  /** What the last read answered. Its capture is kept, so its rows can be saved as a sample, until the next. */
  ran = $state<Ran | null>(null);
  /** Where a read that failed ran, and for how long. */
  failed = $state<{ worker: string; ms: number } | null>(null);
  readonly capture = new CaptureSession((e) => (this.error = e));
  running = $derived(
    this.capture.session !== '' && !(this.capture.status && settled(this.capture.status)),
  );
  #started = 0;
  #of = '';
  /** The session whose answer was read: a status polled again is not read twice. */
  #read = '';

  /** The read as its button names it. */
  #name: string;

  /** `found` gives the columns to show of those read, and takes them into the source. */
  constructor(name: string, found: (columns: SqlColumn[]) => SqlColumn[]) {
    this.#name = name;
    groupToAsk((g) => (this.group = g));
    onDestroy(() => this.capture.destroy());
    $effect(() => {
      const status = this.capture.status;
      if (!status || !settled(status) || this.#read === this.capture.session) return;
      this.#read = this.capture.session;
      const ms = performance.now() - this.#started;
      const worker = status.workers[0]?.worker ?? '';
      const failed = status.ended.map(([, end]) => end).find((end) => typeof end !== 'string');
      if (failed) {
        this.error = failed.failed.trim();
        this.failed = { worker, ms };
      } else if (!status.sql) this.error = 'No worker in the group answered.';
      if (!status.sql) return;
      const columns = found(status.sql.columns);
      this.columns = columns;
      this.ran = {
        verdict: status.sql.verdict,
        rows: status.records
          .slice(0, RUN_ROWS)
          .map(({ record }) => columns.map((c) => valueAt(record, c.name))),
        worker,
        ms,
        of: this.#of,
      };
    });
  }

  /** Reads `source`, and `of` with it: what the answer holds for. */
  async start(source: SourceDto, of = '') {
    this.error = '';
    // What an earlier read found says nothing about this one's source.
    this.ran = null;
    this.columns = [];
    this.failed = null;
    await this.capture.discard();
    if (!this.group) {
      this.error = `No worker group to run it: ${this.#name} asks a worker in the source’s worker group.`;
      return;
    }
    this.#started = performance.now();
    this.#of = of;
    await this.capture.start({
      group: this.group,
      source,
      maxMatches: RUN_ROWS,
      deadlineSecs: RUN_SECS,
    });
  }
}
