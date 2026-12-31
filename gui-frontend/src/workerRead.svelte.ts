// What a form asks a worker in its group to read of a system before anything is deployed: an SQL source's Run, a table
// source's Read columns, or an SFTP server's host key. It is a capture of a source as the form has it now.

import { onDestroy } from 'svelte';
import { CaptureSession, groupToAsk } from './captureSession.svelte';
import type { SourceDto } from './api/types';
import type { CaptureStatus } from './api/capture';

/** How long a read waits for a worker to answer before it gives up. */
export const ANSWER_SECS = 30;

/** Which worker a read ran on, and for how long. */
export interface ReadOn {
  worker: string;
  ms: number;
}

/** Made as its component is, which it asks for its group and ends with. */
export class WorkerRead {
  group = $state('');
  error = $state('');
  /** Where a read that failed ran. */
  failed = $state<ReadOn | null>(null);
  /** The last read's capture, kept until the next. */
  readonly capture = new CaptureSession((e) => (this.error = e));
  /** True until the capture is over. A worker still reading when its time is up never says it stopped, so the form does
   * not wait for it. */
  running = $derived(this.capture.session !== '' && !this.capture.status?.done);
  /** What a running read is doing, as the leader last said. */
  progress = $derived.by(() => {
    const on = this.capture.status?.workers.find((w) => w.state !== 'waiting');
    const secs = Math.floor((performance.now() - this.#started) / 1000);
    return on
      ? `Running on worker ${on.worker} in group ${this.group} · ${secs} s`
      : `Asking a worker in ${this.group}…`;
  });
  #started = 0;
  /** How long the read may take. */
  #secs: number;
  /** The session whose answer was read: a status polled again is not read twice. */
  #read = '';

  /** The read as its button names it. */
  #name: string;

  /** `took` takes what a read found, and answers whether it found anything. */
  constructor(name: string, secs: number, took: (status: CaptureStatus, on: ReadOn) => boolean) {
    this.#name = name;
    this.#secs = secs;
    groupToAsk((g) => (this.group = g));
    onDestroy(() => this.capture.destroy());
    $effect(() => {
      const status = this.capture.status;
      if (!status || this.#read === this.capture.session) return;
      const ms = performance.now() - this.#started;
      const silent = ms >= ANSWER_SECS * 1000 && status.workers.every((w) => w.state === 'waiting');
      if (!status.done) {
        if (silent) void this.capture.stop();
        return;
      }
      this.#read = this.capture.session;
      const on = { worker: status.workers[0]?.worker ?? '', ms };
      const ends = status.ended.map(([, end]) => end).filter((end) => end !== 'deadline');
      const failed = ends.find((end) => typeof end !== 'string');
      const found = took(status, on);
      if (failed) {
        this.error = failed.failed.trim();
        this.failed = on;
      } else if (!found && silent) this.error = 'No worker in the group answered.';
      else if (!status.stopped && ends.length === 0 && status.records.length === 0) {
        this.error = `No row came within ${this.#secs} s`;
        this.failed = on;
      }
    });
  }

  /** Reads `source`, at most `maxMatches` records of it. */
  async start(source: SourceDto, maxMatches: number) {
    this.error = '';
    this.failed = null;
    await this.capture.discard();
    if (!this.group) {
      this.error = `${this.#name} asks a worker in a worker group, and there is none.`;
      return;
    }
    this.#started = performance.now();
    await this.capture.start({ group: this.group, source, maxMatches, deadlineSecs: this.#secs });
  }
}
