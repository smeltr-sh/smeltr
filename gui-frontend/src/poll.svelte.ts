// What a page shows of something the leader keeps changing: read again and again while the page is open.

import { untrack } from 'svelte';

/** Whether this tab is shown, for every poll at once. */
const tab = $state({ shown: typeof document === 'undefined' || !document.hidden });
if (typeof document !== 'undefined')
  document.addEventListener('visibilitychange', () => (tab.shown = !document.hidden));

/** How often a `Polled` reads, and what else takes its answers. */
export type Polling<T> = {
  /** Milliseconds from an answer or a failure to the next read; a function is called when that read is scheduled. */
  every: number | (() => number);
  /** Whether to read again, asked after each answer or failure; false reads once. */
  repeat?: () => boolean;
  /** The page already holds a fresh answer whenever `repeat` turns true, so the next read waits `every`. */
  wait?: boolean;
  /** What the read asks for. A change to what `follow` reads drops the read in flight and reads at once. */
  follow?: () => unknown;
  /** Takes each answer as well as `value`, for a page that keeps it in state of its own. */
  apply?: (answer: T) => void;
};

/** Where a poll stands, which is all that decides its next read. */
export type PollState = {
  /** Whether the tab is shown. */
  shown: boolean;
  /** Whether a read has begun and not yet answered or failed. */
  out: boolean;
  /** What `repeat` says now. */
  live: boolean;
  /** When the last read answered or failed, or `null` when the poll has nothing current: it has not read yet, or
   * what it asks for has changed. */
  at: number | null;
  every: number;
  now: number;
};

/** Milliseconds until the next read, or `null` for none until the state changes. One read at a time, only while
 * the tab is shown. A poll with nothing current reads at once, live or not; a live one reads once its answer is
 * `every` old. */
export function nextRead(s: PollState): number | null {
  if (!s.shown || s.out) return null;
  if (s.at === null) return 0;
  return s.live ? Math.max(0, s.at + s.every - s.now) : null;
}

/** Reads as `nextRead` says, again whenever what decides it changes. Made while a component starts, it stops with
 * the component. An answer is dropped once a newer read has begun. */
export class Polled<T> {
  /** The latest answer: `undefined` until the first, and kept through a failure. */
  value: T | undefined = $state.raw();
  /** The last read's failure, until an answer clears it. */
  error: unknown = $state.raw();
  #at: number | null = null;
  #out = false;
  /** Counts the reads begun, so an answer can tell whether a newer read has begun since. */
  #round = 0;
  #timer: ReturnType<typeof setTimeout> | undefined;
  #schedule = () => {};

  constructor(
    read: () => Promise<T>,
    { every, repeat = () => true, follow, wait = false, apply }: Polling<T>,
  ) {
    const ms = typeof every === 'number' ? () => every : every;
    if (wait) this.#at = Date.now();
    const tick = () => {
      const mine = ++this.#round;
      this.#out = true;
      // Settled before `apply`, so a change `apply` makes finds this read done.
      const settled = () => {
        if (mine !== this.#round) return false;
        this.#at = Date.now();
        this.#out = false;
        return true;
      };
      untrack(read).then(
        (answer) => {
          if (!settled()) return;
          this.value = answer;
          this.error = undefined;
          apply?.(answer);
          this.#schedule();
        },
        (e: unknown) => {
          if (!settled()) return;
          this.error = e;
          this.#schedule();
        },
      );
    };
    this.#schedule = () => {
      clearTimeout(this.#timer);
      const next = untrack(() =>
        nextRead({
          shown: tab.shown,
          out: this.#out,
          live: repeat(),
          at: this.#at,
          every: ms(),
          now: Date.now(),
        }),
      );
      if (next === 0) tick();
      else if (next !== null) this.#timer = setTimeout(tick, next);
    };

    let started = false;
    let asked: unknown;
    let live = false;
    $effect(() => {
      const ask = follow?.();
      const nowLive = repeat();
      void tab.shown;
      untrack(() => {
        if (started && !Object.is(ask, asked)) this.#forget();
        else if (wait && nowLive && !live) this.#at = Date.now();
        started = true;
        asked = ask;
        live = nowLive;
        this.#schedule();
      });
    });
    // Its own effect, which tracks nothing, so that only the component going runs it.
    $effect(() => () => {
      this.#round++;
      clearTimeout(this.#timer);
      this.#schedule = () => {};
    });
  }

  /** Drops the read in flight, and leaves the poll with nothing current. */
  #forget() {
    this.#round++;
    this.#out = false;
    this.#at = null;
  }

  /** Reads at once, or once the tab is shown, dropping the answer to a read in flight. */
  now(): void {
    this.#forget();
    this.#schedule();
  }
}
