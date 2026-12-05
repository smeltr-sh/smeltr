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
  /** The first read waits `every` too, for a page that already holds a fresh answer. */
  wait?: boolean;
  /** What the read asks for. A change to what `follow` reads starts the poll again. */
  follow?: () => unknown;
  /** Takes each answer as well as `value`, for a page that keeps it in state of its own. */
  apply?: (answer: T) => void;
};

/** One read at a time, the next `every` after an answer or a failure, while `repeat` holds and the tab is shown.
 * Made while a component starts, it stops with the component. A change to what `repeat` or `follow` reads starts it
 * again, reading at once unless `wait`. An answer is dropped once a newer read has begun, and a read dropped before
 * its answer is read again at once when the poll starts again, unless it is paused. */
export class Polled<T> {
  /** The latest answer: `undefined` until the first, and kept through a failure. */
  value: T | undefined = $state.raw();
  /** The last read's failure, until an answer clears it. */
  error: unknown = $state.raw();
  #now = () => {};
  #repeating = false;
  /** Whether the last read begun has neither answered nor failed. */
  #owed = false;

  constructor(
    read: () => Promise<T>,
    { every, repeat = () => true, follow, wait = false, apply }: Polling<T>,
  ) {
    const ms = typeof every === 'number' ? () => every : every;
    $effect(() => {
      follow?.();
      const again = repeat();
      // `repeat` has just gone false: the poll stops, and this run reads nothing.
      const paused = this.#repeating && !again;
      this.#repeating = again;
      // While the tab is hidden the poll reads nothing. Showing it runs this effect again, which starts the poll afresh.
      if (!tab.shown) return;
      let round = 0;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const later = () => {
        if (untrack(repeat)) timer = setTimeout(tick, untrack(ms));
      };
      const tick = () => {
        clearTimeout(timer);
        const mine = ++round;
        this.#owed = true;
        untrack(read)
          .then(
            (answer) => {
              if (mine !== round) return;
              this.value = answer;
              this.error = undefined;
              apply?.(answer);
            },
            (e: unknown) => {
              if (mine === round) this.error = e;
            },
          )
          .finally(() => {
            if (mine !== round) return;
            this.#owed = false;
            later();
          });
      };
      this.#now = tick;
      if (paused || (wait && !this.#owed)) later();
      else tick();
      return () => {
        round++;
        clearTimeout(timer);
        this.#now = () => {};
      };
    });
  }

  /** Reads at once, dropping the answer to a read in flight. */
  now(): void {
    this.#now();
  }
}
