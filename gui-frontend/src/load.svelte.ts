import { reported } from './errors.svelte';

/** A page's load: `run` does it, and the page reads from this whether it is under way or has failed. A failure that
 * the load throws is `reported` rather than thrown on. */
export class Load {
  /** True until the first load ends, and while a later one is under way. */
  loading = $state(true);
  /** Whether the last load failed. */
  loadFailed = $state(false);
  /** Whether the last load succeeded: false while loading and after a failed load. */
  loaded = $derived(!this.loading && !this.loadFailed);

  /** Runs `step` as the load. The load fails if `step` throws or answers false. */
  async run(step: () => Promise<boolean | void>): Promise<void> {
    this.loading = true;
    this.loadFailed = false;
    try {
      if ((await step()) === false) this.loadFailed = true;
    } catch (e) {
      this.loadFailed = true;
      reported(e);
    } finally {
      this.loading = false;
    }
  }
}
