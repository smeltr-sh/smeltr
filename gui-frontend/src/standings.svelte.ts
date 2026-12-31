import { editable } from './access';
import { runTests } from './api/tests';
import { Latest } from './latest.svelte';
import { standingOf, type Standing } from './objectChanges';

/**
 * Where each test it is asked to run stands on the branch, by test id, as the run comes back: the sample menu's
 * marks. `of` is absent where nothing is run (a viewer, who may not run tests, or no tests) or the run failed, and
 * empty while it is in flight. Only the last run asked for lands.
 */
export class Standings {
  of: Record<string, Standing> | undefined = $state();
  #running = new Latest();

  run(ids: string[]): Promise<void> {
    // An empty `ids` would run every test.
    const runs = editable() && ids.length > 0;
    this.of = runs ? {} : undefined;
    return this.#running.ask(
      async () => (runs ? runTests({ ids }) : null),
      (res) => {
        this.of = res?.ok
          ? Object.fromEntries(res.results.map((r) => [r.id, standingOf(r)]))
          : undefined;
      },
      () => (this.of = undefined),
    );
  }
}
