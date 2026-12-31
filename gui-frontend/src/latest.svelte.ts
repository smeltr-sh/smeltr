import { errorMessage } from './api/client';

/** A call that a page makes again as what it shows changes, such as the preview of steps being edited. Only the newest
 * call's answer is taken, so an older one that arrives late never replaces it. */
export class Latest {
  /** Whether the newest call is still out. */
  running = $state(false);
  /** Why the last answer taken was a failure, or `''`. It stays while the next call is out, so that it does not blink. */
  error = $state('');
  #asks = 0;

  /** Makes `call`. If it is still the newest when it ends, `took` gets its answer, or `failed` gets the error it threw. */
  async ask<T>(
    call: () => Promise<T>,
    took: (answer: T) => void = () => {},
    failed: (e: unknown) => void = () => {},
  ) {
    const ask = ++this.#asks;
    this.running = true;
    try {
      const answer = await call();
      if (ask !== this.#asks) return;
      this.error = '';
      took(answer);
    } catch (e) {
      if (ask !== this.#asks) return;
      this.error = errorMessage(e);
      failed(e);
    } finally {
      if (ask === this.#asks) this.running = false;
    }
  }
}
