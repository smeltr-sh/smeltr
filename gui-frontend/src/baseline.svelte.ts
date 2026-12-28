import { Load } from './load.svelte';

/** Holds a form against the value it was last loaded or saved as. The form is dirty when `text()` differs from what
 * it returned when that value went on screen; `discard` puts that value back. "Dirty" is the GUI's word for a form
 * with unsaved changes (`InlineSaveBar`'s `dirty`). */
export class Baseline<T> extends Load {
  readonly #show: (value: T) => void;
  readonly #text: () => string;

  /** The value last loaded or saved: null until a load succeeds. */
  value = $state.raw<T | null>(null);
  /** What `text` rendered when `value` went on screen. */
  saved = $state('');
  /** What `text` renders of the form now. */
  text = $derived.by(() => this.#text());
  /** Whether the form's text differs from the saved value: false until loaded. */
  isDirty = $derived.by(() => this.loaded && this.text !== this.saved);

  /** `show` puts a value on the form; `text` renders the form as it would be saved. */
  constructor(show: (value: T) => void, text: () => string) {
    super();
    this.#show = show;
    this.#text = text;
  }

  /** Puts `value` on the form as what is saved, and ends the load. */
  adopt(value: T): void {
    this.put(value);
    this.loading = false;
  }

  /** Puts `value` on the form as what is saved, for a caller that ends the load itself. */
  protected put(value: T): void {
    this.#show(value);
    this.settled(value, this.#text());
  }

  /** Takes `value` as what is saved, and `text` as what the form rendered for it, and leaves the form as it is: what
   * was typed while a save was under way stays on the form, unsaved. */
  settled(value: T, text: string): void {
    this.value = value;
    this.saved = text;
  }

  /** Puts the saved value back on the form; does nothing before a value is loaded. */
  discard(): void {
    if (this.value !== null) this.#show(this.value);
  }

  /** A read that throws, or answers nothing, fails the load. */
  async load(read: () => Promise<T | null | undefined>): Promise<void> {
    await this.run(async () => {
      const value = await read();
      if (value) this.adopt(value);
      return !!value;
    });
  }
}
