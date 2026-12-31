import { onDestroy } from 'svelte';
import { SAVED_EVENT, type MutationResult, type SaveConflict, type SavedDetail } from './api';
import { Baseline } from './baseline.svelte';
import { summarizeChanges, type ChangeRow } from './diff';
import { hold, verdictFor, type Held } from './edits';
import { errors, reported } from './errors.svelte';

export type HeldOptions<T> = {
  /** The value on screen: the page's own `$state`, read and written through these. */
  get: () => T;
  set: (value: T) => void;
  /** The value as the baseline compares it, and as it is kept unless `held` says otherwise. JSON, unless JSON cannot
   * carry the value as is. */
  text?: (value: T) => string;
  /** Reads back what was kept, for a restore. */
  parse?: (text: string) => T;
  /** What is kept for the edit, where that is not its text alone (`Held`). */
  held?: () => Pick<Held, 'value' | 'signature' | 'label'>;
  /** For an edit that costs more to build than the dirty check should: keeps it a moment after it is made, and at once
   * when the page is left. `reads` names what it depends on, because the edit is not built until then. */
  heldAfter?: { ms: number; reads: () => void };
  /** What bringing `held` back would change about the file, which is `fresh`. */
  changes?: (fresh: string, held: string) => ChangeRow[];
};

/** A form over one file of the bundle: the commit the file was read at, the edit kept for the tab's life (`edits.ts`),
 * and a save with the two refusals it can meet, a message or a branch that moved (`SaveConflict`). */
export class HeldEditor<T> extends Baseline<T> {
  readonly #file: () => string;
  readonly #opts: HeldOptions<T>;
  protected readonly textOf: (value: T) => string;
  protected readonly parse: (text: string) => T;

  saving = $state(false);
  conflict = $state<SaveConflict | null>(null);
  /** The commit `saved` was read at. A save is made against it,
   * not against the shared base, which another page's read can move. */
  readAtCommit: string | null = $state(null);
  /** Set when an edit held from an earlier visit was made against a different
   * file than the one just read. What is on screen stays the file; the panel
   * offers the edit. */
  moved: { value: string; rows: ChangeRow[] } | null = $state(null);
  /** The page is off the screen. A slow answer can still arrive then, and must
   * leave the address and the next editor alone. */
  gone = false;

  /** Make it while a component is made: it keeps the edit through an effect of that component. `file` is the name the
   * edit is kept under. */
  constructor(file: () => string, opts: HeldOptions<T>) {
    const text = opts.text ?? ((value: T) => JSON.stringify(value));
    super(opts.set, () => text(opts.get()));
    this.#file = file;
    this.#opts = opts;
    this.textOf = text;
    this.parse = opts.parse ?? ((held) => JSON.parse(held) as T);

    // The edit, held for the tab's life rather than this component's: leaving
    // this page destroys the component, since `App.svelte` draws one page per arm
    // of its `{#if}`, and the work should outlive that.
    //
    // This is the only thing that writes the record while the file's name
    // stays the same, so
    // there is no list of paths that must remember to clear it. A page that is
    // clean holds nothing, and every way of becoming clean -- a save landing,
    // Discard, the reader undoing what they typed -- runs through here. It is left
    // alone while the panel is up, because what is on screen then is the file and
    // not the edit.
    let pending: (() => void) | null = null;
    $effect(() => {
      pending = null;
      if (!this.loaded || this.moved) return;
      const [name, baseline, readAtCommit] = [file(), this.saved, this.readAtCommit];
      const keep = () =>
        hold(name, { ...(opts.held?.() ?? { value: this.text }), baseline, readAtCommit });
      if (!opts.heldAfter) return keep();
      void this.text;
      opts.heldAfter.reads();
      pending = keep;
      const later = setTimeout(() => {
        pending?.();
        pending = null;
      }, opts.heldAfter.ms);
      return () => clearTimeout(later);
    });
    // Another save on this page, such as a sample's, also moves the branch. If it was made against the commit this file
    // was read at, nobody else changed this file in between.
    const follow = ({ detail }: CustomEventInit<SavedDetail>) => {
      if (detail?.base && detail.base === this.readAtCommit) this.readAtCommit = detail.commit;
    };
    addEventListener(SAVED_EVENT, follow);
    onDestroy(() => {
      removeEventListener(SAVED_EVENT, follow);
      this.gone = true;
      pending?.();
    });
  }

  /** Puts the file on screen as it was read at `commit`, or the edit kept for it. */
  adoptAt(value: T, commit: string | undefined): void {
    this.put(value);
    this.readAtCommit = commit ?? null;
    this.adoptHeld();
  }

  /** What `edits.ts` holds for this file, now that `saved` is what the file
   * says. A restore goes straight on screen. A moved edit waits in `moved` for
   * the reader to choose.
   *
   * `readAtCommit` stays the commit just read, not the one in the record. The
   * record's is what `hold` is given, so the next save after a restore carries
   * the commit its edit was typed at, but the comparison just made is the
   * stronger check and it is per file: a restore proved the file has not moved,
   * and a reader who brings a moved edit back has seen what it writes over.
   * Sending the older commit would refuse both for a save somebody made to a
   * different file on this branch. */
  adoptHeld(): void {
    const verdict = verdictFor(this.#file(), this.saved);
    this.moved = null;
    if (verdict.kind === 'restore') {
      this.#opts.set(this.parse(verdict.held.value));
    } else if (verdict.kind === 'moved') {
      const { value } = verdict.held;
      this.moved = { value, rows: (this.#opts.changes ?? summarizeChanges)(verdict.fresh, value) };
    }
  }

  /** Brings the moved edit back over the file. */
  restoreHeld(): void {
    if (!this.moved) return;
    this.#opts.set(this.parse(this.moved.value));
    this.moved = null;
  }

  /** Leaves the file as it is. Clean again, so the effect forgets the record. */
  dropHeld(): void {
    this.moved = null;
  }

  /** Sends `value` with `request`, and takes it as what is saved once it lands. A branch that moved is not an error
   * message: it is the one refusal the writer can still act on, so it goes to `conflict`. Answers null when the request
   * threw. */
  async send(value: T, request: () => Promise<MutationResult>): Promise<MutationResult | null> {
    this.saving = true;
    this.conflict = null;
    // Captured before the await: an edit made while this request is in flight must still
    // read as unsaved, not be folded into the baseline this request never sent.
    const submitted = this.textOf(value);
    try {
      const res = await request();
      if (res.ok) {
        this.settled(value, submitted);
        this.readAtCommit = res.commit ?? null;
      } else if (res.conflict) {
        this.conflict = res.conflict;
        // The panel on the page shows this. Once the page is gone, the error bar does.
        if (!this.gone) errors.shown(res.errors);
      }
      return res;
    } catch (e) {
      reported(e);
      return null;
    } finally {
      this.saving = false;
    }
  }
}
