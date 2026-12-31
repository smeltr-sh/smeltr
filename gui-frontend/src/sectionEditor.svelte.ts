/**
 * One file of the bundle, edited as a whole and saved as a whole.
 *
 * A section page -- sources, destinations, lookup tables, routes --
 * reads its file out of the config, holds what the reader types until it is
 * saved, and writes the file back against the commit it read. The page keeps
 * the value itself, in `$state` of its own, which its template and its dialogs
 * edit; this holds everything around that value: the load, the saved baseline
 * and the commit it was read at, the dirty check, the edit held for the tab's
 * life (`edits.ts`), and the save with the two refusals a save can meet -- a
 * message, or a branch that moved (`SaveConflict`).
 *
 * A page that writes several files makes one of these for each, and saves them
 * in one commit through `SectionEditors`.
 */

import type { MutationResult, SaveConflict } from './api/client';
import type { FileConfigDto, GetConfigResult } from './api/types';
import { getConfig } from './api/config';
import { HeldEditor, type HeldOptions } from './heldEditor.svelte';
import { saveArrayFromJson, type JsonSaveResult } from './page';
import type { Validation } from './validation.svelte';

export type SectionOptions<T> = HeldOptions<T> & {
  /** This file's part of the config. */
  pick: (config: FileConfigDto) => T;
  /** Writes the file, against the commit it was read at. */
  put: (value: T, readAtCommit: string | null) => Promise<MutationResult>;
  /** The name a person reads for the file, where it differs from `file`: "lookup tables". */
  what?: string;
  /** Places the errors a save refuses on the fields they name. */
  validation?: Validation;
  /** The rest of what the page reads from the config, once this file is in. */
  onLoaded?: (config: FileConfigDto, res: GetConfigResult) => void | Promise<void>;
  /** What else a discard puts back. */
  onDiscard?: () => void;
};

export class SectionEditor<T> extends HeldEditor<T> {
  readonly file: string;
  /** The name a person reads for the file. */
  readonly what: string;
  /** The files the page writes: only this one. */
  readonly all: Section[] = [this];
  readonly #opts: SectionOptions<T>;

  /** Something else in the bundle does not validate. The file still loaded,
   * so this is a banner, not a reason to hide the page. */
  bundleProblems = $state<string[]>([]);

  constructor(file: string, opts: SectionOptions<T>) {
    super(() => file, opts);
    this.file = file;
    this.what = opts.what ?? file;
    this.#opts = opts;
  }

  async load(): Promise<void> {
    await this.loadAlong([]);
  }

  /** Loads this file, and each of `rest` from the same read. */
  async loadAlong(rest: Section[]): Promise<void> {
    this.bundleProblems = [];
    await this.run(async () => {
      const res = await getConfig();
      if (!(await this.adoptRead(res))) return false;
      for (const e of rest) await e.adoptRead(res);
      return true;
    });
  }

  /** Takes this file out of a config read, with the held edit and the rest the
   * page reads from it. False when the read carried no config. */
  async adoptRead(res: GetConfigResult): Promise<boolean> {
    if (!res.config) return false;
    this.adoptAt(this.#opts.pick(res.config), res.commit);
    this.bundleProblems = res.ok ? [] : res.errors.map((e) => e.message);
    await this.#opts.onLoaded?.(res.config, res);
    // The page shows once what `onLoaded` reads is in. This also ends the load of an editor filled from another's
    // read; such an editor runs no `load` of its own.
    this.loading = false;
    return true;
  }

  discard(): void {
    this.#opts.set(this.parse(this.saved));
    this.conflict = null;
    this.#opts.validation?.clear();
    this.#opts.onDiscard?.();
  }

  /** True when it landed. `value` is what is sent, where it is not the value on screen as it stands. */
  async save(value: T = this.#opts.get()): Promise<boolean> {
    const { put, validation } = this.#opts;
    const request = () => put(value, this.readAtCommit);
    const res = await this.send(value, () => (validation ? validation.save(request) : request()));
    return res?.ok ?? false;
  }

  /** What is on screen now. When a save that sent this file beside another succeeds at `commit`, this is what is saved
   * at `commit`. */
  sending(): (commit: string | null) => void {
    const value = this.#opts.get();
    const sent = this.textOf(value);
    return (commit) => {
      this.settled(value, sent);
      this.readAtCommit = commit;
    };
  }

  /** Backs the "Edit JSON" page of a file that is a list. */
  saveFromJson<U>(this: SectionEditor<U[]>, text: string): Promise<JsonSaveResult> {
    return saveArrayFromJson<U>(text, this.what, async (items) => {
      const res = await this.#opts.put(items, this.readAtCommit);
      if (res.ok) {
        this.put(items);
        this.readAtCommit = res.commit ?? null;
      }
      return res.ok;
    });
  }
}

/** What `SectionEditors` asks of each file, whatever its value. */
type Section = Pick<
  SectionEditor<unknown>,
  | 'what'
  | 'bundleProblems'
  | 'moved'
  | 'restoreHeld'
  | 'dropHeld'
  | 'loading'
  | 'loadFailed'
  | 'isDirty'
  | 'saving'
  | 'conflict'
  | 'readAtCommit'
  | 'adoptRead'
  | 'loadAlong'
  | 'discard'
  | 'save'
  | 'sending'
>;

/** The files one page writes, saved in one commit by the first file's `put`, which sends them all. One read fills
 * them all. */
export class SectionEditors {
  readonly all: Section[];

  constructor(...all: Section[]) {
    this.all = all;
  }

  get loading(): boolean {
    return this.all.some((e) => e.loading);
  }
  get loadFailed(): boolean {
    return this.all.some((e) => e.loadFailed);
  }
  get isDirty(): boolean {
    return this.all.some((e) => e.isDirty);
  }
  get saving(): boolean {
    return this.all.some((e) => e.saving);
  }
  get conflict(): SaveConflict | null {
    return this.all.find((e) => e.conflict)?.conflict ?? null;
  }
  get readAtCommit(): string | null {
    return this.all[0].readAtCommit;
  }
  /** Called when a write made beside these, such as a dialog's, has moved the branch. */
  set readAtCommit(commit: string | null) {
    for (const e of this.all) e.readAtCommit = commit;
  }

  async load(): Promise<void> {
    const [first, ...rest] = this.all;
    for (const e of rest) e.loading = true;
    await first.loadAlong(rest);
    for (const e of rest) {
      e.loadFailed = first.loadFailed;
      e.loading = false;
    }
  }

  discard(): void {
    for (const e of this.all) e.discard();
  }

  /** True when the files were saved; a refusal saves none of them. */
  async save(): Promise<boolean> {
    const [first, ...rest] = this.all;
    const landing = rest.map((e) => e.sending());
    if (!(await first.save())) return false;
    for (const land of landing) land(first.readAtCommit);
    return true;
  }
}
