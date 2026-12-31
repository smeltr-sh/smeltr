// The branch and the scope being edited, and the reads and writes made in them.

import { editedBy, suggestBranchName } from '../branchNames';
import { bareError, errors, type Weight } from '../errors.svelte';
import { session } from '../session';
import { store, stored } from '../stored';
import { listBranches } from './changes';
import { answered, apiJson } from './client';

// -- the branch being edited ----------------------------------------------
//
// Every config call names the branch it reads or writes, and a write names the
// commit its content was read at too. The leader refuses a write to a branch
// that has moved past that commit.

/** What the fleet runs. It always exists, which is why it is where a
 * branch that stops existing sends you. */
export const MAIN_BRANCH = 'main';
const BRANCH_KEY = 'smeltr-branch';

/** Remembered across visits: a branch is work in flight, and reloading a page
 * onto someone else's default would read a different config than the one that
 * was on screen. A browser that remembers none opens on `main`, what the fleet
 * runs, so its first edit asks where to go (W1). */
function loadBranch(): string {
  return stored(BRANCH_KEY) || MAIN_BRANCH;
}

let branch = loadBranch();

export function currentBranch(): string {
  return branch;
}

/** Leave `name` if it is the branch in hand, because it no longer exists:
 * deploying a change deletes its branch, and so does deleting one by hand.
 * Answers whether it had to move, since the caller then owes a reload --
 * a page holds what it read, and what it read was branch-scoped. */
export function leaveBranch(name: string): boolean {
  if (branch !== name) return false;
  setBranch(MAIN_BRANCH);
  return true;
}

/** Raised when a first write starts branch `detail.to` from `main` (W1). The new branch forks from what was read on
 * `main`, so what was typed there is still about it (`edits.ts`). */
export const BRANCH_STARTED_EVENT = 'smeltr:branch-started';

/** Switch branches. */
export function setBranch(name: string): void {
  branch = name;
  store(BRANCH_KEY, name);
}

/** Where a call against `current` must land. `main` is what deploys move
 * and is never written to directly (W1); a mutation starting there asks which
 * branch to go on, offering a fresh name, and the first edit starts it. A
 * read, and a mutation already on another branch, stay put. */
export function needsBranch(current: string, method: string | undefined): boolean {
  const mutating = !!method && method !== 'GET';
  return mutating && current === MAIN_BRANCH;
}

/** How a write asks which branch to go to when the editor is on `main` (W1).
 * The shell registers this once; a write that finds nobody registered is
 * refused rather than moved somewhere nobody chose. Answering `null` refuses
 * the write, as when the writer chooses not to save or the prompt is already
 * open for another write. */
let askForBranch: ((suggested: string) => Promise<string | null>) | null = null;

export function onBranchNeeded(ask: (suggested: string) => Promise<string | null>) {
  askForBranch = ask;
}

/** The name the branch prompt offers for an edit of `what`: whoever is signed in, and `what`, numbered past any
 * branch that already has it. Unnumbered when the branches cannot be read; the prompt still checks. */
async function branchFor(what: string): Promise<string> {
  const me = session();
  const who = me.username ?? me.providerLogin?.split('@')[0] ?? '';
  let taken: string[] = [];
  try {
    taken = (await listBranches()).branches.map((b) => b.name);
  } catch {
    // Offered as it is; answering with a branch that exists already takes the ordinary switch.
  }
  return suggestBranchName(who, what, taken);
}

/** Asks which branch an edit of `what` goes to, and moves there. False when none was chosen. */
export async function startBranch(what: string): Promise<boolean> {
  const chosen = askForBranch ? await askForBranch(await branchFor(what)) : null;
  if (!chosen) return false;
  setBranch(chosen);
  if (typeof window !== 'undefined')
    window.dispatchEvent(new CustomEvent(BRANCH_STARTED_EVENT, { detail: { to: chosen } }));
  return true;
}

/** What a write refused for want of a branch answers. Not a failure: nothing
 * broke, and the writer can save again. */
export function noBranchChosen<T>(): T {
  return {
    ok: false,
    errors: [bareError('not saved -- no branch was chosen to save it on')],
  } as T;
}

// -- the scope being edited -------------------------------------------------
//
// Which bundle a config call reads or writes within the branch: the one every
// group draws on, or one group's own (design doc, Control plane). Kept the
// same way the
// branch is -- module state, persisted, a setter that says a reload is owed --
// so a page that holds what it read is never wrong about which bundle that was.

/** Matches `config_file::SHARED_DIR`. Always exists, which is why it is
 * where a scope that stops existing sends you. */
export const SHARED_SCOPE = 'shared';
const SCOPE_KEY = 'smeltr-scope';

function loadScope(): string {
  return stored(SCOPE_KEY) || SHARED_SCOPE;
}

let scope = loadScope();

/** Whether this browser has a scope stored, rather than starting on `shared`. */
export function scopeStored(): boolean {
  return Boolean(stored(SCOPE_KEY));
}

export function currentScope(): string {
  return scope;
}

/** Switch to scope `name`, and open `hash` there when given. The shell mounts
 * the page in view afresh on a switch, so nothing read under the old scope
 * outlives it. */
export function setScope(name: string, hash?: string): void {
  scope = name;
  store(SCOPE_KEY, name);
  if (typeof window !== 'undefined') {
    // The shell draws the scope -- the chip, the rail's hue and the page
    // itself -- from its own copy. A scope switched from anywhere else has to
    // reach it, or the page says one group while the writes go to another.
    window.dispatchEvent(new CustomEvent(SCOPE_EVENT));
    if (hash !== undefined) location.hash = hash;
  }
}

/** The scope moved. */
export const SCOPE_EVENT = 'smeltr:scope';

/** Leave `name` if it is the scope in hand, because the group it names no
 * longer exists -- a group's manifest can live only on a branch, and that
 * branch can go. Same treatment as `leaveBranch`, and for the same reason: a
 * page holds what it read, and what it read was scope-branded. */
export function leaveScope(name: string): boolean {
  if (scope !== name) return false;
  setScope(SHARED_SCOPE);
  return true;
}

export function branched(url: string, name: string = branch): string {
  const sep = url.includes('?') ? '&' : '?';
  return `${url}${sep}branch=${encodeURIComponent(name)}`;
}

/** `rest` within area `inArea`, the chip's unless named: `/api/areas/<area><rest>`. */
export function inArea(rest: string, area: string = scope): string {
  return `/api/areas/${encodeURIComponent(area)}${rest}`;
}

/** The commit a write's content was read at. The leader refuses the write if the branch has moved past it. A write with
 * none is not checked, because its content was read from no commit, such as a new sample's. */
export type Base = ReadAt | string | null | undefined;
/** The commit a page read its content at. A write that takes a page's `ReadAt` as its base moves it on to the commit the
 * write made, because nothing else moved the branch in between. */
export type ReadAt = { readAtCommit: string | null };

/** A read of the current branch. */
export function configRead<T>(url: string, weight?: Weight): Promise<T> {
  return apiJson(branched(url), undefined, weight);
}

/** A write to the current branch, made against `base`. A write reaching `main` asks
 * for a branch first (`needsBranch`), so no caller here can forget and every
 * one of them lands the same way a first edit always has. `weight` is how a
 * failure is shown (`apiJson`). */
export async function configWrite<T extends { commit?: string | null }>(
  url: string,
  init: RequestInit,
  base: Base,
  weight?: Weight,
): Promise<T> {
  // `askForBranch` answers only with a branch this names for the first time -- an existing one
  // takes the caller straight to a reload instead, so its own unseen state is never in play
  // here. The branch still forks from whatever `main` is by the time the write lands, so `base`,
  // read on `main`, lets the leader refuse if `main` moved.
  if (needsBranch(branch, init.method) && !(await startBranch(editedBy(url)))) {
    const refused = noBranchChosen<T>();
    answered(errors.call(init.method!, url, weight ?? 'bar'), refused);
    return refused;
  }
  const page = typeof base === 'string' ? null : base;
  const sent = typeof base === 'string' ? base : base?.readAtCommit;
  const headers = new Headers(init.headers);
  if (sent) headers.set('x-smeltr-base-commit', sent);
  const result = await apiJson<T>(branched(url), { ...init, headers }, weight);
  // A refused save carries no commit, so this fires only where the branch
  // really moved. The shell's review bar counts what is waiting on it, and
  // nothing else would tell it that number just changed.
  if (result.commit && typeof window !== 'undefined')
    window.dispatchEvent(new CustomEvent(SAVED_EVENT));
  if (result.commit && sent && page?.readAtCommit === sent) page.readAtCommit = result.commit;
  return result;
}

/** A save landed on the branch it was aimed at. */
export const SAVED_EVENT = 'smeltr:saved';
