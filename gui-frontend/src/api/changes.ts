// Branches as changes: their review, their conflicts, their deployment and the history of `main`.

import { apiJson, json, post, readJson, type ApiError } from './client';
import type { ConfigSection } from './config';

/** A branch opened for review. `state` is `open` or `closed`; `reason` is why
 * it was closed, and is empty while it is open. Times are unix seconds. */
export type ChangeDto = {
  state: string;
  title: string;
  description: string;
  opened: number;
  updated: number;
  reason: string;
  /** Who opened the change, as their name. */
  author: string;
  /** The opener's account, when the change was opened by a signed-in account. */
  authorId?: string;
};

/** `commits` is what the branch has that `main` does not, `behind` what `main`
 * has that it does not -- which is what makes a change stale. */
export type BranchDto = {
  name: string;
  head: string;
  /** The commit the branch left `main` at: what its objects are compared against. */
  base: string;
  lastSave: number;
  commits: number;
  behind: number;
  touches: string[];
  change?: ChangeDto;
  /** Present only while a git remote is set. */
  push?: PushDto;
};

/** Where a branch stands against the host's branch of the same name. `waiting` is not pushed yet, or
 * a push that failed and will be retried; its `message` is why it failed, and empty when it is simply
 * next in line. `refused` is the host's branch holding commits this leader did not push; `hostTip` is
 * the host's commit, absent when the host has no such branch. */
export type PushDto = {
  state: 'pushed' | 'waiting' | 'refused';
  message: string;
  hostTip?: string;
};

export interface ListBranchesResult {
  branches: BranchDto[];
  /** The remote's URL, present only while one is set. Review and merge then happen on the host, unless
   * `approvePushes`. */
  remote?: string;
  /** Approve pushes to the remote's main. */
  approvePushes: boolean;
}

/** Every branch but `main`, which is what deploys move rather than work in
 * flight. */
export function listBranches(): Promise<ListBranchesResult> {
  return readJson('/api/branches');
}

/** What every branch, change and deploy call answers. `head` is where the ref
 * ended up, so an editor can send it as its base on the next save. `warning`
 * is about the state the call succeeded into -- a merge that landed on a tree
 * that no longer loads -- and is not an error. */
export interface BranchMutationResult {
  ok: boolean;
  errors: ApiError[];
  head?: string;
  warning?: string;
  /** What bringing a change current needs a side chosen for; nothing was written. */
  conflicts?: MergeConflicts;
  /** What is wrong with deploying the commit a deploy was asked for, and what
   * each group's workers do once it is deployed. Nothing was deployed; the same
   * request with `confirm` deploys it. */
  problems?: { group: string; why: string; effect: string }[];
}

/** A side of a merge: `main`, or the branch being brought current with it. */
export type MergeSide = 'main' | 'work';

/** One file both sides changed, or one object (`id`) of a section file. A
 * version is `null` on a side that does not have it. */
export interface MergeConflict {
  path: string;
  id?: string;
  base: string | null;
  main: string | null;
  work: string | null;
}

/** The conflicts, and the two tips they were found at. A choice is only good
 * against the same two. */
export interface MergeConflicts {
  main: string;
  work: string;
  conflicts: MergeConflict[];
}

/** Starts branch `name` at the commit `from`, or at `main`. */
export function createBranch(name: string, from?: string): Promise<BranchMutationResult> {
  return post('/api/branches', { name, from });
}

export function deleteBranch(name: string): Promise<BranchMutationResult> {
  return apiJson(`/api/branches/${encodeURIComponent(name)}`, { method: 'DELETE' });
}

export interface OverwriteResult {
  ok: boolean;
  errors: ApiError[];
}

/** Push a refused branch at `tip` over the host's, but only while the branch is still at `tip`
 * and the host at `hostTip` -- the commits the person was shown and agreed to. `null` is the host
 * having no such branch. */
export function overwriteBranch(
  name: string,
  tip: string,
  hostTip: string | null,
): Promise<OverwriteResult> {
  return post(`/api/branches/${encodeURIComponent(name)}/overwrite`, { tip, hostTip }, 'quiet');
}

/** `status` is `A`, `M` or `D`. */
export type FileChangeDto = {
  path: string;
  status: string;
  added: number;
  removed: number;
};

export interface DiffResult {
  ok: boolean;
  errors: ApiError[];
  files: FileChangeDto[];
  /** Unified diff, for the whole change or for `path` alone. */
  diff: string;
}

export function branchDiff(name: string, path?: string): Promise<DiffResult> {
  const q = path ? `?path=${encodeURIComponent(path)}` : '';
  return apiJson(`/api/branches/${encodeURIComponent(name)}/diff${q}`);
}

/** What landed between two commits. A refused save names both, and this is
 * what the writer holding the only copy of their change reads. */
export function commitDiff(from: string, to: string, path?: string): Promise<DiffResult> {
  const q = new URLSearchParams({ from, to });
  if (path) q.set('path', path);
  return apiJson(`/api/main/diff?${q}`);
}

/** A change was opened, closed or retitled. */
export const CHANGE_EVENT = 'smeltr:change';

/** The shell's review bar says whether a branch is open for review, and the
 * page that changed that is still on screen, so no hash change tells it. */
async function announced(call: Promise<BranchMutationResult>): Promise<BranchMutationResult> {
  const res = await call;
  if (res.ok && typeof window !== 'undefined') window.dispatchEvent(new CustomEvent(CHANGE_EVENT));
  return res;
}

/** Open a branch for review against `main`. The title becomes the commit
 * message the deploy carries onto `main`. */
export function openChange(
  branch: string,
  title: string,
  description: string,
): Promise<BranchMutationResult> {
  return announced(
    post(`/api/branches/${encodeURIComponent(branch)}/open`, { title, description }, 'quiet'),
  );
}

/** Closing keeps the branch, so no work is lost. A reason is offered and
 * never required (W6). */
export function closeChange(branch: string, reason: string): Promise<BranchMutationResult> {
  return announced(post(`/api/branches/${encodeURIComponent(branch)}/close`, { reason }, 'quiet'));
}

/** Rename an open change. The title is `main`'s commit subject and the
 * description its body, so this is the last chance to say what shipped in
 * words a person chose. */
export function retitleChange(
  branch: string,
  title: string,
  description: string,
): Promise<BranchMutationResult> {
  return announced(
    apiJson(
      `/api/branches/${encodeURIComponent(branch)}`,
      json('PATCH', { title, description }),
      'quiet',
    ),
  );
}

/** What an inline comment sits on: an object of the change (and, for a
 * pipeline, one of its steps, by the step's id), or a line of a file as it
 * stood at the branch head the comment was written at. */
export type CommentAnchor =
  | { kind: 'object'; area: string; section: ConfigSection; objectId: string; step?: string }
  | { kind: 'line'; path: string; line: number };

/** One thing that happened to a change. `opened`, `renamed` and `reopened`
 * carry the title and description they left it with; `closed` carries the
 * reason as `text`, `comment` and the two review verdicts their body (a
 * verdict's may be empty), and `saved` the commit's subject and `commit`.
 *
 * A comment that starts a thread may carry an `anchor`; a reply carries
 * `replyTo`, the id of the comment that started its thread, and sits where
 * that one does. `resolved` and `unresolved` carry `replyTo` too, and the
 * latest of them says whether the thread is resolved. */
export interface TimelineEvent {
  kind:
    | 'opened'
    | 'renamed'
    | 'reopened'
    | 'closed'
    | 'comment'
    | 'saved'
    | 'approved'
    | 'changes-requested'
    | 'resolved'
    | 'unresolved';
  /** The marker commit that records the event; a save has none. */
  id?: string;
  /** Unix seconds. */
  time: number;
  author: string;
  authorId?: string;
  title?: string;
  description?: string;
  text?: string;
  commit?: string;
  /** The commit a save was made on. */
  parent?: string;
  anchor?: CommentAnchor;
  /** The branch head when the comment was written. */
  at?: string;
  replyTo?: string;
  /** A later save changed what the comment sits on. */
  outdated?: boolean;
}

export interface TimelineResult {
  ok: boolean;
  errors: ApiError[];
  /** Oldest first. */
  events: TimelineEvent[];
}

/** What happened to the change on `branch`, oldest first. */
export function changeTimeline(branch: string): Promise<TimelineResult> {
  return apiJson(`/api/branches/${encodeURIComponent(branch)}/timeline`);
}

/** Comment on the change on `branch`: on the change as a whole, on what
 * `anchor` names, or as a reply in the thread that `replyTo` started. */
export function commentOnChange(
  branch: string,
  body: string,
  opts: { anchor?: CommentAnchor; replyTo?: string } = {},
): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/comments`, { body, ...opts }, 'quiet');
}

/** Resolve the thread comment `id` started, or reopen it. */
export function resolveThread(
  branch: string,
  id: string,
  resolved: boolean,
): Promise<BranchMutationResult> {
  return post(
    `/api/branches/${encodeURIComponent(branch)}/threads/${encodeURIComponent(id)}`,
    {
      resolved,
    },
    'quiet',
  );
}

/** A reviewer's verdict on a change. */
export type ReviewVerdict = 'approve' | 'request-changes';

/** Review the change on `branch`. Refused on a closed change, for the change's own author, and for
 * a request for changes with no body. */
export function reviewChange(
  branch: string,
  verdict: ReviewVerdict,
  body: string,
): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/reviews`, { verdict, body }, 'quiet');
}

/** Approve: squash-merges onto `main` and deletes the branch. Merging is
 * deploying -- there is no separate deploy step (W5). A deploy with
 * something wrong is answered with `problems`, unless `confirm`. */
export function deployChange(branch: string, confirm = false): Promise<BranchMutationResult> {
  return post(`/api/branches/${encodeURIComponent(branch)}/deploy`, { confirm }, 'severe');
}

/** Bring a change current with `main`, which a change behind it must be
 * before it can deploy (W4). */
export function bringCurrent(
  branch: string,
  chosen?: { conflicts: MergeConflicts; sides: MergeSide[] },
): Promise<BranchMutationResult> {
  const choices = chosen && {
    main: chosen.conflicts.main,
    work: chosen.conflicts.work,
    picks: chosen.conflicts.conflicts.map((c, i) => ({
      path: c.path,
      id: c.id,
      side: chosen.sides[i],
    })),
  };
  return post(`/api/branches/${encodeURIComponent(branch)}/bring-current`, { choices });
}

export type CommitDto = {
  commit: string;
  /** A deployed change's title, which is what the merge carried onto `main`. */
  subject: string;
  body: string;
  /** Unix seconds. */
  time: number;
  files: string[];
  /** Who wrote it, as they were called then. `smeltr-leader` for a commit no
   * person asked for, and for every commit written before smeltr recorded an
   * author at all. */
  author: string;
  /** The account behind that name, where the leader wrote the commit itself. */
  authorId?: string;
  /** Who deployed it. Present on a deploy commit and nowhere else; equal to
   * the author when somebody deployed their own change. */
  deployer?: string;
  deployerId?: string;
};

/** A rollback holding the fleet behind `main`'s head. */
export interface HeldDto {
  /** `main`'s head, which the fleet does not run. */
  head: string;
  /** Commits on `main` the fleet does not run. */
  behind: number;
  /** Who held it, and when, unix seconds. */
  by: string;
  byId?: string;
  since: number;
  /** A rollback holds it, which Approve & deploy does not end. */
  rolledBack: boolean;
}

export interface HistoryResult {
  ok: boolean;
  errors: ApiError[];
  /** What the fleet is running. */
  deployed?: string | null;
  /** Present while a rollback holds the fleet behind `main`'s head. */
  held?: HeldDto;
  commits: CommitDto[];
  /** What to send as `before` for the commits older than these, while there are any. */
  nextBefore?: string;
}

/** `main`'s history, newest first, with what the fleet runs and any hold. `before` is the `nextBefore` of the page
 * before. */
export function history(limit: number, before?: string): Promise<HistoryResult> {
  return readJson(`/api/main/history?limit=${limit}${before ? `&before=${before}` : ''}`);
}

/** Deploy a commit already in `main`'s history. A rollback is this and
 * nothing else (W7); deploying `main`'s head releases a hold. A deploy with
 * something wrong is answered with `problems`, unless `confirm`. */
export function deployCommit(commit: string, confirm = false): Promise<BranchMutationResult> {
  return post('/api/main/deploy', { commit, confirm }, 'severe');
}
