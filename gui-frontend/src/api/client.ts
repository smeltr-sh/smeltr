// How the GUI calls the leader (`src/leader/api/`).
//
// Every handler answers with a JSON body carrying `ok`, on any status, so the
// status is what says whether a body is an answer or a refusal. A non-JSON body
// is a framework rejection (a request body the handler could not deserialize).
// Both surface as a thrown error.

import type { ByteSpan } from '../errorMarks';
import { bareError, errors, Reported, type Call, type Weight } from '../errors.svelte';
import { csrf, recheck, signedOut } from '../session';

export interface ApiError {
  /** The pipeline this came from, by its id, where one is known. */
  pipeline: string | null;
  /** The step that produced it, by its own id. What places a message on a
   * step: the compiler's index cannot, because a `call` is one step in the
   * editor and its callee's steps once inlined. */
  step: string | null;
  function: number | null;
  /** The eval assignment, by its position in the step's own list. Kept in
   * step with `PreviewError`'s own field (`pipeline.ts`) so the two share one
   * shape for `errorsByStep`. */
  assignmentIndex: number | null;
  /** The source or destination this is about: its section of the
   * bundle and its id there. */
  item: { section: string; id: string } | null;
  /** The setting this is about, by its name in the file: a key of `item`, or
   * of the assignment. What `Validation` places a message by. */
  field: string | null;
  /** The route's delivery rule `field` is a setting of, by its position in
   * the route's `deliver`. */
  rule: number | null;
  /** The part of `field`'s text at fault, where the compiler places it. */
  span: ByteSpan | null;
  message: string;
}

/** A branch that is not where the editor read it, as two commits rather than
 * as a sentence. The editor holds the only copy of the refused change, so it
 * has to know what it has and what the branch became without reading the
 * message. */
export type SaveConflict = {
  /** The commit the editor read and saved against. */
  base: string;
  /** Where the branch is now. Absent when it is gone. */
  now?: string;
};

export interface MutationResult {
  ok: boolean;
  errors: ApiError[];
  /** The commit this save produced. Absent when the save was refused. */
  commit?: string;
  /** Present when the branch moving is why the save was refused. */
  conflict?: SaveConflict;
}

export function errorText(errors: ApiError[]): string {
  return errors.map((e) => e.message).join('; ');
}

/** The message of a caught value, for display. */
export function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/** Methods that change nothing, so the leader asks nothing of them beyond a
 * session. Everything else echoes the CSRF value. */
const SAFE = new Set(['GET', 'HEAD', 'OPTIONS']);

/** The one place every call goes, which is why the session lives here rather
 * than in each of them: the CSRF header on unsafe methods, and a refusal
 * reported once so the shell can show the sign-in screen instead of
 * thirty-seven screens each showing an error.
 *
 * Every failure is reported to the error bar the same way (`errors.svelte.ts`),
 * by `weight`: a refusal, an answer that is not JSON, or no answer at all. An
 * answer the caller shows itself (`HANDLED`) is not a failure to show. */
export async function apiJson<T>(
  url: string,
  init?: RequestInit,
  weight: Weight = 'bar',
): Promise<T> {
  const method = (init?.method ?? 'GET').toUpperCase();
  const call = errors.call(method, url, weight);
  let answer: T;
  try {
    answer = await send<T>(url, method, init);
  } catch (e) {
    throw failed(call, e);
  }
  answered(call, answer);
  return answer;
}

/** What a call that threw throws on: reported, unless it is quiet and its caller shows it. */
export function failed(call: Call, e: unknown): unknown {
  if (call.weight === 'quiet' || e instanceof Reported) return e;
  errors.report(call, [bareError(errorMessage(e))]);
  return new Reported(errorMessage(e), { cause: e });
}

/** Reports what `answer` refused, or what a change it made broke, or clears what `call` reported last. */
export function answered(call: Call, answer: unknown): void {
  const body = answer as Record<string, unknown> | null;
  const handled = HANDLED.some((field) => {
    const v = body?.[field];
    return Array.isArray(v) ? v.length > 0 : v !== undefined && v !== null;
  });
  // A save lands whatever it breaks, and answers what it broke beside the commit.
  const changed = !SAFE.has(call.key.split(' ')[0]);
  const shown = body?.ok === false || changed;
  if (shown && Array.isArray(body?.errors) && body.errors.length > 0 && !handled) {
    errors.report(call, body.errors as ApiError[], body.errors as ApiError[]);
  } else {
    errors.cleared(call);
  }
}

/** The fields of an answer that its caller shows itself, errors and all: files
 * both sides changed and what is wrong with a deploy (each a question the
 * page asks), and a read that came back with files it could not read beside
 * the ones it could (`UnreadableFiles`). */
const HANDLED = ['conflicts', 'problems', 'config', 'samples', 'pipelines'];

/** The session ended: the shell shows the sign-in screen, so no page shows it as an error. */
class SignedOut extends Reported {}

/** A request body longer than this goes gzipped. The leader inflates any
 * request; below it, gzip saves next to nothing. */
const GZIP_OVER = 1024;

/** `body` as the leader is sent it: gzipped, with `headers` saying so, when it
 * is text longer than `GZIP_OVER`. */
export async function gzipped(body: BodyInit | null | undefined, headers: Headers) {
  if (typeof body !== 'string' || body.length <= GZIP_OVER) return body;
  headers.set('content-encoding', 'gzip');
  const stream = new Response(body).body!.pipeThrough(new CompressionStream('gzip'));
  return new Response(stream).arrayBuffer();
}

async function send<T>(url: string, method: string, init?: RequestInit): Promise<T> {
  const headers = new Headers(init?.headers);
  if (!SAFE.has(method)) {
    const token = csrf();
    if (token !== null) headers.set('x-smeltr-csrf', token);
  }
  // The leader refuses a body it was not told the type of, so a caller that
  // sends one never has to remember to say so. Never for FormData: the browser
  // sets `multipart/form-data` with the boundary it generated, and naming a
  // type here would strip the boundary and make the body unreadable.
  const body = init?.body;
  if (
    body !== undefined &&
    body !== null &&
    !(body instanceof FormData) &&
    !headers.has('content-type')
  ) {
    headers.set('content-type', 'application/json');
  }

  const res = await fetch(url, { ...init, headers, body: await gzipped(body, headers) });
  if (res.status === 401) {
    signedOut();
    throw new SignedOut('your session ended -- sign in again');
  }
  // What this page was offered came from the access it last read, which a role change can leave
  // behind.
  if (res.status === 403) void recheck();

  const text = await res.text();
  let answer: unknown;
  try {
    answer = JSON.parse(text);
  } catch {
    throw new Error(`HTTP ${res.status}: ${text.slice(0, 300) || res.statusText}`);
  }
  // A refusal is the envelope at its status, and goes to the caller like any answer: a save
  // places its errors on the fields they name. An answer at a failing status that is not one
  // came from something other than the leader.
  if (!res.ok && !refusedAnswer(answer)) {
    throw new Error(`HTTP ${res.status}: ${text.slice(0, 300) || res.statusText}`);
  }
  return answer as T;
}

/** An answer the leader refused: `ok` false, and its errors say why. */
export type RefusedAnswer = { ok: false; errors: ApiError[] };

function refusedAnswer(answer: unknown): answer is RefusedAnswer {
  const body = answer as Partial<RefusedAnswer> | null;
  return body?.ok === false && Array.isArray(body.errors);
}

/** A read whose answer is the thing asked for. */
export async function readJson<T>(url: string, weight: Weight = 'bar'): Promise<T> {
  return taken(await apiJson<T | RefusedAnswer>(url, undefined, weight), weight);
}

/** `answer`, where it is the thing asked for. A refusal is thrown rather than handed back as that
 * thing: a worker list that came back refused is not an empty fleet. */
export function taken<T>(answer: T | RefusedAnswer, weight: Weight): T {
  if (!refusedAnswer(answer)) return answer;
  const why = answer.errors.map((e) => e.message).join('; ');
  // `apiJson` reported it already, unless the caller shows it itself.
  throw weight === 'quiet' ? new Error(why) : new Reported(why);
}

/** A listing in which some files could not be read has `ok` false, with the errors beside the files that were read. A
 * listing refused outright has only `ok` and `errors`, and is thrown as `readJson` throws it. */
export async function listing<T>(read: Promise<T | RefusedAnswer>): Promise<T> {
  const answer = await read;
  return Object.keys(answer as object).length > 2 ? (answer as T) : taken(answer, 'bar');
}

/** A request sending `body` as JSON; `send` names its type. */
export function json(method: 'POST' | 'PUT' | 'PATCH' | 'DELETE', body: unknown): RequestInit {
  return { method, body: JSON.stringify(body) };
}

export function post<T>(url: string, body?: unknown, weight?: Weight): Promise<T> {
  return apiJson(url, json('POST', body ?? {}), weight);
}
