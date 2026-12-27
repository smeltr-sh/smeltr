/** The names a compiler message quotes in backticks, as it names every
 * identifier and expression it is about. */
export function quotedTokens(message: string): string[] {
  return [...message.matchAll(/`([^`]+)`/g)].map((m) => m[1]).filter((t) => t.length > 0);
}

const WORD = /[A-Za-z0-9_$]/;

/** Where an error is in a field's text, in UTF-8 bytes, as the compiler counts (`CompileError::span`). */
export interface ByteSpan {
  start: number;
  end: number;
}

/** How many UTF-16 units, as a string counts, the first `bytes` UTF-8 bytes of `text` take. */
function unitsOf(text: string, bytes: number): number {
  return new TextDecoder().decode(new TextEncoder().encode(text).slice(0, bytes)).length;
}

/** Where a mark starts and ends in a text, in UTF-16 units. */
export type Mark = [start: number, end: number];

/** The part of `text` that `span` covers. An empty span, as where the text ends too soon, marks the character
 * there, or the last character if the span is past the end. */
export function spanMark(text: string, span: ByteSpan): Mark {
  return atLeastOne(text, unitsOf(text, span.start), unitsOf(text, span.end));
}

/** `spanMark` for `laid`, `text` laid out in lines: the layout changes only white space, so a place in `text` is
 * the one in `laid` with as many non-white-space characters before it. */
export function laidSpanMark(text: string, laid: string, span: ByteSpan): Mark {
  const ink = (s: string, to: number) => s.slice(0, to).replace(/\s/g, '').length;
  const at = (n: number, skip: boolean) => {
    let i = 0;
    for (; i < laid.length && n > 0; i++) if (!/\s/.test(laid[i])) n--;
    while (skip && i < laid.length && /\s/.test(laid[i])) i++;
    return i;
  };
  const start = at(ink(text, unitsOf(text, span.start)), true);
  return atLeastOne(laid, start, Math.max(start, at(ink(text, unitsOf(text, span.end)), false)));
}

function atLeastOne(text: string, start: number, end: number): Mark {
  if (end > start) return [start, end];
  start = Math.max(0, Math.min(start, text.trimEnd().length - 1));
  if (start > 0 && /[\uDC00-\uDFFF]/.test(text[start])) start--;
  return [start, start + String.fromCodePoint(text.codePointAt(start) ?? 0).length];
}

/** Whether `token` stands at `i` in `text` as a whole name, not inside a
 * longer one: `x` in `x = 1`, never in `max`. */
function standsAt(text: string, token: string, i: number): boolean {
  if (!text.startsWith(token, i)) return false;
  const before = text[i - 1] ?? '';
  const after = text[i + token.length] ?? '';
  return (
    !(WORD.test(token[0]) && WORD.test(before)) && !(WORD.test(token.at(-1)!) && WORD.test(after))
  );
}

/** Whether `token` stands somewhere in `text` as a whole name. */
export function holdsName(text: string, token: string): boolean {
  for (let i = text.indexOf(token); i >= 0; i = text.indexOf(token, i + 1)) {
    if (standsAt(text, token, i)) return true;
  }
  return false;
}

/** The error a field holding `text` marks: `forced` where one is known to be its own, else the first of `errors`
 * that quotes a name `text` holds, else null. */
export function fieldError(text: string, errors: string[], forced: string | null): string | null {
  return forced ?? errors.find((e) => quotedTokens(e).some((t) => holdsName(text, t))) ?? null;
}

/** Where one of `tokens` stands in `text` as a whole name: every occurrence, the longest token first where two start
 * at one place. A token with no name in it, as the `.` a parse error quotes, marks nothing: every `.` in the text is
 * not where the error is. */
export function nameMarks(text: string, tokens: string[]): Mark[] {
  const longestFirst = [...new Set(tokens)]
    .filter((t) => WORD.test(t))
    .sort((a, b) => b.length - a.length);
  const marks: Mark[] = [];
  for (let i = 0; i < text.length;) {
    const hit = longestFirst.find((t) => standsAt(text, t, i));
    if (hit !== undefined) marks.push([i, i + hit.length]);
    i += hit?.length ?? 1;
  }
  return marks;
}

/** `text` cut into runs, the parts `marks` cover marked. The runs join back into `text`. Blank text has none. */
export function markRuns(text: string, marks: Mark[]): { text: string; mark: boolean }[] {
  if (text.trim() === '') return [];
  const runs: { text: string; mark: boolean }[] = [];
  let done = 0;
  for (const [start, end] of marks.toSorted((a, b) => a[0] - b[0])) {
    if (end <= done) continue;
    runs.push({ text: text.slice(done, start), mark: false });
    runs.push({ text: text.slice(Math.max(done, start), end), mark: true });
    done = end;
  }
  runs.push({ text: text.slice(done), mark: false });
  return runs.filter((r) => r.text.length > 0);
}
