import { describe, expect, it } from 'vitest';
import {
  holdsName,
  laidSpanMark,
  markRuns,
  nameMarks,
  quotedTokens,
  spanMark,
  type Mark,
} from './errorMarks';

describe('quotedTokens', () => {
  it('takes every backticked name', () => {
    expect(quotedTokens('`ipVersion` takes 1 argument, found 0')).toEqual(['ipVersion']);
    expect(quotedTokens('`a` and `b.c`')).toEqual(['a', 'b.c']);
    expect(quotedTokens('no names here')).toEqual([]);
  });
});

describe('markRuns', () => {
  const marked = (text: string, tokens: string[]) =>
    markRuns(text, nameMarks(text, tokens))
      .filter((r) => r.mark)
      .map((r) => r.text);

  it('marks every occurrence and joins back into the text', () => {
    const text = 'x = ipVersion();\ny = ipVersion(a);';
    const runs = markRuns(text, nameMarks(text, ['ipVersion']));
    expect(runs.map((r) => r.text).join('')).toBe(text);
    expect(marked(text, ['ipVersion'])).toEqual(['ipVersion', 'ipVersion']);
  });

  it('marks nothing for a token with no name in it', () => {
    expect(marked('u = a.b;\nx = u.', ['.'])).toEqual([]);
  });

  it('takes the longest token where two start at one place', () => {
    expect(marked('a.b = 1', ['a', 'a.b'])).toEqual(['a.b']);
  });

  it('marks a name only where it stands whole', () => {
    expect(marked('x = max(ex, index) + x', ['x'])).toEqual(['x', 'x']);
    expect(marked('a.b = $x', ['$x'])).toEqual(['$x']);
  });

  it('marks nothing when no token is in the text', () => {
    expect(markRuns('x = 1', nameMarks('x = 1', ['y']))).toEqual([{ text: 'x = 1', mark: false }]);
  });
});

describe('holdsName', () => {
  it('finds a name only where it stands whole', () => {
    expect(holdsName('max(ex)', 'x')).toBe(false);
    expect(holdsName('max(x)', 'x')).toBe(true);
    expect(holdsName('a.b = $x', '$x')).toBe(true);
  });
});

describe('spanMark', () => {
  const marked = (text: string, mark: Mark) =>
    markRuns(text, [mark])
      .filter((r) => r.mark)
      .map((r) => r.text);

  it('marks the bytes the compiler names, counting UTF-8 as it does', () => {
    const text = 'seen = (n + ;';
    expect(marked(text, spanMark(text, { start: 12, end: 13 }))).toEqual([';']);
    // `é` is two bytes and one unit, so the `)` after it is at byte 6 and unit 5.
    expect(marked('("é" )', spanMark('("é" )', { start: 6, end: 7 }))).toEqual([')']);
  });

  it('marks the last character for an empty span past the text', () => {
    expect(marked('1 +\n', spanMark('1 +\n', { start: 3, end: 3 }))).toEqual(['+']);
    expect(marked('1 + 😀', spanMark('1 + 😀', { start: 8, end: 8 }))).toEqual(['😀']);
  });

  it('marks nothing in blank text', () => {
    expect(markRuns('\n', [spanMark('\n', { start: 0, end: 0 })])).toEqual([]);
  });

  it('marks the same characters where the text is laid out in lines', () => {
    // `😀` is four bytes and two units.
    const emoji = 'a == "😀" && b >)';
    expect(marked(emoji, laidSpanMark(emoji, emoji, { start: 18, end: 19 }))).toEqual([')']);
    const text = 'a == 1 && b ==)';
    const laid = 'a == 1\n&& b ==)';
    expect(marked(laid, laidSpanMark(text, laid, { start: 14, end: 15 }))).toEqual([')']);
  });

  it('marks a place and a name in one text, joined where they meet', () => {
    const text = 'n = f.push(x); f = f.push(x);';
    const runs = markRuns(text, [
      spanMark(text, { start: 4, end: 13 }),
      ...nameMarks(text, ['n', 'x']),
    ]);
    expect(runs.map((r) => r.text).join('')).toBe(text);
    expect(runs.filter((r) => r.mark).map((r) => r.text)).toEqual(['n', 'f.push(x)', 'x']);
  });
});
