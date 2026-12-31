// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, tick, unmount } from 'svelte';

const formatCode = vi.fn();
vi.mock('./api/preview', () => ({ formatCode }));

const { default: ValidatedField } = await import('./ValidatedField.svelte');

let field: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
const bound = $state({ value: '' });

function show(props: {
  autocomplete: 'condition' | 'code' | null;
  multiline?: boolean;
  wrap?: boolean;
  ariaLabel?: string;
  errors?: string[];
  warnings?: { message: string; span?: { start: number; end: number } }[];
}) {
  field = mount(ValidatedField, {
    target,
    props: {
      get value() {
        return bound.value;
      },
      set value(v) {
        bound.value = v;
      },
      ...props,
    },
  });
  return target.querySelector<HTMLInputElement | HTMLTextAreaElement>('input, textarea')!;
}

async function leave(input: HTMLElement) {
  input.dispatchEvent(new FocusEvent('blur'));
  for (let i = 0; i < 3; i++) await tick();
  flushSync();
}

beforeEach(() => {
  target = document.createElement('div');
  document.body.append(target);
  formatCode.mockReset();
});

afterEach(() => {
  if (field) unmount(field);
  field = undefined;
  target.remove();
});

describe('leaving a code field', () => {
  it('lays the code out as the leader does', async () => {
    bound.value = 'a&&b';
    formatCode.mockResolvedValue({ ok: true, errors: [], code: 'a && b' });
    await leave(show({ autocomplete: 'condition' }));
    expect(formatCode).toHaveBeenCalledWith('a&&b', 'expr');
    expect(bound.value).toBe('a && b');
  });

  it('sends a code body as a block', async () => {
    bound.value = 'x=1';
    formatCode.mockResolvedValue({ ok: true, errors: [], code: 'x = 1;' });
    await leave(show({ autocomplete: 'code', multiline: true }));
    expect(formatCode).toHaveBeenCalledWith('x=1', 'block');
    expect(bound.value).toBe('x = 1;');
  });

  it('keeps text that does not parse yet', async () => {
    bound.value = 'a &&';
    formatCode.mockResolvedValue({ ok: true, errors: [], code: null });
    await leave(show({ autocomplete: 'condition' }));
    expect(bound.value).toBe('a &&');
  });

  it('keeps a one-line field on one line', async () => {
    bound.value = 'f(x => {x})';
    formatCode.mockResolvedValue({ ok: true, errors: [], code: 'f(x => {\n  x\n})' });
    await leave(show({ autocomplete: 'condition' }));
    expect(bound.value).toBe('f(x => {x})');
  });

  it('leaves a field that is not code alone', async () => {
    bound.value = 'a&&b';
    await leave(show({ autocomplete: null }));
    expect(formatCode).not.toHaveBeenCalled();
  });
});

describe('a name box a warning names', () => {
  it('marks all of its text', () => {
    bound.value = 'x';
    const input = show({
      autocomplete: null,
      warnings: [{ message: '`x` is written again before it is read' }],
    });
    expect(input.classList.contains('whole-warn')).toBe(true);
  });

  it('is left alone by a warning about another name', () => {
    bound.value = 'y';
    const input = show({
      autocomplete: null,
      warnings: [{ message: '`x` is written again before it is read' }],
    });
    expect(input.classList.contains('whole-warn')).toBe(false);
  });

  it('shows an error that names it instead', () => {
    bound.value = 'x';
    const input = show({
      autocomplete: null,
      errors: ['unknown field `x`'],
      warnings: [{ message: '`x` is written again before it is read' }],
    });
    expect(input.classList.contains('whole-warn')).toBe(false);
    expect(input.classList.contains('field-error')).toBe(true);
  });
});

describe('a code field with a warning', () => {
  const marked = () => {
    flushSync();
    return [...target.querySelectorAll('.marks .squiggle.warn')].map((m) => m.textContent);
  };

  it('marks only the place the warning gives', () => {
    bound.value = 'found = found.push(port);\nfound.push(port);';
    show({
      autocomplete: 'code',
      multiline: true,
      warnings: [
        { message: 'the result of `found.push(port)` is not used', span: { start: 26, end: 42 } },
      ],
    });
    expect(marked()).toEqual(['found.push(port)']);
  });

  it('marks every quoted name for a warning with no place, beside one with a place', () => {
    bound.value = 'let n = 1;\nn = 2;\nx.trim();';
    show({
      autocomplete: 'code',
      multiline: true,
      warnings: [
        { message: 'the local `n` is never read' },
        { message: 'the result of `x.trim()` is not used', span: { start: 18, end: 26 } },
      ],
    });
    expect(marked()).toEqual(['n', 'n', 'x.trim()']);
  });
});

describe('a wrap field', () => {
  it('shows its text laid out until it is written in', async () => {
    bound.value = 'a == 1 || b == 2';
    const input = show({ autocomplete: 'condition', wrap: true });
    flushSync();
    const view = () => target.querySelector('.wrapview');
    expect(view()?.textContent).toContain('a == 1');
    expect(input.classList.contains('under')).toBe(true);

    input.focus();
    flushSync();
    expect(view()).toBeNull();
    expect(input.classList.contains('under')).toBe(false);
  });

  it('is written in from the start when it is blank', () => {
    bound.value = '';
    show({ autocomplete: 'condition', wrap: true });
    flushSync();
    expect(target.querySelector('.wrapview')).toBeNull();
  });

  it('keeps its text on one line', () => {
    bound.value = '';
    const input = show({ autocomplete: 'condition', wrap: true });
    const enter = new KeyboardEvent('keydown', {
      key: 'Enter',
      bubbles: true,
      cancelable: true,
    });
    input.dispatchEvent(enter);
    expect(enter.defaultPrevented).toBe(true);
  });
});

describe('the suggestions of a code field', () => {
  /** Types `text` in the field, and returns whether its list opens. */
  function type(text: string) {
    bound.value = '';
    const input = show({ autocomplete: 'condition' });
    input.focus();
    input.value = text;
    input.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    return target.querySelector('.suggestions') !== null;
  }

  beforeEach(() => {
    HTMLElement.prototype.showPopover ??= () => {};
  });

  it.each(['ho', 'user.', 'user.le', 'user.a1', '`hi ${us'])('open where a name goes: %s', (text) =>
    expect(type(text)).toBe(true),
  );

  it.each(['"sm', '"a.b', 'x // no', 'f(/us', 'status == 200', '1.5'])(
    'stay shut in text and numbers: %s',
    (text) => expect(type(text)).toBe(false),
  );
});
