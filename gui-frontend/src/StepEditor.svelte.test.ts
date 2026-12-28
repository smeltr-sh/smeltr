// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import StepEditor from './StepEditor.svelte';
import type { PreviewError, Step } from './pipeline';

let editor: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;

beforeEach(() => {
  vi.stubGlobal('localStorage', { getItem: () => '1', setItem: () => {} });
  target = document.createElement('div');
  document.body.append(target);
});

afterEach(() => {
  if (editor) unmount(editor);
  editor = undefined;
  target.remove();
  vi.unstubAllGlobals();
});

/** The compiler warns of the `true` in this expression. It has no spaces, or it would be broken into lines, since a box
 * here has no width. */
const ALWAYS = '(true?1:2)';
const alwaysTrue = { message: '`true` is always true', span: { start: 1, end: 5 } };
/** Each underlined text, with the whole text of its box. */
const marked = () =>
  [...target.querySelectorAll('.squiggle')].map((m) => [
    m.textContent,
    m.parentElement!.textContent!.trim(),
  ]);

it('marks a warning in its own eval row and no other box, and keeps it there when a row above is removed', () => {
  const steps = $state<Step[]>([
    {
      type: 'eval',
      id: 'e-1',
      filter: ALWAYS,
      disabled: false,
      assignments: [
        { target: 'a', expr: ALWAYS },
        { target: 'b', expr: ALWAYS },
        { target: 'c', expr: ALWAYS + '.length' },
      ],
    },
  ]);
  const warning = { step: 'e-1', function: null, field: 'expr', assignmentIndex: 1, ...alwaysTrue };
  editor = mount(StepEditor, {
    target,
    props: { steps, index: 0, warningsByStep: new Map([[steps[0], [warning]]]) },
  });
  flushSync();
  expect(marked()).toEqual([['true', ALWAYS]]);

  const remove = () =>
    target.querySelector<HTMLButtonElement>('button[aria-label="Remove assignment"]')!.click();
  remove();
  flushSync();
  expect(marked()).toEqual([['true', ALWAYS]]);
  remove();
  flushSync();
  expect(marked()).toEqual([]);
});

it("marks a warning and an error at their place in a parser's filter", () => {
  const steps = $state<Step[]>([
    {
      type: 'parser',
      id: 'p-1',
      filter: '_raw != _raw',
      disabled: false,
      input: '_raw',
      into: '$',
      kind: { type: 'json' },
      declared: [],
    },
  ]);
  const at = (start: number, end: number, message: string) => {
    const said = { step: 'p-1', function: null, assignmentIndex: null, field: 'filter' };
    return new Map([[steps[0], [{ ...said, message, span: { start, end } }]]]);
  };
  const warningsByStep = at(0, 12, '`_raw != _raw` is always false');
  editor = mount(StepEditor, { target, props: { steps, index: 0, warningsByStep } });
  flushSync();
  expect(marked()).toEqual([['_raw != _raw', '_raw != _raw']]);

  unmount(editor);
  editor = mount(StepEditor, {
    target,
    props: { steps, index: 0, errorsByStep: at(8, 12, 'no field here') },
  });
  flushSync();
  expect(marked()).toEqual([['_raw', '_raw != _raw']]);
});

it("edits a grok capture's object fields in the step itself", () => {
  const steps = $state<Step[]>([
    {
      type: 'parser',
      id: 'p-1',
      filter: '',
      disabled: false,
      input: '_raw',
      into: '$',
      kind: { type: 'grok', patterns: ['%{DATA:user}'], customPatterns: [] },
      declared: [
        {
          name: 'user',
          ty: {
            kind: 'object',
            open: false,
            fields: [{ name: 'id', ty: { kind: 'named', name: 'i64' } }],
          },
        },
      ],
    },
  ]);
  editor = mount(StepEditor, { target, props: { steps, index: 0 } });
  flushSync();

  const add = [...target.querySelectorAll('button')].find((b) => b.textContent === '+ field');
  add!.click();
  flushSync();
  const names = target.querySelectorAll<HTMLInputElement>('input[aria-label="object field name"]');
  expect(names).toHaveLength(2);
  names[1].value = 'team';
  names[1].dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();

  const step = steps[0];
  expect(step.type === 'parser' && step.declared[0].ty).toEqual({
    kind: 'object',
    open: false,
    fields: [
      { name: 'id', ty: { kind: 'named', name: 'i64' } },
      { name: 'team', ty: { kind: 'named', name: 'str' } },
    ],
  });
});

it('opens on an error, stays shut while it stands or comes back, and opens on another', () => {
  const steps = $state<Step[]>([
    { type: 'drop', id: 'd-1', filter: '', condition: 'nope', disabled: false },
  ]);
  const saying = (...messages: string[]) =>
    new Map([[steps[0], messages.map((message) => ({ message }) as PreviewError)]]);
  let errors = $state.raw(saying('`nope` is not a field'));
  vi.stubGlobal('localStorage', { getItem: () => '0', setItem: () => {} });
  editor = mount(StepEditor, {
    target,
    props: {
      steps,
      index: 0,
      get errorsByStep() {
        return errors;
      },
    },
  });
  flushSync();
  const expander = target.querySelector<HTMLButtonElement>('.expander')!;
  const open = () => expander.getAttribute('aria-expanded');
  expect(open()).toBe('true');

  expander.click();
  errors = saying('`nope` is not a field');
  flushSync();
  expect(open()).toBe('false');

  errors = saying();
  flushSync();
  errors = saying('`nope` is not a field');
  flushSync();
  expect(open()).toBe('false');

  errors = saying('`nope` is not a field', 'expected a condition');
  flushSync();
  expect(open()).toBe('true');
});
