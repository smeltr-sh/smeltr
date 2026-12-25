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
