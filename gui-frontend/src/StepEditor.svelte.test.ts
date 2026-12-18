// @vitest-environment happy-dom
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import StepEditor from './StepEditor.svelte';
import type { Step } from './pipeline';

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
