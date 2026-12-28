// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { createRawSnippet, flushSync, mount, unmount } from 'svelte';
import SectionPage from './SectionPage.svelte';
import type { SectionEditors } from './sectionEditor.svelte';

let shown: ReturnType<typeof mount> | undefined;
// The frame's rail and its panels read the leader, which never answers in these tests.
vi.stubGlobal('fetch', () => new Promise(() => {}));

afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

/** A page's file, read and unchanged. */
const file = (what: string) => ({
  what,
  bundleProblems: [] as string[],
  moved: null as { value: string; rows: [] } | null,
  restoreHeld: vi.fn(),
  dropHeld: vi.fn(),
});

/** Mounts the page of `files`, with `over` replacing its editor's values and `props` added. */
function page(files: ReturnType<typeof file>[], over = {}, props = {}) {
  const editor = Object.defineProperties(
    {
      all: files,
      loading: false,
      loadFailed: false,
      isDirty: false,
      saving: false,
      conflict: null,
      readAtCommit: 'c0',
      load: vi.fn(async () => {}),
      save: vi.fn(async () => true),
      discard: vi.fn(),
    },
    Object.getOwnPropertyDescriptors(over),
  );
  shown = mount(SectionPage, {
    target: document.body,
    props: {
      title: 'Schemas',
      hash: '#/build/schemas',
      editor: editor as unknown as SectionEditors,
      moving: null,
      areas: [],
      children: createRawSnippet(() => ({ render: () => '<p>the rows</p>' })),
      ...props,
    },
  });
  flushSync();
  return editor;
}

const text = () => document.body.textContent;

function click(name: string) {
  const button = [...document.querySelectorAll('button')].find(
    (b) => b.textContent.trim() === name,
  );
  button!.click();
  flushSync();
}

it('shows the rows once the files are read', () => {
  page([file('schemas')], { loading: true });
  expect(text()).toContain('Loading…');
  expect(text()).not.toContain('the rows');
  unmount(shown!);
  page([file('schemas')]);
  expect(text()).toContain('the rows');
  expect(text()).not.toContain('Discard');
});

it('offers to restore the edit of each file that changed, above the rows', () => {
  const [sources, routes] = [file('sources'), file('routes')];
  routes.moved = { value: '[]', rows: [] };
  page([sources, routes]);
  expect(text()).toContain('routes changed while your edits were waiting');
  expect(text()).not.toContain('sources changed');
  expect(text()!.indexOf('routes changed')).toBeLessThan(text()!.indexOf('the rows'));
  click('Bring my edits back');
  expect(routes.restoreHeld).toHaveBeenCalledOnce();
  expect(sources.restoreHeld).not.toHaveBeenCalled();
});

it('offers to save once an edit is made', () => {
  const held = $state({ isDirty: false });
  page([file('schemas')], {
    get isDirty() {
      return held.isDirty;
    },
  });
  expect(text()).not.toContain('Discard');
  held.isDirty = true;
  flushSync();
  expect(text()).toContain('Discard');
});

it("saves with the page's own save where it has one, and discards every file", () => {
  const save = vi.fn(async () => true);
  const editor = page([file('schemas')], { isDirty: true }, { save });
  click('Save');
  expect(save).toHaveBeenCalledOnce();
  expect(editor.save).not.toHaveBeenCalled();
  click('Discard');
  expect(editor.discard).toHaveBeenCalledOnce();
});

it('shows the file as JSON in place of the page', () => {
  page([file('schemas')], {}, { json: { value: [{ id: 'a' }], save: vi.fn() } });
  expect(text()).toContain('Edit JSON — Schemas');
  expect(document.querySelector('textarea')!.value).toBe('[\n  {\n    "id": "a"\n  }\n]');
  expect(text()).not.toContain('the rows');
});
