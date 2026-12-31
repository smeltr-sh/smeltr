// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import type { MutationResult } from './api/client';
import { SHARED_SCOPE, setBranch, setScope } from './api/branch';
import { putSchemas } from './api/config';
import EditorProbe from './EditorProbe.svelte';
import { dropAll, heldFor } from './edits';
import { errors } from './errors.svelte';
import { HeldEditor, type HeldOptions } from './heldEditor.svelte';

type Form = { name: string; rows: string[] };

let page: ReturnType<typeof mount> | undefined;
let form = $state<Form>({ name: '', rows: [] });
let file = $state('a');

/** Opens the page on the file as it was read at `commit`. */
function open(read: Form, commit = 'c1', opts: Partial<HeldOptions<Form>> = {}) {
  let editor: HeldEditor<Form>;
  const make = () =>
    (editor = new HeldEditor<Form>(() => file, {
      get: () => form,
      set: (value) => (form = value),
      ...opts,
    }));
  page = mount(EditorProbe, { target: document.body, props: { make } });
  editor!.adoptAt(read, commit);
  editor!.loading = false;
  flushSync();
  return editor!;
}
async function leave() {
  await unmount(page!);
  page = undefined;
}
const answer = (res: Partial<MutationResult>) => async () =>
  ({ ok: true, errors: [], ...res }) as MutationResult;
const moved = answer({
  ok: false,
  errors: [{ message: 'the branch moved' }] as MutationResult['errors'],
  conflict: { base: 'c1', now: 'c2' } as MutationResult['conflict'],
});

beforeEach(() => {
  dropAll();
  setBranch('work');
  setScope(SHARED_SCOPE);
  file = 'a';
});
afterEach(async () => {
  if (page) await leave();
  errors.entries.length = 0;
});

describe('an edit', () => {
  it('is held while it differs from the file, with the commit the file was read at', () => {
    open({ name: 'saved', rows: [] });
    expect(heldFor('a')).toBeUndefined();
    form.name = 'typed';
    flushSync();
    expect(heldFor('a')).toMatchObject({
      value: '{"name":"typed","rows":[]}',
      readAtCommit: 'c1',
    });
    form.name = 'saved';
    flushSync();
    expect(heldFor('a')).toBeUndefined();
  });

  it('is held under the name its file has now', () => {
    open({ name: 'saved', rows: [] });
    form.name = 'typed';
    file = 'b';
    flushSync();
    expect(heldFor('b')?.value).toContain('typed');
  });

  it('is held in the form, and under the label, that the page gives', () => {
    const opts: Partial<HeldOptions<Form>> = {
      text: ({ name }) => name,
      held: () => ({ value: JSON.stringify(form), signature: form.name, label: form.name }),
    };
    open({ name: 'saved', rows: [] }, 'c1', opts);
    form.rows.push('not compared');
    flushSync();
    expect(heldFor('a')).toBeUndefined();
    form.name = 'typed';
    flushSync();
    expect(heldFor('a')).toMatchObject({ signature: 'typed', label: 'typed' });
  });

  it('is held at once when the page is left before it would have been', async () => {
    open({ name: 'saved', rows: [] }, 'c1', { heldAfter: { ms: 60_000, reads: () => {} } });
    form.name = 'typed';
    flushSync();
    expect(heldFor('a')).toBeUndefined();
    await leave();
    expect(heldFor('a')?.value).toContain('typed');
  });

  it('is undone by a discard, as often as it is made', () => {
    const editor = open({ name: 'saved', rows: ['one'] });
    for (const row of ['two', 'three']) {
      form.rows.push(row);
      expect(editor.isDirty).toBe(true);
      editor.discard();
      expect(form).toEqual({ name: 'saved', rows: ['one'] });
      expect(editor.isDirty).toBe(false);
    }
  });
});

describe('coming back to a file with an edit held', () => {
  async function typeAndLeave() {
    open({ name: 'saved', rows: [] });
    form.name = 'typed';
    flushSync();
    await leave();
  }

  it('puts the edit on screen where the file has not changed', async () => {
    await typeAndLeave();
    const editor = open({ name: 'saved', rows: [] }, 'c2');
    expect(form.name).toBe('typed');
    expect([editor.moved, editor.readAtCommit]).toEqual([null, 'c2']);
  });

  it('shows the file where it has changed, and offers the edit', async () => {
    await typeAndLeave();
    const changes = (fresh: string) => [{ kind: 'changed' as const, summary: `from ${fresh}` }];
    const editor = open({ name: 'theirs', rows: [] }, 'c2', { changes });
    expect(form.name).toBe('theirs');
    expect(editor.moved?.rows[0].summary).toBe('from {"name":"theirs","rows":[]}');
    editor.restoreHeld();
    expect([form.name, editor.moved]).toEqual(['typed', null]);
  });

  it('forgets an edit the reader leaves', async () => {
    await typeAndLeave();
    const editor = open({ name: 'theirs', rows: [] }, 'c2');
    editor.dropHeld();
    flushSync();
    expect([form.name, heldFor('a')]).toEqual(['theirs', undefined]);
  });
});

describe('a save', () => {
  it('takes what it sent as saved, and leaves what was typed since unsaved', async () => {
    const editor = open({ name: 'saved', rows: [] });
    form.name = 'sent';
    const sending = editor.send($state.snapshot(form), answer({ commit: 'c2' }));
    expect(editor.saving).toBe(true);
    form.name = 'typed since';
    await sending;
    expect([editor.saving, editor.readAtCommit, editor.isDirty]).toEqual([false, 'c2', true]);
    editor.discard();
    expect(form.name).toBe('sent');
  });

  it('refused because the branch moved is the panel’s to show, and the error bar’s once the page is left', async () => {
    const editor = open({ name: 'saved', rows: [] });
    const refusal = async () => {
      const call = errors.call('PUT', '/api/a', 'bar');
      const res = await moved();
      errors.report(call, res.errors, res.errors);
      return res;
    };
    await editor.send(form, refusal);
    expect(editor.conflict).toEqual({ base: 'c1', now: 'c2' });
    expect(errors.entries.flatMap((e) => e.errors)).toEqual([]);
    await leave();
    await editor.send(form, refusal);
    expect(errors.entries.flatMap((e) => e.errors.map((x) => x.message))).toEqual([
      'the branch moved',
    ]);
  });

  it('answers null when the request throws, and saves nothing', async () => {
    const editor = open({ name: 'saved', rows: [] });
    form.name = 'typed';
    const res = await editor.send(form, () => Promise.reject(new Error('no answer')));
    expect([res, editor.saving, editor.isDirty]).toEqual([null, false, true]);
  });
});

describe('a save made beside the page', () => {
  /** What the leader answers the saves asked, in turn: the commit each made. */
  let answers: ((commit: string) => void)[];
  beforeEach(() => {
    answers = [];
    vi.stubGlobal(
      'fetch',
      () =>
        new Promise<Response>((resolve) =>
          answers.push((commit) =>
            resolve(new Response(JSON.stringify({ ok: true, errors: [], commit }))),
          ),
        ),
    );
  });
  afterEach(() => vi.unstubAllGlobals());

  async function land(saving: Promise<unknown>, commit: string) {
    await vi.waitFor(() => expect(answers.length).toBe(1));
    answers.pop()!(commit);
    await saving;
  }

  it('against the page moves the commit its file was read at', async () => {
    const editor = open({ name: 'saved', rows: [] });
    await land(putSchemas([], editor), 'c2');
    await land(putSchemas([], editor), 'c3');
    expect(editor.readAtCommit).toBe('c3');
  });

  it('leaves that commit where the page read its file again meanwhile, or read it at none', async () => {
    const editor = open({ name: 'saved', rows: [] });
    const saving = putSchemas([], editor);
    editor.adoptAt({ name: 'read again', rows: [] }, 'c5');
    await land(saving, 'c2');
    expect(editor.readAtCommit).toBe('c5');
    editor.readAtCommit = null;
    await land(putSchemas([], editor), 'c6');
    expect(editor.readAtCommit).toBeNull();
  });

  it('on a page since left leaves the commit of the page now open, which may hold what it replaced', async () => {
    const left = open({ name: 'a pipeline', rows: [] });
    const saving = putSchemas([], left);
    await leave();
    const editor = open({ name: 'the old schemas', rows: [] });
    await land(saving, 'c2');
    expect(editor.readAtCommit).toBe('c1');
  });
});
