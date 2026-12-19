// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';

const api = vi.hoisted(() => ({ getConfig: vi.fn() }));
vi.mock('./api', async (actual) => ({ ...(await actual()), ...api }));

const { default: Probe } = await import('./SectionEditorProbe.svelte');
type Editor = import('./sectionEditor.svelte').SectionEditor<string[]>;
const { SectionEditors } = await import('./sectionEditor.svelte');

let page: ReturnType<typeof mount> | undefined;

afterEach(() => {
  if (page) unmount(page);
  page = undefined;
});

describe('SectionEditor', () => {
  it('is loading until what onLoaded reads is in', async () => {
    api.getConfig.mockResolvedValue({ ok: true, errors: [], config: {}, commit: 'c1' });
    let finish = () => {};
    const rest = new Promise<void>((resolve) => (finish = resolve));
    let editor: Editor | undefined;
    page = mount(Probe, {
      target: document.body,
      props: { onLoaded: () => rest, made: (e: Editor) => (editor = e) },
    });

    const loaded = editor!.load();
    await vi.waitFor(() => expect(editor!.saved).toBe('["a"]'));
    flushSync();
    expect(editor!.loading).toBe(true);
    finish();
    await loaded;
    expect([editor!.loading, editor!.isDirty]).toEqual([false, false]);
  });
});

describe('SectionEditors', () => {
  /** A file that records when it saves, and the commit it saved against. */
  function file(name: string, log: string[], ok = true) {
    const f = {
      loading: false,
      loadFailed: false,
      isDirty: true,
      saving: false,
      conflict: null,
      readAtCommit: 'c0' as string | null,
      adoptRead: async () => true,
      loadAlong: async () => {},
      discard: () => log.push(`discard ${name}`),
      save: async () => {
        log.push(`${name} at ${f.readAtCommit}`);
        if (!ok) return false;
        f.readAtCommit = `${name}-commit`;
        f.isDirty = false;
        return true;
      },
    };
    return f;
  }

  it('saves each changed file in order, each against the commit the one before made', async () => {
    const log: string[] = [];
    const [a, b, c] = [file('a', log), file('b', log), file('c', log)];
    b.isDirty = false;
    expect(await new SectionEditors(a, b, c).save()).toBe(true);
    expect(log).toEqual(['a at c0', 'c at a-commit']);
    expect([a.readAtCommit, b.readAtCommit]).toEqual(['c-commit', 'c-commit']);
  });

  it('stops at a refusal, leaving the rest unsaved', async () => {
    const log: string[] = [];
    const [a, b] = [file('a', log, false), file('b', log)];
    expect(await new SectionEditors(a, b).save()).toBe(false);
    expect(log).toEqual(['a at c0']);
    expect(b.isDirty).toBe(true);
  });
});
