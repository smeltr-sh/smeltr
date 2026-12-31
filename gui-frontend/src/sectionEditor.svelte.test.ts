// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';

const api = vi.hoisted(() => ({ getConfig: vi.fn() }));
vi.mock('./api/config', async (actual) => ({ ...(await actual()), ...api }));

const { default: Probe } = await import('./EditorProbe.svelte');
const { SectionEditor, SectionEditors } = await import('./sectionEditor.svelte');

let page: ReturnType<typeof mount> | undefined;

/** A page of one editor, whose file is always `["a"]`. */
function open(onLoaded: () => Promise<void>) {
  let routes = $state<string[]>([]);
  let editor: InstanceType<typeof SectionEditor<string[]>>;
  const make = () =>
    (editor = new SectionEditor<string[]>('routes', {
      get: () => routes,
      set: (value) => (routes = value),
      pick: () => ['a'],
      put: async () => ({ ok: true, errors: [] }),
      onLoaded,
    }));
  page = mount(Probe, { target: document.body, props: { make } });
  return editor!;
}

afterEach(() => {
  if (page) unmount(page);
  page = undefined;
});

describe('SectionEditor', () => {
  it('is loading until what onLoaded reads is in', async () => {
    api.getConfig.mockResolvedValue({ ok: true, errors: [], config: {}, commit: 'c1' });
    let finish = () => {};
    const rest = new Promise<void>((resolve) => (finish = resolve));
    const editor = open(() => rest);

    const loaded = editor.load();
    await vi.waitFor(() => expect(editor.saved).toBe('["a"]'));
    flushSync();
    expect(editor.loading).toBe(true);
    finish();
    await loaded;
    expect([editor.loading, editor.isDirty]).toEqual([false, false]);
  });

  it("drops a read's problems when the next read has none", async () => {
    const editor = open(async () => {});
    api.getConfig
      .mockResolvedValueOnce({
        ok: false,
        errors: [{ message: 'bad file' }],
        config: {},
        commit: 'c1',
      })
      .mockResolvedValueOnce({ ok: true, errors: [], config: {}, commit: 'c2' });
    await editor.adoptRead(await api.getConfig());
    expect(editor.bundleProblems).toEqual(['bad file']);
    await editor.adoptRead(await api.getConfig());
    expect(editor.bundleProblems).toEqual([]);
  });
});

describe('SectionEditors', () => {
  /** A file whose save records the commit it is saved at, and succeeds or is refused as `ok` says. */
  function file(name: string, log: string[], ok = true) {
    const f = {
      what: name,
      bundleProblems: [],
      moved: null,
      restoreHeld: () => {},
      dropHeld: () => {},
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
        log.push(`${name} sends all`);
        if (!ok) return false;
        f.readAtCommit = 'c1';
        f.isDirty = false;
        return true;
      },
      sending: () => (commit: string | null) => {
        log.push(`${name} saved at ${commit}`);
        f.readAtCommit = commit;
        f.isDirty = false;
      },
    };
    return f;
  }

  it("saves every file in the first one's request, and each is saved at its commit", async () => {
    const log: string[] = [];
    const [a, b, c] = [file('a', log), file('b', log), file('c', log)];
    expect(await new SectionEditors(a, b, c).save()).toBe(true);
    expect(log).toEqual(['a sends all', 'b saved at c1', 'c saved at c1']);
    expect([a, b, c].map((f) => [f.readAtCommit, f.isDirty])).toEqual([
      ['c1', false],
      ['c1', false],
      ['c1', false],
    ]);
  });

  it('saves none of them when the request is refused', async () => {
    const log: string[] = [];
    const [a, b] = [file('a', log, false), file('b', log)];
    expect(await new SectionEditors(a, b).save()).toBe(false);
    expect(log).toEqual(['a sends all']);
    expect(b.isDirty).toBe(true);
  });
});
