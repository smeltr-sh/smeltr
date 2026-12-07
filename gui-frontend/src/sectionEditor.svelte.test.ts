// @vitest-environment happy-dom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';

const api = vi.hoisted(() => ({ getConfig: vi.fn() }));
vi.mock('./api', async (actual) => ({ ...(await actual()), ...api }));

const { default: Probe } = await import('./SectionEditorProbe.svelte');
type Editor = import('./sectionEditor.svelte').SectionEditor<string[]>;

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
