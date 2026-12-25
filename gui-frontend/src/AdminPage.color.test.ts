// @vitest-environment happy-dom
import { expect, it, vi } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import AdminPage from './AdminPage.svelte';

function json(body: object) {
  return new Response(JSON.stringify({ ok: true, errors: [], ...body }), {
    headers: { 'content-type': 'application/json' },
  });
}

it('saves a map color only while the number in the field is on the wheel', async () => {
  vi.stubGlobal(
    'fetch',
    vi.fn(async (url: string) => {
      if (url.startsWith('/api/worker-groups'))
        return json({ groups: [], commit: null, sharedHue: 210 });
      if (url.startsWith('/api/workers')) return json({ silentAfterMs: 60_000, workers: [] });
      return json({});
    }),
  );
  const target = document.body.appendChild(document.createElement('div'));
  const page = mount(AdminPage, { target, props: { page: 'groups' } });
  await vi.waitFor(() => expect(target.querySelector('.swatch')?.textContent).toContain('210'));
  target.querySelector<HTMLButtonElement>('.swatch')!.click();
  flushSync();

  const degrees = target.querySelector<HTMLInputElement>('.hue-edit input')!;
  const save = target.querySelector<HTMLButtonElement>('.hue-edit .primary')!;
  for (const [typed, refused] of [
    ['400', true],
    ['30', false],
    ['', true],
  ] as const) {
    degrees.value = typed;
    degrees.dispatchEvent(new Event('input', { bubbles: true }));
    flushSync();
    expect(save.disabled, typed).toBe(refused);
  }
  void unmount(page);
});
