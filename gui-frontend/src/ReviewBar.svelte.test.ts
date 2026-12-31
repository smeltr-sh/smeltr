// @vitest-environment happy-dom
import { afterEach, expect, it, vi } from 'vitest';
import { flushSync, mount, unmount, type ComponentProps } from 'svelte';

const listBranches = vi.hoisted(() => vi.fn());
vi.mock('./api/changes', async (actual) => ({
  ...(await actual<typeof import('./api/changes')>()),
  listBranches,
}));

const { SAVED_EVENT } = await import('./api/branch');
const { default: ReviewBar } = await import('./ReviewBar.svelte');

let shown: ReturnType<typeof mount> | undefined;
afterEach(() => {
  if (shown) unmount(shown);
  shown = undefined;
  document.body.innerHTML = '';
});

const holding = (commits: number) => ({
  branches: [{ name: 'ada/fix', commits, touches: [], change: null }],
});
const says = () => document.querySelector('.says')?.textContent.trim();
const props = { branch: 'ada/fix', onopen: () => {} } as unknown as ComponentProps<
  typeof ReviewBar
>;

it('keeps the saves the newest answer counted when an older one arrives after it', async () => {
  const { promise: older, resolve: answerOlder } = Promise.withResolvers<unknown>();
  listBranches.mockReturnValueOnce(older).mockResolvedValue(holding(3));
  shown = mount(ReviewBar, { target: document.body, props });
  flushSync();
  dispatchEvent(new Event(SAVED_EVENT));
  await vi.waitFor(() => expect(says()).toBe('3 saves, not open for review yet'));

  answerOlder(holding(2));
  await new Promise((done) => setTimeout(done));
  flushSync();
  expect(says()).toBe('3 saves, not open for review yet');
});
