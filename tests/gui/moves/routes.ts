// The Routes page, as an author reaches what a route card keeps out of sight.
import type { Locator, Page } from '@playwright/test';

/** Shows the own Exceptions of the route whose pipeline box is `pipe`, from that box's menu. A route shows them
 * unasked only when it answers anything itself. */
export async function showExceptions(page: Page, pipe: Locator) {
  await pipe.getByRole('button', { name: 'more', exact: true }).click();
  await page.locator('.menu').getByRole('button', { name: 'exceptions…' }).click();
}

/** The pill of the destination `dest` on the route card `card`. */
export function pill(card: Locator, dest: string): Locator {
  return card.locator(`.pill[data-dest="${dest}"]`);
}

/** The destinations of the route card `card`'s pills, in order. */
export function pillDests(card: Locator): Promise<string[]> {
  return card
    .locator('.pill')
    .evaluateAll((els) => els.map((e) => (e as HTMLElement).dataset.dest ?? ''));
}

/** Source `id`'s row on the Routes page, opened where it is closed. */
async function openRow(page: Page, id: string): Promise<Locator> {
  const row = page.locator(`[id="route-card-${encodeURIComponent(id)}"]`);
  const head = row.getByRole('button', { name: new RegExp(`^${id}\\b`) }).first();
  if ((await head.getAttribute('aria-expanded')) !== 'true') await head.click();
  return row;
}

/** Opens source `id`'s row and the settings folded inside it, each only if it is closed. */
export async function openSettings(page: Page, id: string) {
  const settings = (await openRow(page, id)).getByRole('button', { name: /^settings\b/ });
  if ((await settings.getAttribute('aria-expanded')) !== 'true') await settings.click();
}

/** Opens source `id`'s row and starts a route on it: its first, or one more on its card. */
export async function routeFrom(page: Page, id: string) {
  const row = await openRow(page, id);
  const first = row.getByRole('button', { name: '+ Add route', exact: true });
  await (
    (await first.count()) ? first : row.getByRole('button', { name: 'add a pipeline' }).first()
  ).click();
}
