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
