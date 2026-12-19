// A searchable picker (`PickOrNew`), as a person uses one.
import type { Locator } from '@playwright/test';

/** Picks `choice` in the picker `box`: types it, then picks the match. `choice` is an id, or `{ label }` for the
 * text a choice is shown by, such as "+ New source…". */
export async function pick(box: Locator, choice: string | { label: string }): Promise<void> {
  const text = typeof choice === 'string' ? choice : choice.label;
  await box.click();
  await box.fill(text);
  const list = box.page().locator(`[id="${await box.getAttribute('aria-controls')}"]`);
  const match =
    typeof choice === 'string'
      ? list.getByRole('option').filter({ has: box.page().locator(`[data-value="${choice}"]`) })
      : list.getByRole('option', { name: text, exact: true });
  await match.click();
}

/** The choices the picker `box` lists, read by opening it, which is closed again after. */
export async function choicesOf(box: Locator): Promise<string[]> {
  await box.click();
  const list = box.page().locator(`[id="${await box.getAttribute('aria-controls')}"]`);
  const texts = await list.getByRole('option').allTextContents();
  await box.press('Escape');
  return texts.map((t) => t.trim());
}
