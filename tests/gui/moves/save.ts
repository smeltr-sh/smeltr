// Saving what a page edits, as a person does it.
import { expect, type Page } from '@playwright/test';

/** Saves what the page is editing, and waits until nothing on it is unsaved. */
export async function saveAndWait(page: Page) {
  await page.getByRole('button', { name: 'Save', exact: true }).click();
  // The bar goes once the save has landed; the button alone hides as soon as it reads "Saving…".
  await expect(page.getByText('Unsaved', { exact: true })).toHaveCount(0, { timeout: 15_000 });
}
