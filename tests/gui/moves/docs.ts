// What a person does in the docs panel (`gui-frontend/src/DocsPanel.svelte`), for the GUI fuzzer: browse the contents,
// follow a link, search, go back, drag it wider or narrower, and close it with Escape. Each move checks that the panel
// then shows what was asked for, and that nothing beside it changed.
import { expect, type Locator, type Page } from '@playwright/test';
import { DOCS_MOVES, type DocsMove } from '../gui-fuzz';
import type { Rng } from '../fuzz';
import { settled } from '../fleet';

const SITE = 'https://smeltr.sh';
const LINK = `a[href^="${SITE}/docs"]`;
/** What opens the docs from a page or a dialog: Docs in the top bar, the link beside each thing the docs cover, and a
 * `?`, by way of its Read more. */
const OPENERS = `button.panel-chip:text-is("Docs"), ${LINK}:not([target]), .ask[role="button"]`;

/** Searched for: words with one hit, many and none, several words, and what a search must not read as a pattern. */
const QUERIES = ['kafka', 'roll back', 'certificate', 'a', '!!!', 'kafka qqqq', '.*(', '  tls  '];

/** Makes every docs move once, in an order `rng` draws, opening the docs whenever they are closed. `usable` gives the
 * places in a selector's matches that a person can reach now. Returns the moves made; what went wrong is in
 * `problems`. */
export async function visitDocs(
  page: Page,
  rng: Rng,
  problems: string[],
  usable: (selector: string) => Promise<number[]>,
): Promise<DocsMove[]> {
  const panel = page.getByRole('complementary', { name: 'Docs' });
  const made: DocsMove[] = [];
  const left = [...DOCS_MOVES];
  // An earlier step may have left the docs open with the focus outside them, where Escape does not reach them.
  if ((await panel.count()) > 0)
    await panel.getByRole('button', { name: 'Close the docs' }).click();
  while (left.length > 0 && problems.length === 0) {
    const [move] = left.splice(rng.below(left.length), 1);
    if ((await panel.count()) === 0) {
      const openers = await usable(OPENERS);
      const i = rng.index(openers.length);
      if (i === undefined) return made;
      let opener = page.locator(OPENERS).nth(openers[i]);
      const help = (await opener.innerText()) === '?';
      if (help) {
        await opener.click();
        opener = page.locator('[popover]:popover-open').getByRole('link', { name: 'Read more' });
      }
      let href = await opener.getAttribute('href');
      // Read more opens at the setting's entry where there is one. That entry can be far below the section's heading, so
      // only the page is checked.
      if (help) href = href!.split('#')[0];
      await opener.click();
      if (href) await shows(page, panel, href, problems);
      else await settled(page);
      if ((await panel.count()) === 0) problems.push('docs: nothing opened');
    }
    if (problems.length === 0 && (await MOVES[move](page, panel, rng, problems))) made.push(move);
  }
  return made;
}

/** Each move, answering whether there was anything to do. */
const MOVES: Record<
  DocsMove,
  (page: Page, panel: Locator, rng: Rng, problems: string[]) => Promise<boolean>
> = {
  async contents(page, panel, rng, problems) {
    const contents = panel.getByRole('button', { name: 'Contents', exact: true });
    if ((await contents.getAttribute('aria-pressed')) !== 'true') await contents.click();
    const groups = panel.locator('details:not([open]) > summary');
    const group = rng.index(await groups.count());
    if (group !== undefined) await groups.nth(group).click();
    return follow(page, panel, rng, problems);
  },
  async link(page, panel, rng, problems) {
    return follow(page, panel, rng, problems);
  },
  async search(page, panel, rng, problems) {
    const query = rng.pick(QUERIES);
    await panel.getByRole('searchbox').fill(query);
    const answer = panel.locator('.hit').or(panel.getByText(/^No results/));
    await expect(answer.first(), `docs: "${query}" shows no answer`).toBeVisible();
    const hits = await panel.locator('.hit').count();
    const none = await panel.getByText(/^No results/).count();
    if (hits > 0 === none > 0) problems.push(`docs: "${query}" shows ${hits} hits, ${none} notes`);
    if (hits > 0) return follow(page, panel, rng, problems);
    await panel.getByRole('searchbox').press('Escape');
    if ((await panel.count()) === 0) problems.push('docs: Escape in a search closed the panel');
    return true;
  },
  async back(page, panel, rng, problems) {
    const link = await drawLink(panel, rng);
    const from = await place(panel);
    if (!link || !from) return false;
    await open(page, panel, link, problems);
    await panel.getByRole('button', { name: 'Back', exact: true }).click();
    await settled(page);
    const to = await place(panel);
    if (to?.path !== from.path || Math.abs(to.scroll - from.scroll) > 2)
      problems.push(`docs: Back went to ${JSON.stringify(to)}, not ${JSON.stringify(from)}`);
    return true;
  },
  async resize(page, panel, rng, problems) {
    const edge = panel.getByRole('separator', { name: 'Resize the docs panel' });
    // On a narrow window the panel covers the page.
    if (!(await edge.isVisible())) return false;
    const window = page.viewportSize()!.width;
    const x = rng.below(window);
    const before = await beside(page);
    await drag(page, edge, x, 200);
    const { width } = (await panel.boundingBox())!;
    // `DocsPanel.svelte` keeps it from 20rem to 60% of the window.
    const wanted = Math.min(Math.max(window - x, 320), window * 0.6);
    if (Math.abs(width - wanted) > 20) problems.push(`docs: dragged to ${wanted}, is ${width}`);
    const after = await beside(page);
    if (after !== before) problems.push(`docs: a drag changed ${before} to ${after}`);
    return true;
  },
  async escape(page, panel, rng, problems) {
    // Press Escape where opening the docs or the last move left the focus, or on the docs' text.
    const text = panel.locator('section p').first();
    if (rng.chance(2) && (await text.isVisible())) await text.click({ position: { x: 1, y: 1 } });
    const before = await beside(page);
    // With a search typed, the first press clears it.
    const search = panel.getByRole('searchbox');
    if (await search.inputValue()) {
      await page.keyboard.press('Escape');
      if ((await panel.count()) === 0 || (await search.inputValue()))
        problems.push('docs: Escape did not clear the search alone');
    }
    await page.keyboard.press('Escape');
    await settled(page);
    if ((await panel.count()) > 0) problems.push('docs: Escape left the panel open');
    const after = await beside(page);
    if (after !== before) problems.push(`docs: Escape changed ${before} to ${after}`);
    return true;
  },
};

/** Drags `divider` (`gui-frontend/src/Divider.svelte`) to a place in the window. */
export async function drag(page: Page, divider: Locator, x: number, y: number) {
  await divider.hover();
  await page.mouse.down();
  await page.mouse.move(x, y, { steps: 5 });
  await page.mouse.up();
}

/** One of the docs links that the panel shows, scrolled to, as a person must before following it. */
async function drawLink(panel: Locator, rng: Rng): Promise<Locator | undefined> {
  const onThisPage = panel.locator('.toc:not([open]) > summary');
  if (rng.chance(2) && (await onThisPage.isVisible())) await onThisPage.click();
  // All but the page's own address, which opens a tab.
  const links = panel.locator(`:not(.where) > ${LINK}`).filter({ visible: true });
  const i = rng.index(await links.count());
  if (i === undefined) return undefined;
  await links.nth(i).scrollIntoViewIfNeeded();
  return links.nth(i);
}

/** Follows one of the docs links that the panel shows, and checks where it leads. */
async function follow(page: Page, panel: Locator, rng: Rng, problems: string[]): Promise<boolean> {
  const link = await drawLink(panel, rng);
  if (!link) return false;
  await open(page, panel, link, problems);
  return true;
}

/** Clicks `link`, and checks that the panel shows what it names. */
async function open(page: Page, panel: Locator, link: Locator, problems: string[]) {
  const href = (await link.getAttribute('href'))!;
  await link.click();
  await shows(page, panel, href, problems);
}

/** Checks that the panel shows the page `href` names, at its section. */
async function shows(page: Page, panel: Locator, href: string, problems: string[]) {
  await settled(page);
  const [path, section] = href.slice(SITE.length).split('#');
  const at = await place(panel);
  if (at?.path !== path) {
    problems.push(`docs: ${href} opened ${at?.path ?? 'nothing'}`);
    return;
  }
  if ((await panel.locator('section').count()) === 0) problems.push(`docs: ${href} is empty`);
  if (!section) return;
  const seen = await panel.locator(`[id="docs-${section}"]`).evaluateAll((all) =>
    all.some((e) => {
      const r = e.getBoundingClientRect();
      const body = e.closest('.body')!.getBoundingClientRect();
      return r.bottom > body.top && r.top < body.bottom;
    }),
  );
  if (!seen) problems.push(`docs: ${href} did not open at its section`);
}

/** The page the panel shows and how far it is scrolled, or null while it shows a search or the contents. */
async function place(panel: Locator): Promise<{ path: string; scroll: number } | null> {
  const site = panel.getByRole('link', { name: 'Open on smeltr.sh' });
  if ((await site.count()) === 0) return null;
  return {
    path: (await site.getAttribute('href'))!.slice(SITE.length),
    scroll: await panel.locator('.body').evaluate((b) => b.scrollTop),
  };
}

/** What a person has beside the panel: the page they are on, the dialogs open over it, and what they typed. */
function beside(page: Page): Promise<string> {
  return page.evaluate(() =>
    JSON.stringify([
      location.hash,
      document.querySelectorAll('dialog[open]').length,
      [...document.querySelectorAll<HTMLInputElement>('input, textarea, select')]
        .filter((e) => !e.closest('.docs-panel'))
        .map((e) => (e.type === 'checkbox' || e.type === 'radio' ? e.checked : e.value)),
    ]),
  );
}
