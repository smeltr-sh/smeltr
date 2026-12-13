// The GUI fuzzer. Each seed is one person on a leader of their own, starting on a page with a theme and a window
// size the seed draws, then walking the GUI by what is on screen: clicking, typing, choosing, going back,
// reloading, losing the session. After every step, what a person sees must work:
//
// - no control is locked except on a viewer's page in the app;
// - every control that looks usable is the topmost thing at its own center, so a click reaches it;
// - a field clicked and typed into takes both the focus and the text;
// - the page throws nothing, logs no error, and the leader answers nothing with a 5xx.
//
// Every control a seed's person is shown -- each dropdown option and listbox suggestion among them -- is one to
// exercise. A seed first opens every page its person can reach, then walks until it has exercised every control it
// has seen, half its steps aimed at one it has not.
//
// A failure names its seed and the steps that led there. `SMELTR_FUZZ_SEED=n` replays one; `SMELTR_FUZZ_SEEDS=n`
// runs `n`. `gui-fuzz-coverage.spec.ts` then checks that the seeds reached every option below and every control.
import type { Browser, Page } from '@playwright/test';
import {
  test,
  expect,
  claimAdmin,
  settled,
  signInThroughGui,
  watchRequests,
  ADMIN_PASSWORD,
  type Api,
  type Leader,
} from '../fleet';
import { type Nothing, Rng, seeds } from '../fuzz';
import {
  ACTIONS,
  DEFAULT_SEEDS,
  HELD_IN,
  THEMES,
  VIEWPORTS,
  WHO,
  type Action,
  type Who,
} from '../gui-fuzz';
import { CLIENT_ID, CLIENT_SECRET, Provider } from '../oidc';
import { type Control, onScreenControls, routeOf } from '../census';
import { CLICKABLE, TYPEABLE, listen, onScreen, screen } from '../onscreen';
import { recordReached } from '../run';

/** Where a walk may start before it has seen a link: each tab, the authoring pages behind the scope chip, and what
 * belongs to the person, behind their name. */
const STARTS = [
  '#/status',
  '#/status/logs',
  '#/map',
  '#/build',
  '#/build/sources',
  '#/build/destinations',
  '#/build/pipelines',
  '#/build/routes',
  '#/build/lookups',
  '#/changes',
  '#/admin',
  '#/admin/system/general',
  '#/admin/system/agents',
  '#/me/agent-permissions',
  '#/me/agent',
];

/** Steps every walk takes, whatever it has left to exercise. */
const STEPS = 12;
/** Steps a walk may take to exercise every control it has seen. */
const MAX_STEPS = 1500;

/** What gets typed. Each has a letter, so a text field that takes it changes. */
const TEXT = [
  'abc',
  'Hello world',
  'ünïcødé x',
  '  spaced  ',
  '<b>x</b>',
  "'; drop table x",
  'a'.repeat(300),
];

const PROVIDER_GROUP = 'smeltr-people';
/** The worker group every leader starts with. */
const GROUP = 'default';
const ROLE_OF: Partial<Record<Who, string>> = {
  viewer: 'viewer',
  editor: 'editor',
  deployer: 'deployer',
};

type Walk = {
  seed: number;
  rng: Rng;
  who: Who;
  page: Page;
  leader: Leader;
  /** The password a local sign-in uses now. */
  password: string;
  steps: string[];
  problems: string[];
  links: Set<string>;
  signIns: number;
  /** What is on screen, as the last check found it. */
  here: Control[];
  /** Every control the walk has seen, by key. */
  seen: Set<string>;
  /** The controls the walk has exercised, by key. */
  exercised: Set<string>;
};

/** Configures `leader` to sign people in through `provider`, with a group whose role gives `level` in `area`. */
async function offerSso(api: Api, provider: Provider, level: string, area: string) {
  await api.put('/api/settings/oidc', {
    enabled: true,
    issuer: provider.base,
    clientId: CLIENT_ID,
    clientSecret: CLIENT_SECRET,
  });
  await api.put(`/api/roles/${PROVIDER_GROUP}`, {
    groups: [PROVIDER_GROUP],
    areas: { [area]: level },
  });
}

/** Signs in as the seed's person by whichever way the screen offers, or chooses their password. */
async function signIn(walk: Walk) {
  const { page, who, leader } = walk;
  const on = await screen(page);
  // A help the walk opened can lie over the form; a person closes it before signing in.
  if (await page.locator('[popover]:popover-open').count()) await page.keyboard.press('Escape');
  if (on === 'choose-password') {
    const chosen = `fuzz-chosen-${walk.seed}`;
    for (const label of ['New password', 'Confirm new password']) {
      const field = page.getByLabel(label, { exact: true });
      await field.click();
      await field.fill(chosen);
    }
    await page.getByRole('button', { name: 'Change password' }).click();
    walk.password = chosen;
    return;
  }
  if (on !== 'sign-in') return;
  walk.signIns++;
  if (ROLE_OF[who]) {
    // A click may have gone on to the password form, which has its way back to the choice.
    const back = page.getByRole('button', { name: 'Back' });
    if (await back.isVisible()) await back.click();
    await page.getByRole('link', { name: 'Sign in with SSO' }).click();
    return;
  }
  const byUsername = page.getByRole('button', { name: 'Sign in with username' });
  if (await byUsername.isVisible()) await byUsername.click();
  // Too many attempts hold the button until the wait is over; the walk goes on without signing in.
  if (await page.getByRole('button', { name: 'Sign in' }).isDisabled()) return;
  await signInThroughGui(page, leader.username, walk.password);
}

/** The indices, among `selector`'s matches, of the controls on screen. */
function controls(walk: Walk, selector: string): number[] {
  return [...new Set(walk.here.filter((c) => c.selector === selector).map((c) => c.index))];
}

/** The key of what `selector`'s `index`th match is, and of its `option`. */
function keyOf(walk: Walk, selector: string, index: number, option?: number): string | undefined {
  return walk.here.find((c) => c.selector === selector && c.index === index && c.option === option)
    ?.key;
}

/** Notes the control `selector`'s `index`th match, and its `option`, as exercised. */
function exercised(walk: Walk, selector: string, index: number, option?: number) {
  const key = keyOf(walk, selector, index, option);
  if (key) walk.exercised.add(key);
}

/** How many of the controls the walk has seen it has not exercised. */
function left(walk: Walk): string[] {
  return [...walk.seen].filter((k) => !walk.exercised.has(k)).sort();
}

/** The checks every step must leave true. */
async function check(walk: Walk) {
  const { page, who } = walk;
  // Settled first: until the app has loaded, the screen reads as no screen, and a viewer's locks as a finding.
  await settled(page);
  const mayLock = (await screen(page)) === 'app' && who === 'viewer';
  walk.problems.push(...(await onScreen(page, mayLock)));
  walk.here = await onScreenControls(page);
  for (const c of walk.here) walk.seen.add(c.key);
  for (const href of await page
    .locator('a[href^="#/"]')
    .evaluateAll((as) => as.map((a) => a.getAttribute('href')!)))
    walk.links.add(href.split('?')[0]);
}

/** Clicks `selector`'s `index`th match. */
async function click(walk: Walk, selector: string, index: number): Promise<string> {
  const target = walk.page.locator(selector).nth(index);
  const label = await describe(target);
  try {
    await target.click({ timeout: 5_000 });
    exercised(walk, selector, index);
  } catch (e) {
    const why = String(e);
    if (/intercepts pointer events/.test(why))
      walk.problems.push(`click on ${label} was taken by another element: ${why.split('\n')[0]}`);
    else if (!/detached|not visible|Timeout/.test(why)) throw e;
  }
  return `click ${label}`;
}

/** Types into the `index`th text field: a number into a number field, else one of `TEXT`. */
async function type(walk: Walk, index: number): Promise<string | Nothing> {
  const { page, rng } = walk;
  const target = page.locator(TYPEABLE).nth(index);
  const [number, word] = [rng.below(1000), rng.pick(TEXT)];
  const label = await describe(target);
  const numeric = (await target.getAttribute('type')) === 'number';
  const text = numeric ? String(number) : word;
  try {
    await target.click({ timeout: 5_000 });
  } catch (e) {
    if (/intercepts pointer events/.test(String(e)))
      walk.problems.push(`click into ${label} was taken by another element`);
    return { nothing: `type: ${label} could not be clicked` };
  }
  // The click may have taken the field away -- a row it closed -- and one gone is not judged.
  const before = await target.inputValue({ timeout: 1_000 }).catch(() => null);
  if (before === null) return { nothing: `type: ${label} went when clicked` };
  await page.keyboard.press('ControlOrMeta+a');
  await page.keyboard.type(text, { delay: 0 });
  exercised(walk, TYPEABLE, index);
  const typed = await target
    .evaluate(
      (el: HTMLInputElement) => ({ focused: document.activeElement === el, after: el.value }),
      null,
      {
        timeout: 1_000,
      },
    )
    .catch(() => null);
  if (typed && (!typed.focused || (typed.after === before && before !== text)))
    walk.problems.push(`${label} did not take both the focus and "${text.slice(0, 20)}"`);
  return `type "${text.slice(0, 20)}" into ${label}`;
}

/** Chooses option `option` of the `index`th dropdown. */
async function choose(walk: Walk, index: number, option: number): Promise<string> {
  const target = walk.page.locator('select').nth(index);
  const label = await describe(target);
  await target
    .selectOption({ index: option }, { timeout: 5_000 })
    .then(() => exercised(walk, 'select', index, option))
    .catch(async (e) => {
      // A choice can redraw the page and take the select with it; a select still there refused the choice.
      if (await target.isVisible()) walk.problems.push(`choose option ${option}: ${e.message}`);
    });
  return `choose option ${option} of ${label}`;
}

/** One step, drawn from what is on screen. Returns what it did, or why there was nothing to do. */
async function step(walk: Walk, action: Action | 'aim'): Promise<string | Nothing> {
  const { page, rng, leader } = walk;
  switch (action) {
    case 'click': {
      const usable = controls(walk, CLICKABLE);
      const i = rng.index(usable.length);
      if (i === undefined) return { nothing: 'click: nothing to click' };
      return click(walk, CLICKABLE, usable[i]);
    }
    case 'type': {
      const usable = controls(walk, TYPEABLE);
      const i = rng.index(usable.length);
      if (i === undefined) return { nothing: 'type: nothing to type in' };
      return type(walk, usable[i]);
    }
    case 'choose': {
      const usable = controls(walk, 'select');
      const i = rng.index(usable.length);
      if (i === undefined) return { nothing: 'choose: nothing to choose' };
      const options = walk.here.filter((c) => c.selector === 'select' && c.index === usable[i]);
      const o = rng.index(options.length);
      if (o === undefined) return { nothing: 'choose: no option' };
      return choose(walk, usable[i], options[o].option!);
    }
    case 'aim': {
      const unexercised = walk.here.filter((c) => !walk.exercised.has(c.key));
      if (unexercised.length === 0) {
        // Nothing here is left: go where something is.
        const routes = [...new Set(left(walk).map(routeOf))].filter((r) => r !== 'shell');
        if (routes.length === 0)
          return { nothing: 'aim: nothing left but the shell, which is here' };
        const route = rng.pick(routes);
        await page.evaluate((h) => (location.hash = h), route);
        return `go to ${route}, which has controls left`;
      }
      const target = rng.pick(unexercised);
      switch (target.kind) {
        case 'click':
        case 'suggestion':
          return click(walk, target.selector, target.index);
        case 'type':
          return type(walk, target.index);
        case 'choose':
          return choose(walk, target.index, target.option!);
      }
    }
    case 'go': {
      const hash = rng.pick([...walk.links, ...STARTS].sort());
      // A fresh load draws every screen anew; a change of hash keeps the shell and swaps the page.
      if (rng.chance(2)) {
        await page.goto('about:blank');
        await page.goto(`${leader.url}/${hash}`);
        return `load ${hash}`;
      }
      await page.evaluate((h) => (location.hash = h), hash);
      return `go to ${hash}`;
    }
    case 'back':
      await page.goBack().catch(() => {});
      return 'back';
    case 'reload':
      await page.reload();
      return 'reload';
    case 'lose-session':
      await page.context().clearCookies();
      if (rng.chance(2)) await page.reload();
      return 'lose the session';
    case 'keys': {
      const presses = 1 + rng.below(6);
      for (let i = 0; i < presses; i++) await page.keyboard.press('Tab');
      const key = rng.pick(['Enter', 'Space', 'Escape']);
      await page.keyboard.press(key);
      return `tab ${presses}, ${key}`;
    }
    case 'sign-in':
      await signIn(walk);
      return `sign in (${await screen(page)})`;
  }
}

async function describe(target: ReturnType<Page['locator']>): Promise<string> {
  return target
    .evaluate((el) => {
      const text = (
        el.getAttribute('aria-label') ??
        el.getAttribute('name') ??
        el.textContent ??
        ''
      ).trim();
      return `<${el.tagName.toLowerCase()}> "${text.slice(0, 30)}"`;
    })
    .catch(() => '<gone>');
}

/** Draws the next action. Signing in comes first whenever the person is not in, so a walk is mostly spent inside
 * the GUI; the session is lost seldom, since every sign-in spends the throttle's allowance. */
async function next(walk: Walk): Promise<Action | 'aim'> {
  const on = await screen(walk.page);
  // Somebody signed out stays out longer, so the screens shown in place of a page get walked too.
  const eager = walk.who === 'signed-out' ? walk.rng.chance(4) : !walk.rng.chance(3);
  if ((on === 'sign-in' || on === 'choose-password') && walk.signIns < 4 && eager) return 'sign-in';
  // Half the steps go to what has not been exercised, or a walk would not reach every control it has seen.
  if (left(walk).length > 0 && walk.rng.chance(2)) return 'aim';
  const action = walk.rng.pick(ACTIONS);
  if (action === 'lose-session' && !walk.rng.chance(3)) return 'click';
  return action;
}

async function walk(seed: number, browser: Browser, leader: Leader, api: Api | null, who: Who) {
  const rng = new Rng(seed);
  const theme = rng.pick(THEMES);
  const size = rng.pick(Object.keys(VIEWPORTS) as (keyof typeof VIEWPORTS)[]);
  const start = rng.pick(STARTS);
  const reached = new Set<string>([`who:${who}`, `theme:${theme}`, `viewport:${size}`]);
  const [seen, exercised] = [new Set<string>(), new Set<string>()];

  let provider: Provider | null = null;
  const context = await browser.newContext({ ignoreHTTPSErrors: true, viewport: VIEWPORTS[size] });
  try {
    if (ROLE_OF[who]) {
      provider = await Provider.start({
        subject: `00u-${who}`,
        name: `Fuzz ${who}`,
        email: `${who}@example.com`,
        groups: [PROVIDER_GROUP],
      });
      // Taken in turn, as `who` is, so the default seeds hold both.
      const heldIn = HELD_IN[seed % HELD_IN.length];
      reached.add(`held-in:${heldIn}`);
      await offerSso(api!, provider, ROLE_OF[who]!, heldIn === 'group' ? GROUP : 'shared');
    }
    await context.addInitScript((t) => {
      // `about:blank`, between loads, has no storage.
      if (location.protocol === 'https:') localStorage.setItem('smeltr-theme', t);
    }, theme);
    const page = await context.newPage();
    watchRequests(page);
    const state: Walk = {
      seed,
      rng,
      who,
      page,
      leader,
      password: who === 'administrator' ? ADMIN_PASSWORD : leader.oneTimePassword,
      steps: [`start on ${start} as ${who}, ${theme}, ${size}`],
      problems: [],
      links: new Set(),
      signIns: 0,
      here: [],
      seen,
      exercised,
    };
    listen(page, leader, state.problems);
    await page.goto(`${leader.url}/${start}`);
    await check(state);
    if (who !== 'signed-out' && state.problems.length === 0) {
      await signIn(state);
      await check(state);
    }
    // Every page the person can reach, so the walk knows what it has to exercise before it sets out.
    for (const route of STARTS) {
      if (state.problems.length > 0) break;
      await page.evaluate((h) => (location.hash = h), route);
      state.steps.push(`look at ${route}`);
      await check(state);
    }
    const replay = () =>
      `seed ${seed} (replay with SMELTR_FUZZ_SEED=${seed}):\n  ${state.steps.join('\n  ')}`;
    try {
      for (
        let i = 0;
        i < MAX_STEPS && state.problems.length === 0 && (i < STEPS || left(state).length > 0);
        i++
      ) {
        const action = await next(state);
        const did = await step(state, action);
        if (typeof did === 'string' && action !== 'aim') reached.add(`action:${action}`);
        state.steps.push(typeof did === 'string' ? did : did.nothing);
        // Somewhere outside the leader -- the provider mid-redirect, or a link that left -- is waited out.
        await page.waitForURL((u) => u.href.startsWith(leader.url) || u.protocol === 'about:', {
          timeout: 10_000,
        });
        await check(state);
      }
    } catch (e) {
      // A step that could not finish fails the seed too, said with the steps that led to it.
      throw new Error(`${replay()}\n${e instanceof Error ? e.message : e}`);
    }
    expect(state.problems, replay()).toEqual([]);
  } finally {
    // A test that ran out of time has had its context closed already.
    await context.close().catch(() => {});
    await provider?.stop();
    recordReached('fuzz', seed, [...reached, ...[...exercised].map((k) => `control:${who} ${k}`)]);
    recordReached(
      'fuzz-seen',
      seed,
      [...seen].map((k) => `control:${who} ${k}`),
    );
  }
}

for (const seed of seeds(DEFAULT_SEEDS)) {
  const who = WHO[seed % WHO.length];
  test(`gui fuzz seed ${seed} (${who})`, async ({ browser, leader }) => {
    test.setTimeout(1_800_000);
    // A person who signs in with the one-time password must find it unspent.
    const api = who === 'signed-out' || who === 'required-change' ? null : await claimAdmin(leader);
    try {
      await walk(seed, browser, leader, api, who);
    } finally {
      await api?.ctx.dispose();
    }
  });
}
