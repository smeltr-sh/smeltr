// What an administrator does, from a fresh install to records flowing and back, as moves the journey fuzzer
// (`specs/journey-fuzz.spec.ts`) strings together. Each move is done through the GUI, by role and label, and then
// checked against what is true outside the page: the leader's API, the worker it started, the records at the sink.
// `World` is what the moves so far have left the leader holding; a move is offered only when it makes sense there.
import fs from 'node:fs';
import path from 'node:path';
import type { Browser, Locator, Page } from '@playwright/test';
import {
  expect,
  goto,
  settled,
  signInThroughGui,
  type Api,
  type Fleet,
  type Leader,
  withKey,
} from '../fleet';
import type { Nothing, Rng } from '../fuzz';
import { MODEL_CONTEXT, MODEL_KEY, request, say, type FakeModel } from '../model';
import { CLIENT_ID, CLIENT_SECRET, type Provider } from '../oidc';
import { freePort } from '../ports';
import type { FakeElasticsearch } from '../sinks';
import type { Authority } from '../acme';
import {
  openAdmin,
  openRowMenu,
  openWorkersTab,
  startWorkerFromLines,
  workerRow,
  workerRowOf,
} from './admin';
import { conversationLink, openAgent, openConversation, pickModel } from './agent';
import {
  avro,
  avroFile,
  ORDERS_FIELDS,
  DELTA_LOCATION,
  DELTA_BUCKET,
  ICEBERG_BUCKETS,
  type FakeS3,
} from '../buckets';
import {
  acmeNewRoot,
  renewAcme,
  refuseDns01,
  replaceCertificate,
  switchToAcme,
  switchToLeaderIssued,
  switchToUploaded,
  type Pki,
} from './certificates';
import { historyRow } from './change';
import { openSettings, pill, routeFrom } from './routes';
import { recordsOf } from '../samples';
import { pick } from '../pick';

/** What one branch or deploy holds of what the moves add: the ids of sources, destinations, lookup tables, grok
 * patterns, schemas and worker groups, the names of pipelines and samples, each eval step as its pipeline and the field
 * it sets, each schema a pipeline produces as its pipeline and the schema's id, the pipelines with a Parser of `_raw`,
 * and each route by its source, its pipeline's name and the destination it delivers to, if any. */
export type Config = {
  sources: string[];
  destinations: string[];
  pipelines: string[];
  steps: string[];
  routes: { source: string; pipeline: string; to: string | null }[];
  lookups: string[];
  grokPatterns: string[];
  schemas: string[];
  produces: string[];
  parses: string[];
  samples: string[];
  groups: string[];
};

const EMPTY: Config = {
  sources: [],
  destinations: [],
  pipelines: [],
  steps: [],
  routes: [],
  lookups: [],
  grokPatterns: [],
  schemas: [],
  produces: [],
  parses: [],
  samples: [],
  groups: [],
};
const copy = (c: Config): Config => structuredClone(c);

export type World = {
  /** The administrator's own password, once chosen. */
  password: string | null;
  /** The branch the GUI edits on, once a save has named one; `null` on main. */
  branch: string | null;
  /** The branch exists on the leader, and holds a save main lacks. */
  branchSaved: boolean;
  /** What the branch holds, or main when there is none. */
  editing: Config;
  /** `main`'s commits that deployed something, oldest first, the install's own first. */
  deploys: { subject: string; config: Config }[];
  /** Which of `deploys` the fleet runs. */
  running: number;
  /** A rollback holds the fleet behind main. */
  held: boolean;
  /** The open change's title. */
  change: string | null;
  /** The change was closed, and not reopened. */
  closed: boolean;
  /** Each worker, and the group it was enrolled in. */
  workers: Map<string, { state: 'heartbeating' | 'revoked'; group: string }>;
  /** Each secret's newest version. */
  secrets: Map<string, number>;
  /** Each certificate added to the list, by name. */
  certificates: Map<string, Pki>;
  /** For names nothing has used yet. */
  made: number;
  /** Each Elasticsearch destination's index, which it keeps after it is removed, for a rollback that runs it again. */
  indexes: Map<string, string>;
  /** The schemas added with fields, whose fields the Elasticsearch view can map. */
  fielded: string[];
  /** When the administrator signed in, the API's own sign-in among them: the leader allows five a minute. */
  signIns: number[];
  /** Each local account the administrator added, by username, and whether it is enabled. */
  accounts: Map<string, boolean>;
  /** Each role the journey made, and the administrator role, with the provider groups that give it. */
  roles: Map<string, string[]>;
  /** Each key account, by display name, and the key it holds in force. */
  keyAccounts: Map<string, string | null>;
  /** AI agents are turned on, against the journey's model endpoint. */
  agentsOn: boolean;
  /** The administrator's conversations with their agent, by title. */
  conversations: string[];
  /** Those summarized or cleared with nothing said since, which cannot be again until something is. */
  restarted: string[];
  /** Single sign-on is on, through the journey's provider. */
  sso: boolean;
  /** The provider's person has signed in, so the leader knows their groups. */
  ssoSignedIn: boolean;
  /** An administrator has found the provider's person's refused sign-in in the logs. */
  refusalSeen: boolean;
  /** The idle timeout the Sessions form last saved, in seconds. */
  idle: number | null;
  /** An uploaded certificate is in force, in place of the leader's own. */
  supplied: boolean;
  /** The certificate in force was ordered from the journey's certificate authority. It is supplied too. */
  acme: boolean;
  /** A certificate was ordered over ACME, so ordering is on, and stays on after a switch away from it. */
  ordered: boolean;
};

export function newWorld(): World {
  return {
    password: null,
    branch: null,
    branchSaved: false,
    editing: copy(EMPTY),
    deploys: [{ subject: 'worker group default', config: copy(EMPTY) }],
    running: 0,
    held: false,
    change: null,
    closed: false,
    indexes: new Map(),
    workers: new Map(),
    secrets: new Map(),
    certificates: new Map(),
    made: 0,
    fielded: [],
    signIns: [],
    accounts: new Map(),
    roles: new Map([['administrator', []]]),
    keyAccounts: new Map(),
    agentsOn: false,
    conversations: [],
    restarted: [],
    sso: false,
    ssoSignedIn: false,
    refusalSeen: false,
    idle: null,
    supplied: false,
    acme: false,
    ordered: false,
  };
}

export type Journey = {
  page: Page;
  rng: Rng;
  leader: Leader;
  fleet: Fleet;
  sink: FakeElasticsearch;
  /** The fake S3 that holds `BUCKETS`. */
  bucket: FakeS3;
  /** The OpenID provider single sign-on is set up against; it signs in one person of `PROVIDER_GROUP`. */
  provider: Provider;
  /** The model endpoint AI agents are turned on against. */
  model: FakeModel;
  /** The certificate authority the leader's certificate is ordered from over ACME. */
  authority: Authority;
  browser: Browser;
  world: World;
  /** The administrator over the API, for checking what the GUI did. It arranges nothing. */
  truth: () => Promise<Api>;
};

export type Move = {
  name: string;
  /** How often it is drawn here; 0 when it makes no sense. */
  weight: (w: World) => number;
  /** The moves it makes possible. */
  leadsTo?: readonly string[];
  /** Does it through the GUI and checks it. Answers what it drew, or why there was nothing to do. */
  run: (j: Journey) => Promise<string | Nothing>;
};

/** A rate the GUI prints that is above zero. */
const MOVING = /(0\.\d*[1-9]|[1-9][\d.]*) rows\/s/;

/** The metrics sources the fleet runs with no route, which the branch still holds and no edit has routed since. */
const streamless = (w: World) => {
  const running = w.deploys[w.running].config;
  return running.sources.filter(
    (s) =>
      s.startsWith('src-') &&
      w.editing.sources.includes(s) &&
      !running.routes.some((r) => r.source === s) &&
      !w.editing.routes.some((r) => r.source === s),
  );
};

/** The workers heartbeating, in `group` where it is named. The journey's sources run in `default`, so a move that needs
 * a worker to read one needs one there. */
const heartbeating = (w: World, group?: string) =>
  [...w.workers]
    .filter(([, s]) => s.state === 'heartbeating' && (group === undefined || s.group === group))
    .map(([n]) => n);

/** The journey's workers share a host, so a receiver's port goes to one of them and the others keep what they ran.
 * A worker of another group holding it leaves `default`'s behind every deploy, so a journey has receivers or worker
 * groups, never both. */
const receiving = (w: World) =>
  [...w.editing.sources, ...w.deploys[w.running].config.sources].some((s) => s.startsWith('in-'));
const grouping = (w: World) =>
  w.editing.groups.length > 0 || w.deploys[w.running].config.groups.length > 0;

/** What `api` reads on `branch`, as `Config` names it: `shared/`'s, where a new browser edits, and the default
 * group's together. */
async function configOn(api: Api, branch: string): Promise<Config> {
  const c: Config = copy(EMPTY);
  const on = encodeURIComponent(branch);
  const names = new Map<string, string>();
  const routes: { source: string; pipeline: string; deliver?: { to: string[] }[] }[] = [];
  for (const scope of ['shared', 'default']) {
    const res = await api.get(`/api/areas/${scope}?branch=${on}`);
    c.sources.push(...res.config.sources.map((s: { id: string }) => s.id));
    c.destinations.push(...res.config.destinations.map((d: { id: string }) => d.id));
    for (const p of res.config.pipelines as {
      id: string;
      name: string;
      produces?: string[];
      steps: { type: string; input?: string; assignments?: { target: string }[] }[];
    }[]) {
      c.pipelines.push(p.name);
      names.set(p.id, p.name);
      c.produces.push(...(p.produces ?? []).map((schema) => `${p.name}:${schema}`));
      for (const step of p.steps)
        if (step.type === 'eval') c.steps.push(`${p.name}:${step.assignments![0].target}`);
      if (p.steps.some((step) => step.type === 'parser' && step.input === '_raw'))
        c.parses.push(p.name);
    }
    routes.push(...res.config.routes);
    c.lookups.push(...(res.config.lookupTables ?? []).map((t: { id: string }) => t.id));
    c.grokPatterns.push(...(res.config.grokPatterns ?? []).map((p: { id: string }) => p.id));
    c.schemas.push(...(res.config.schemas ?? []).map((s: { id: string }) => s.id));
    const samples: { name: string }[] = (await api.get(`/api/areas/${scope}/samples?branch=${on}`))
      .samples;
    c.samples.push(...samples.map((s) => s.name));
  }
  // A route names its pipeline by id; the moves know it by the name they gave it.
  c.routes = routes.map((r) => ({
    source: r.source,
    pipeline: names.get(r.pipeline) ?? r.pipeline,
    to: r.deliver?.[0]?.to?.[0] ?? null,
  }));
  const groups: { id: string }[] = (await api.get(`/api/worker-groups?branch=${on}`)).groups;
  c.groups.push(...groups.map((g) => g.id).filter((id) => id !== 'default'));
  return c;
}

/** `c` in an order of its own, so two that hold the same compare equal. */
function sorted(c: Config): Config {
  const each = Object.fromEntries(
    Object.entries(c).map(([k, v]) => [
      k,
      [...(v as unknown[])].sort((a, b) => JSON.stringify(a).localeCompare(JSON.stringify(b))),
    ]),
  );
  return each as Config;
}

/** Checks the branch the GUI edits holds what the world says. */
async function editingIsSaved(j: Journey) {
  const on = await configOn(await j.truth(), j.world.branch!);
  expect(sorted(on), `branch ${j.world.branch} holds what was saved`).toEqual(
    sorted(j.world.editing),
  );
}

/** What `area` holds on `branch`, by default the branch being edited, or main before there is one. */
async function areaConfig(j: Journey, area: string, branch = j.world.branch ?? 'main') {
  return (await (await j.truth()).get(`/api/areas/${area}?branch=${encodeURIComponent(branch)}`))
    .config;
}

type Kind = 'sources' | 'destinations' | 'lookupTables' | 'schemas';

/** The `id` of `kind` that `shared` holds on the branch being edited. */
async function savedOn(j: Journey, kind: Kind, id: string) {
  return (await areaConfig(j, 'shared'))[kind].find((x: { id: string }) => x.id === id);
}

/** Expects the `id` of `kind` that the branch being edited holds to have `fields`, as the move drew and typed them. */
async function savedWith(j: Journey, kind: Kind, id: string, fields: Record<string, unknown>) {
  expect(await savedOn(j, kind, id), `${id} holds what was typed`).toMatchObject(fields);
}

/** Answers the GUI's ask for a branch, if it asks: an edit made on main names a new one. */
async function nameBranch(j: Journey) {
  const { page, world } = j;
  if (world.branch !== null) return;
  const prompt = page.getByRole('dialog', { name: 'branch required' });
  await expect(prompt).toBeVisible();
  const name = `edit-${world.made++}`;
  await prompt.getByLabel('branch to edit on').fill(name);
  await prompt.getByRole('button', { name: 'Edit on this branch' }).click();
  // Until it closes, a dialog the save came from is not the page's only one.
  await expect(prompt).toBeHidden();
  world.branch = name;
}

/** Clicks `button`, which saves, naming a branch if the GUI asks for one, and waits until `done`. */
async function saveBy(j: Journey, button: Locator, done: () => Promise<void>) {
  await button.click();
  await nameBranch(j);
  await done();
  await settled(j.page);
  j.world.branchSaved = true;
}

/** Captures two rows with the capture `form`, long enough for a fleet only now deployed to send them, and saves
 * them as the sample `name`. `seen` checks the capture before it is saved, and `done` that the save landed. */
async function captureTwo(
  j: Journey,
  form: Locator,
  name: string,
  seen: (saving: Locator) => Promise<void>,
  done: (saving: Locator) => Promise<void>,
) {
  await form.getByRole('spinbutton', { name: 'records' }).fill('2');
  await form.getByRole('spinbutton', { name: 'seconds' }).fill('45');
  await deployReached(j);
  await form.getByRole('button', { name: 'Start' }).click();
  const saving = j.page.getByRole('dialog', { name: /^Captured (from|at) / });
  await expect(saving).toBeVisible({ timeout: 60_000 });
  await seen(saving);
  await saving.getByLabel('Save as').fill(name);
  await saveBy(j, saving.getByRole('button', { name: 'Save sample' }), () => done(saving));
  j.world.editing.samples.push(name);
}

/** Saves what is on the page, naming a branch if the GUI asks for one, and waits until `done`. */
async function save(j: Journey, done: () => Promise<void>) {
  const { page, world, rng } = j;
  const saveButton = page.getByRole('button', { name: 'Save', exact: true });
  // Saying no first, as somebody who did not mean to, saves nothing; the edit stays to be saved.
  if (world.branch === null && rng.chance(4)) {
    await saveButton.click();
    const prompt = page.getByRole('dialog', { name: 'branch required' });
    await prompt.getByRole('button', { name: "Don't save" }).click();
    await expect(prompt).toBeHidden();
    expect((await (await j.truth()).get('/api/branches')).branches).toEqual([]);
  }
  await saveBy(j, saveButton, done);
}

/** Signs in with a username and password, choosing that way first where single sign-on is offered too. */
async function signInLocally(page: Page, world: World, username: string, password: string) {
  if (world.sso) await page.getByRole('button', { name: 'Sign in with username' }).click();
  await signInThroughGui(page, username, password);
}

// A save can take seconds on a busy machine, and the flag stays until it answers.
const unsaved = (page: Page) => () =>
  expect(page.getByText('Unsaved', { exact: true })).toHaveCount(0, { timeout: 30_000 });

const firstStart: Move = {
  name: 'first-start',
  weight: (w) => (w.password === null ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const password = `journey-${rng.below(1_000_000)}-password`;
    await page.goto(leader.url);
    await signInThroughGui(page, leader.username, leader.oneTimePassword);
    let drew = 'first start';
    // Two that differ are refused, and the form stays.
    if (rng.chance(3)) {
      await page.getByLabel('New password', { exact: true }).fill(password);
      await page.getByLabel('Confirm new password').fill(`${password}-not`);
      await page.getByRole('button', { name: 'Change password' }).click();
      await expect(page.getByRole('heading', { name: 'Choose your own password' })).toBeVisible();
      drew += ', a mismatch first';
    }
    await page.getByLabel('New password', { exact: true }).fill(password);
    await page.getByLabel('Confirm new password').fill(password);
    await page.getByRole('button', { name: 'Change password' }).click();
    await expect(page.getByRole('status')).toHaveText(
      'password changed -- sign in with your new one',
    );
    await signInThroughGui(page, leader.username, password);
    await expect(page.getByRole('navigation').first()).toBeVisible();
    world.password = password;
    await j.truth();
    world.signIns.push(Date.now(), Date.now(), Date.now());
    return drew;
  },
};

const signOutIn: Move = {
  name: 'sign-out-in',
  weight: (w) => (w.password ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    // The leader allows four sign-ins a minute. Past that the move waits rather than leaves the draw to the clock.
    const recent = world.signIns.filter((t) => Date.now() - t < 65_000).sort((a, b) => a - b);
    if (recent.length >= 4)
      await page.waitForTimeout(recent[recent.length - 4] + 65_000 - Date.now());
    let drew: string;
    if (rng.chance(2)) {
      await page.getByRole('button', { name: /^signed in as / }).click();
      await page.getByRole('button', { name: 'Sign out' }).click();
      drew = 'sign out and in';
    } else {
      await page.context().clearCookies();
      await page.reload();
      drew = 'lose the session, and sign in';
    }
    await expect(page.getByRole('heading', { name: 'Sign in to smeltr' })).toBeVisible();
    await signInLocally(page, world, leader.username, world.password!);
    world.signIns.push(Date.now());
    await expect(page.getByRole('navigation').first()).toBeVisible();
    // The branch in hand is the browser's, and outlives the session.
    await expect(page.getByRole('button', { name: /^Branch: / })).toHaveAccessibleName(
      new RegExp(`^Branch: ${world.branch ?? 'main'}\\b`),
    );
    return drew;
  },
};

const enrollWorker: Move = {
  name: 'enroll-worker',
  leadsTo: ['revoke-worker', 'rows-arrive'],
  // Up to two, and a third when none is left in `default`, where the journey's sources run.
  weight: (w) =>
    !w.password || heartbeating(w).length >= (heartbeating(w, 'default').length ? 2 : 3)
      ? 0
      : heartbeating(w, 'default').length
        ? 1
        : 3,
  run: async (j) => {
    const { page, fleet, world } = j;
    const name = `w${world.made++}`;
    await openAdmin(page, 'Workers');
    await openWorkersTab(page, 'Enrollment codes');
    await page.getByRole('button', { name: '+ Add enrollment code' }).click();
    const mint = page.getByRole('dialog', { name: 'new enrollment code' });
    await mint.getByRole('button', { name: 'Mint' }).click();
    const lines = await page
      .locator('pre')
      .filter({ hasText: 'SMELTR_WORKER_ENROLLMENT_CODE=' })
      .innerText();
    await page.getByRole('button', { name: 'Done' }).click();
    startWorkerFromLines(fleet, name, lines);
    await openWorkersTab(page, 'Workers');
    await workerRow(page, name, 'Heartbeating');
    world.workers.set(name, { state: 'heartbeating', group: 'default' });
    const workers: { workerId: string; revoked: boolean }[] = await (
      await j.truth()
    )
      .get('/api/workers')
      .then((a) => a.workers);
    expect(workers.find((w) => w.workerId === name)?.revoked).toBe(false);
    return `enroll ${name}`;
  },
};

const revokeWorker: Move = {
  name: 'revoke-worker',
  weight: (w) => (heartbeating(w).length ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const name = rng.pick(heartbeating(world));
    await openAdmin(page, 'Workers');
    const row = await workerRow(page, name, 'Heartbeating');
    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Revoke', exact: true }).click();
    await page
      .getByRole('dialog', { name: 'revoke worker' })
      .getByRole('button', { name: 'Revoke' })
      .click();
    await expect(row.getByRole('cell', { name: 'Revoked', exact: true })).toBeVisible();
    world.workers.set(name, { ...world.workers.get(name)!, state: 'revoked' });
    const workers: { workerId: string; revoked: boolean }[] = await (
      await j.truth()
    )
      .get('/api/workers')
      .then((a) => a.workers);
    expect(workers.find((w) => w.workerId === name)?.revoked).toBe(true);
    // A revoked worker keeps running what it has, a receiver's port with it, so the administrator shuts it down.
    await j.fleet.stopWorker(name);
    if (!rng.chance(2)) return `revoke ${name}`;

    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Remove', exact: true }).click();
    await page
      .getByRole('dialog', { name: 'remove worker' })
      .getByRole('button', { name: 'Remove' })
      .click();
    await expect(workerRowOf(page, name)).toHaveCount(0);
    world.workers.delete(name);
    const after: { workerId: string }[] = await (
      await j.truth()
    )
      .get('/api/workers')
      .then((a) => a.workers);
    expect(after.map((w) => w.workerId)).not.toContain(name);
    return `revoke ${name}, and remove it`;
  },
};

const addSource: Move = {
  name: 'add-source',
  leadsTo: ['add-route', 'route-stream'],
  weight: (w) =>
    !w.password || w.editing.sources.length >= 3 ? 0 : w.editing.sources.length ? 1 : 3,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `src-${world.made++}`;
    const seconds = 1 + rng.below(3);
    await goto(page, leader, '#/build/sources');
    await page.getByRole('button', { name: '+ Add source' }).click();
    await page.getByRole('button', { name: /^Local, each worker/ }).click();
    await page.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new smeltr metrics source/ });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    await form.getByRole('spinbutton', { name: /^bucket seconds/ }).fill(String(seconds));
    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, unsaved(page));
    world.editing.sources.push(id);
    await editingIsSaved(j);
    await savedWith(j, 'sources', id, { bucketSeconds: seconds });
    return `add source ${id}, every ${seconds}s`;
  },
};

/** Routes, from the map, what `plus` on `source`'s panel offers: a new pipeline made from a capture, its proposed JSON
 * Parser taken, then the route saved, which delivers to the first destination there is, as `add-route`'s does. Each
 * Save comes back to the page that sent it. */
async function routeFromMap(
  j: Journey,
  source: string,
  plus: (panel: Locator) => Locator,
  sample: string,
  pipeline: string,
  condition?: string,
) {
  const { page, leader, world } = j;
  // The journey's sources run in `default`, so that is where the map marks them.
  const card = page.locator(`a.node[title="${source}"][href*="group=default"]`);
  const panel = page.getByRole('complementary', { name: source });
  // A stream is listed once a worker's heartbeat has carried it to the leader.
  await goto(page, leader, '#/map');
  await expect(async () => {
    // A card drawn once rows arrive comes with a new layout.
    await page.reload();
    await card.click({ timeout: 2_000 });
    await expect(plus(panel)).toBeVisible({ timeout: 2_000 });
  }).toPass({ timeout: 60_000 });
  await plus(panel).click();

  const picker = page.getByRole('combobox', { name: 'pipeline', exact: true });
  await expect(picker).toHaveValue('');
  await pick(picker, { label: '+ New pipeline\u2026' });
  const form = page.getByRole('dialog', { name: 'capture a sample' });
  if (condition)
    await expect(form.getByRole('textbox', { name: /^Keep records where/ })).toHaveValue(condition);
  await captureTwo(
    j,
    form,
    sample,
    async () => {},
    // A metrics record is a line of JSON.
    () => expect(page.getByText(/records? read as JSON/)).toBeVisible(),
  );
  // A new pipeline is offered a name no other pipeline has.
  let named = pipeline;
  for (let n = 2; world.editing.pipelines.includes(named); n += 1) named = `${pipeline}-${n}`;
  await save(j, () => expect(picker).toHaveValue(named));
  world.editing.pipelines.push(named);
  world.editing.parses.push(named);
  const to = takingAny(world).length ? j.rng.pick(takingAny(world)) : null;
  if (to) await sendTo(j, page.locator(`.flow[data-source="${source}"]`), to);
  await save(j, () => expect(page).toHaveURL(/#\/map/));
  world.editing.routes.push({ source, pipeline: named, to });
  await editingIsSaved(j);
}

/** What a metrics source files every record under (`metrics::METRICS_TOPIC`), which is its one stream. */
const METRICS_STREAM = '__smeltr_metrics';

const routeStream: Move = {
  name: 'route-stream',
  leadsTo: ['open-change', 'broken-route'],
  // A metrics source the fleet runs with no route, so its rows arrive as a stream no route takes, and nothing
  // since has routed it.
  weight: (w) =>
    heartbeating(w, 'default').length &&
    streamless(w).length &&
    w.editing.routes.length < 3 &&
    !w.closed
      ? 4
      : 0,
  run: async (j) => {
    const { rng, world } = j;
    const source = rng.pick(streamless(world));
    const sample = `streamed ${world.made++}`;
    const condition = `__source.topic == "${METRICS_STREAM}"`;
    await routeFromMap(
      j,
      source,
      (panel) =>
        panel
          .getByRole('listitem')
          .filter({ hasText: METRICS_STREAM })
          .getByRole('button', { name: '+ Add route' }),
      sample,
      `${source}-parse`,
      condition,
    );
    const api = await j.truth();
    const on = encodeURIComponent(world.branch ?? 'main');
    const routes: { source: string; condition?: string }[] = [];
    for (const scope of ['shared', 'default'])
      routes.push(...(await api.get(`/api/areas/${scope}?branch=${on}`)).config.routes);
    expect(routes.find((r) => r.source === source)?.condition).toBe(condition);
    return `route ${source}'s stream ${METRICS_STREAM} from the map, its pipeline from a capture as ${sample}`;
  },
};

const refusedSource: Move = {
  name: 'refused-source',
  weight: (w) => (w.password ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    // An id already there, or none at all.
    const id = world.editing.sources.length && rng.chance(2) ? rng.pick(world.editing.sources) : '';
    const why = id ? `${id} is taken` : 'an id is required';
    const before = world.branchSaved ? await configOn(await j.truth(), world.branch!) : null;
    await goto(page, leader, '#/build/sources');
    await page.getByRole('button', { name: '+ Add source' }).click();
    await page.getByRole('button', { name: /^Local, each worker/ }).click();
    await page.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new smeltr metrics source/ });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    await expect(form.getByText(why).filter({ visible: true })).toBeVisible();
    await expect(form.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();
    await page.keyboard.press('Escape');
    await expect(form).toBeHidden();
    await expect(page.getByText('Unsaved', { exact: true })).toHaveCount(0);
    if (before) expect(await configOn(await j.truth(), world.branch!)).toEqual(before);
    return `a source with ${id ? `the id ${id}` : 'no id'} is refused`;
  },
};

/** A bucket of the journey's fake S3 (`Journey.bucket`), and its one Avro file of two orders. */
export const AVRO_BUCKET = 'orders';
const ORDER_SCHEMA = {
  type: 'record',
  name: 'Order',
  fields: [
    { name: 'order_id', type: 'long' },
    {
      name: 'customer',
      type: {
        type: 'record',
        name: 'Customer',
        fields: [
          { name: 'email', type: 'string' },
          { name: 'country', type: 'string' },
        ],
      },
    },
    { name: 'total', type: 'double' },
    { name: 'tags', type: { type: 'array', items: 'string' } },
    { name: 'paid', type: 'boolean' },
  ],
};
const order = (id: number) =>
  Buffer.concat([
    avro.long(id),
    avro.string(`c${id}@example.com`),
    avro.string('NO'),
    avro.double(9.5 * id),
    avro.array([avro.string('gift')]),
    avro.boolean(id % 2 === 0),
  ]);
/** Each bucket of the journey's fake S3: `AVRO_BUCKET`, and those of a Delta and an Iceberg table. */
export const BUCKETS = new Map([
  DELTA_BUCKET,
  ...ICEBERG_BUCKETS,
  [AVRO_BUCKET, new Map([['2026/orders.avro', avroFile(ORDER_SCHEMA, [order(1), order(2)])]])],
]);
/** The fields a fill declares from `ORDER_SCHEMA`, nested ones named with dots. */
const ORDER_FIELDS = [
  { name: 'order_id', type: 'i64' },
  { name: 'customer.email', type: 'str' },
  { name: 'customer.country', type: 'str' },
  { name: 'total', type: 'f64' },
  { name: 'tags', type: 'array<str>' },
  { name: 'paid', type: 'bool' },
];

const fillAvro: Move = {
  name: 'fill-avro',
  leadsTo: ['broken-route'],
  weight: (w) =>
    heartbeating(w, 'default').length && !w.editing.sources.some((s) => s.startsWith('avro-'))
      ? 1
      : 0,
  run: async (j) => {
    const { page, leader, rng, world, bucket } = j;
    const id = `avro-${world.made++}`;
    // A field already declared keeps the type it was given; the fill types only the rest.
    const typed = rng.chance(2);
    await goto(page, leader, '#/build/sources');
    await page.getByRole('button', { name: '+ Add source' }).click();
    await page.getByRole('button', { name: /^Pull, one worker/ }).click();
    await page.getByRole('button', { name: 'S3 listing', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new S3 listing source/ });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    await form.getByRole('textbox', { name: /^bucket/ }).fill(AVRO_BUCKET);
    await form.getByRole('combobox', { name: /^format/ }).selectOption('avro');
    if (typed) {
      await form.getByRole('button', { name: '+ field' }).click();
      await form
        .getByRole('textbox', { name: /^field \d+ name$/ })
        .last()
        .fill('total');
      await form
        .getByRole('combobox', { name: /^field \d+ type$/ })
        .last()
        .selectOption('str');
    }
    await form.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await form.getByRole('textbox', { name: /^endpoint/ }).fill(bucket.url);
    await form.getByRole('textbox', { name: /^region/ }).fill('us-east-1');

    await form.getByRole('button', { name: 'Fill from a message' }).click();
    const capture = page.getByRole('dialog', { name: 'Fill the Avro fields from a message' });
    // The capture runs on a group's workers, and `default` is where the journey's are.
    await capture.getByRole('combobox', { name: 'Worker group' }).selectOption('default');
    await deployReached(j);
    await capture.getByRole('button', { name: 'Start' }).click();
    const take = capture.getByRole('button', { name: 'Fill fields' });
    await expect(take).toBeVisible({ timeout: 60_000 });
    await expect(capture).toContainText('c1@example.com');
    await take.click();
    await expect(capture).toBeHidden();
    await expect(form.getByText(/Filled from a message on worker \S+ · 6 fields/)).toBeVisible();
    const fields = ORDER_FIELDS.map((f) =>
      typed && f.name === 'total' ? { ...f, type: 'str' } : f,
    );

    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, unsaved(page));
    world.editing.sources.push(id);
    await editingIsSaved(j);
    const saved = await savedOn(j, 'sources', id);
    expect(saved.fields, `${id} declares the file's fields`).toEqual(fields);
    return `add Avro source ${id}, its fields filled from a message${typed ? ', total typed str first' : ''}`;
  },
};

const readColumns = (type: 'Delta' | 'Iceberg'): Move => ({
  name: `read-${type.toLowerCase()}-columns`,
  leadsTo: ['broken-route'],
  weight: (w) =>
    heartbeating(w, 'default').length &&
    !w.editing.sources.some((s) => s.startsWith(type.toLowerCase()))
      ? 1
      : 0,
  run: async (j) => {
    const { page, leader, rng, world, bucket } = j;
    const id = `${type.toLowerCase()}-${world.made++}`;
    await goto(page, leader, '#/build/sources');
    await page.getByRole('button', { name: '+ Add source' }).click();
    await page.getByRole('button', { name: /^Pull, one worker/ }).click();
    await page.getByRole('button', { name: type, exact: true }).click();
    const form = page.getByRole('dialog', { name: new RegExp(`new ${type} source`) });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    if (type === 'Delta') {
      await form.getByRole('textbox', { name: /^location/ }).fill(DELTA_LOCATION);
    } else {
      await form.getByRole('textbox', { name: /^catalog/ }).fill(`${bucket.url}/catalog`);
      await form.getByRole('textbox', { name: /^namespace/ }).fill('shop');
      await form.getByRole('textbox', { name: /^table/ }).fill('orders');
    }
    const start = rng.pick(['earliest', 'latest']);
    await form.getByRole('combobox', { name: /^start at/ }).selectOption(start);
    await form.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await form.getByRole('textbox', { name: /endpoint/ }).fill(bucket.url);
    await form.getByRole('textbox', { name: /region/ }).fill('us-east-1');

    await deployReached(j);
    await form.getByRole('button', { name: 'Read columns' }).click();
    await expect(form.getByText(/^3 rows from \S+ in /)).toBeVisible({ timeout: 60_000 });
    await expect(form.getByRole('cell', { name: 'c1@example.com' })).toBeVisible();

    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, unsaved(page));
    world.editing.sources.push(id);
    await editingIsSaved(j);
    const saved = await savedOn(j, 'sources', id);
    expect(saved.fields, `${id} declares the table's columns`).toEqual(ORDERS_FIELDS);
    return `add ${type} source ${id} from the ${start}, its columns read from the table`;
  },
});

/** Fills the add-destination dialog, opened at its type catalog, as an Elasticsearch destination at the sink,
 * and presses Add. */
async function addElasticsearch(j: Journey, id: string, index: string, autoCreate = false) {
  j.world.indexes.set(id, index);
  const { page, sink } = j;
  await page.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  const form = page.getByRole('dialog', { name: /new Elasticsearch destination/ });
  await form.getByRole('textbox', { name: 'id', exact: true }).fill(id);
  await form.getByRole('textbox', { name: 'url' }).fill(sink.url);
  await form.getByRole('textbox', { name: 'default index' }).fill(index);
  if (autoCreate) {
    await form.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await form.getByRole('switch', { name: 'auto-create' }).click();
  }
  await form.getByRole('button', { name: 'Add', exact: true }).click();
  return form;
}

/** The destinations any pipeline can write to. One that creates data streams, a `ds-`, refuses the save of a route whose
 * pipeline gives no `@timestamp`. */
const takingAny = (w: World) => w.editing.destinations.filter((d) => !d.startsWith('ds-'));

/** Whether `source` reads declared fields, so its records have no `_raw`. */
const declares = (source: string) => /^(avro|delta|iceberg)-/.test(source);

/** The pipelines that compile for `source`. A pipeline with a Parser of `_raw` needs a source with a `_raw` field, and
 * the leader refuses the save of a route from one without. */
const pipelinesFor = (w: World, source: string) =>
  w.editing.pipelines.filter((p) => !(declares(source) && w.editing.parses.includes(p)));

/** The sources a new route can take, each with a pipeline that compiles for it. */
const routable = (w: World) => w.editing.sources.filter((s) => pipelinesFor(w, s).length);

/** Adds a route on the Routes page and picks its source and pipeline. A source's routes share one card, the new
 * route last on it; the card, which is a line while it holds one route to one destination. */
async function startRoute(j: Journey, source: string, pipeline: string) {
  const { page, leader } = j;
  await goto(page, leader, '#/build/routes');
  await routeFrom(page, source);
  const card = page.locator(`.flow[data-source="${source}"]`);
  await pick(card.getByRole('combobox', { name: 'pipeline' }).last(), { label: pipeline });
  return card;
}

/** Wires the newest route on `card` to the destination `to`, or opens the form for a new one when `to` is null. A new
 * route starts with no destination. On a card of one route, the + beside "destination" lists the destinations not
 * on the card. On a card of several routes, the new route's socket lists the destinations on the card, and "another
 * destination" the rest. */
async function sendTo(j: Journey, card: Locator, to: string | null) {
  const menu = j.page.locator('.menu');
  const named = (d: string) =>
    menu
      .getByRole('button')
      .filter({ has: j.page.locator('.mono', { hasText: new RegExp(`^${d}$`) }) });
  if (await card.evaluate((el) => el.classList.contains('line'))) {
    await card.getByRole('button', { name: 'add a destination' }).click();
  } else {
    await card
      .locator('.pipe')
      .last()
      .getByRole('button', { name: /drag to a destination/ })
      .click();
    const another = menu.getByRole('button', { name: /another destination/ });
    await expect(another).toBeVisible();
    if (to && (await named(to).count())) {
      // Ticking a destination there leaves the menu open, over what comes next.
      await named(to).click();
      await j.page.keyboard.press('Escape');
      return expect(menu).toBeHidden();
    }
    await another.click();
  }
  await (to ? named(to) : menu.getByRole('button', { name: /New destination/ })).click();
}

const addDestination: Move = {
  name: 'add-destination',
  leadsTo: ['add-route'],
  weight: (w) =>
    !w.password || w.editing.destinations.length >= 2 ? 0 : w.editing.destinations.length ? 1 : 3,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `dst-${world.made++}`;
    const index = rng.pick(['metrics', 'fleet', `smeltr-${id}`]);
    await goto(page, leader, '#/build/destinations');
    await page.getByRole('button', { name: '+ Add destination' }).click();
    await addElasticsearch(j, id, index);
    await save(j, unsaved(page));
    world.editing.destinations.push(id);
    await editingIsSaved(j);
    await savedWith(j, 'destinations', id, { url: j.sink.url, defaultIndex: index });
    return `add destination ${id}, index ${index}`;
  },
};

/** Duplicates a destination from its row's menu: the dialog opens on its fields, filled in as the original's, and the
 * copy the leader saves is the original under the new id. The copy keeps the original's prefix, which the moves that
 * pick a destination by kind go by. */
const duplicateDestination: Move = {
  name: 'duplicate-destination',
  weight: (w) =>
    w.password && w.editing.destinations.length && w.editing.destinations.length < 4 ? 1 : 0,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const original = rng.pick(world.editing.destinations);
    const id = `${original.split('-')[0]}-${world.made++}`;
    await goto(page, leader, '#/build/destinations');
    await page.getByRole('button', { name: `More actions for ${original}`, exact: true }).click();
    await page.getByRole('button', { name: 'Duplicate', exact: true }).click();
    const form = page.getByRole('dialog', { name: /^new .* destination$/ });
    const idField = form.getByRole('textbox', { name: 'id', exact: true });
    await expect(idField).toHaveValue(`${original}-2`);
    await idField.fill(id);
    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, unsaved(page));
    world.editing.destinations.push(id);
    const index = world.indexes.get(original);
    if (index !== undefined) world.indexes.set(id, index);
    await editingIsSaved(j);
    const on = encodeURIComponent(world.branch!);
    const res = await (await j.truth()).get(`/api/areas/shared?branch=${on}`);
    const byId = (d: string) => res.config.destinations.find((x: { id: string }) => x.id === d);
    expect(byId(id), `${id} is ${original} under a new id`).toEqual({ ...byId(original), id });
    return `duplicate destination ${original} as ${id}`;
  },
};

/** Moves `name`, a `part` on the page at `at`, from `shared` into `default` from its row's menu, and back from
 * `default`'s page, ticking what `tick` matches. Each way is one commit, and each way `holds` answers `held` for the area
 * it went to and `none` for the other. */
async function thereAndBack(
  j: Journey,
  { at, part, name, tick }: { at: string; part: string; name: string; tick?: RegExp },
  holds: (area: string) => Promise<unknown>,
  held: unknown,
  none: unknown,
) {
  const { page, leader } = j;
  const move = async (from: string, to: string) => {
    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Move to…' }).click();
    // On main, the preview the dialog opens with asks for the branch the move will be written on.
    await nameBranch(j);
    const dialog = page.getByRole('dialog', { name: `move ${part} ${name}` });
    await dialog.getByRole('combobox', { name: 'move to' }).selectOption(to);
    // The leader lists the rows in one answer, and the asked object's own tick is among them.
    await expect(dialog.getByRole('checkbox').first()).toBeVisible();
    if (tick)
      for (const t of await dialog.getByRole('checkbox', { name: tick }).all()) await t.check();
    const go = dialog.getByRole('button', { name: 'Move', exact: true });
    await expect(go).toBeEnabled();
    await saveBy(j, go, () => expect(dialog).toBeHidden());
    // A group's page lists what `shared` declares too, so only `shared`'s own page loses the row.
    if (to !== 'shared')
      await expect(
        page.getByRole('button', { name: `More actions for ${name}`, exact: true }),
      ).toHaveCount(0);
    expect(await holds(to), `${name} moved to ${to}`).toEqual(held);
    expect(await holds(from), `${from} keeps none of it`).toEqual(none);
    await editingIsSaved(j);
  };
  const saved = j.world.branchSaved;
  await goto(page, leader, at);
  await move('shared', 'default');
  await switchScope(page, 'shared', 'default');
  await move('default', 'shared');
  await switchScope(page, 'default', 'shared');
  // There and back, the branch holds what it held before: nothing to deploy if that was nothing.
  j.world.branchSaved = saved;
}

/** Moves a source `shared` declares to `default` and back. Into `default`, the routes starting at it are ticked
 * already: `shared` keeps nothing that reads `default`'s. Back, they would stay, since `default` reads what `shared`
 * holds, so they are ticked to go too. */
const moveSource: Move = {
  name: 'move-source',
  weight: (w) => (w.password && w.editing.sources.length ? 1 : 0),
  run: async (j) => {
    const { rng, world } = j;
    const config = (area: string) => areaConfig(j, area);
    const startingAt = (c: { routes: { id: string; source: string }[] }, source: string) =>
      c.routes
        .filter((r) => r.source === source)
        .map((r) => r.id)
        .sort();
    const shared = await config('shared');
    const declared = world.editing.sources.filter((s) =>
      shared.sources.some((x: { id: string }) => x.id === s),
    );
    if (!declared.length) return { nothing: 'no source in shared to move' };
    const source = rng.pick(declared);
    const routes = startingAt(shared, source);
    const holds = async (area: string) => {
      const c = await config(area);
      return {
        source: c.sources.some((x: { id: string }) => x.id === source),
        routes: startingAt(c, source),
      };
    };
    const at = { at: '#/build/sources', part: 'source', name: source, tick: /^Move Route / };
    await thereAndBack(j, at, holds, { source: true, routes }, { source: false, routes: [] });
    return `move source ${source} with ${routes.length} routes to default and back`;
  },
};

/** Moves a destination `shared` declares, and no route delivers to, to `default` and back, taking no route along. */
const moveDestination: Move = {
  name: 'move-destination',
  weight: (w) => (w.password && w.editing.destinations.length ? 1 : 0),
  run: async (j) => {
    const { rng, world } = j;
    const config = (area: string) => areaConfig(j, area);
    const shared = await config('shared');
    const delivered = new Set<string>();
    for (const area of ['shared', 'default', ...world.editing.groups])
      for (const r of (await config(area)).routes as { deliver?: { to: string[] }[] }[])
        for (const rule of r.deliver ?? []) for (const to of rule.to) delivered.add(to);
    const free = world.editing.destinations.filter(
      (d) => !delivered.has(d) && shared.destinations.some((x: { id: string }) => x.id === d),
    );
    if (!free.length) return { nothing: 'no destination in shared that no route delivers to' };
    const destination = rng.pick(free);
    const routes = async () =>
      [(await config('shared')).routes, (await config('default')).routes].map(
        (rs: { id: string }[]) => rs.map((r) => r.id).sort(),
      );
    const before = await routes();
    const holds = async (area: string) =>
      (await config(area)).destinations.some((x: { id: string }) => x.id === destination);
    const at = { at: '#/build/destinations', part: 'destination', name: destination };
    await thereAndBack(j, at, holds, true, false);
    expect(await routes(), 'no route moves with a destination').toEqual(before);
    return `move destination ${destination} to default and back`;
  },
};

const addPipeline: Move = {
  name: 'add-pipeline',
  leadsTo: ['add-route', 'add-route-to-new-destination', 'add-step'],
  weight: (w) =>
    !w.password || w.editing.pipelines.length >= 2 ? 0 : w.editing.pipelines.length ? 1 : 3,
  run: async (j) => {
    const { page, leader, world } = j;
    const name = `pipe ${world.made++}`;
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: '+ Add pipeline' }).click();
    await page.getByLabel('pipeline name').fill(name);
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    world.editing.pipelines.push(name);
    await editingIsSaved(j);
    return `add pipeline "${name}"`;
  },
};

const exportPipeline: Move = {
  name: 'export-pipeline',
  weight: (w) => (w.password && w.editing.pipelines.length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick(world.editing.pipelines);
    const routes = rng.chance(2);
    // A fresh browser edits `shared/`, where the moves add their pipelines.
    const on = world.branch === null ? '' : `?branch=${encodeURIComponent(world.branch)}`;
    const res = await (await j.truth()).get(`/api/areas/shared${on}`);
    const id = (res.config.pipelines as { id: string; name: string }[]).find(
      (p) => p.name === name,
    )!.id;
    await goto(page, leader, '#/build/pipelines');
    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Export', exact: true }).click();
    const dialog = page.getByRole('dialog', { name: `export ${name}` });
    if (routes)
      await dialog
        .getByRole('switch', { name: 'Include routes, sources and destinations' })
        .check();
    await expect(dialog.getByRole('row', { name: new RegExp(`^Pipeline ${name} `) })).toBeVisible();
    const href = await dialog.getByRole('link', { name: 'Download' }).getAttribute('href');
    const zip = await (await page.request.get(new URL(href!, leader.url).toString())).body();
    expect(zip.subarray(0, 2).toString()).toBe('PK');
    // A zip names each file in the clear, so its names can be found in the bytes.
    expect(zip.includes(`pipelines/${id}.json`)).toBe(true);
    await dialog.getByRole('button', { name: 'Cancel' }).click();
    return `export "${name}"${routes ? ' with its routes' : ''}`;
  },
};

const importPipeline: Move = {
  name: 'import-pipeline',
  // On a branch: an import on `main` would ask for one, and one that changes nothing would not start it.
  weight: (w) => (w.password && w.branch !== null && w.editing.pipelines.length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick(world.editing.pipelines);
    const on = `?branch=${encodeURIComponent(world.branch!)}`;
    const res = await (await j.truth()).get(`/api/areas/shared${on}`);
    const id = (res.config.pipelines as { id: string; name: string }[]).find(
      (p) => p.name === name,
    )!.id;
    const zip = await page.request.get(
      `${leader.url}/api/areas/shared/pipelines/${id}/export${on}`,
    );
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('button', { name: 'Import' }).click();
    const dialog = page.getByRole('dialog', { name: /import pipeline/ });
    await dialog.getByLabel('Import into').selectOption('Shared');
    await dialog.getByLabel('Export file').setInputFiles({
      name: `${id}.zip`,
      mimeType: 'application/zip',
      buffer: await zip.body(),
    });
    // Exported from this branch, every object is the one already here, so the import writes nothing.
    await expect(dialog.getByRole('row', { name: new RegExp(`^Pipeline ${name} `) })).toContainText(
      'Same as here',
    );
    await dialog.getByRole('button', { name: 'Import' }).click();
    await expect(dialog).toBeHidden();
    await editingIsSaved(j);
    return `import "${name}" back, every object the same as here`;
  },
};

const addRoute: Move = {
  name: 'add-route',
  leadsTo: ['open-change', 'blast-radius'],
  weight: (w) =>
    !routable(w).length || w.editing.routes.length >= 3 ? 0 : w.editing.routes.length ? 1 : 4,
  run: async (j) => {
    const { page, rng, world } = j;
    const source = rng.pick(routable(world));
    const pipeline = rng.pick(pipelinesFor(world, source));
    const card = await startRoute(j, source, pipeline);
    const to = takingAny(world).length ? rng.pick(takingAny(world)) : null;
    if (to) await sendTo(j, card, to);
    await save(j, unsaved(page));
    world.editing.routes.push({ source, pipeline, to });
    await editingIsSaved(j);
    return `add route from ${source} through "${pipeline}" to ${to ?? 'nothing'}`;
  },
};

const addRouteToNewDestination: Move = {
  name: 'add-route-to-new-destination',
  leadsTo: ['open-change'],
  weight: (w) =>
    !w.password ||
    !routable(w).length ||
    w.editing.routes.length >= 3 ||
    w.editing.destinations.length >= 2
      ? 0
      : 1,
  run: async (j) => {
    const { page, rng, world } = j;
    const source = rng.pick(routable(world));
    const pipeline = rng.pick(pipelinesFor(world, source));
    const id = `dst-${world.made++}`;
    const card = await startRoute(j, source, pipeline);
    // The destination is made from the card, and saved on Add.
    await sendTo(j, card, null);
    const form = await addElasticsearch(j, id, 'metrics');
    await nameBranch(j);
    await expect(form).toBeHidden();
    // Made, it is on the card.
    await expect(pill(card, id)).toBeVisible();
    world.editing.destinations.push(id);
    await save(j, unsaved(page));
    world.editing.routes.push({ source, pipeline, to: id });
    await editingIsSaved(j);
    return `add route from ${source} through "${pipeline}" to a new destination ${id}`;
  },
};

/** The routes whose pipeline does not compile for their source, each a source and a pipeline. */
const unroutable = (w: World) =>
  w.editing.sources.flatMap((s) =>
    w.editing.pipelines.filter((p) => !pipelinesFor(w, s).includes(p)).map((p) => [s, p]),
  );

const brokenRoute: Move = {
  name: 'broken-route',
  // Put right through a pipeline that compiles for the same source, so the card keeps one more route.
  weight: (w) =>
    w.editing.routes.length < 3 && unroutable(w).some(([s]) => pipelinesFor(w, s).length) ? 1 : 0,
  run: async (j) => {
    const { page, rng, world } = j;
    const [source, pipeline] = rng.pick(
      unroutable(world).filter(([s]) => pipelinesFor(world, s).length),
    );
    const card = await startRoute(j, source, pipeline);
    // The save lands, and the leader says what it broke.
    await save(j, unsaved(page));
    await expect(page.getByRole('alert').filter({ hasText: '_raw is not a field' })).toBeVisible();
    const fix = rng.pick(pipelinesFor(world, source));
    await pick(card.getByRole('combobox', { name: 'pipeline' }).last(), { label: fix });
    await save(j, unsaved(page));
    world.editing.routes.push({ source, pipeline: fix, to: null });
    await editingIsSaved(j);
    return `a route from ${source} through "${pipeline}" lands, says why, and is put right through "${fix}"`;
  },
};

const blastRadius: Move = {
  name: 'blast-radius',
  weight: (w) => (w.editing.routes.some((r) => r.to !== null) ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const route = rng.pick(world.editing.routes.filter((r) => r.to !== null));
    const to = route.to!;
    await goto(page, leader, `#/build/sources/${encodeURIComponent(route.source)}`);
    await openSettings(page, route.source);
    const row = page.locator(`[id="route-card-${encodeURIComponent(route.source)}"]`);
    await row.getByRole('button', { name: /Connections/ }).click();
    const link = row.getByRole('link', { name: to, exact: true });
    await expect(link).toBeVisible();
    // The leader answers the same, in the scope that declares the source.
    const api = await j.truth();
    const on = encodeURIComponent(world.branch ?? 'main');
    const reached: string[] = [];
    for (const scope of ['shared', 'default']) {
      const source = encodeURIComponent(route.source);
      const res = await api.get(`/api/areas/${scope}/sources/${source}/connections?branch=${on}`);
      reached.push(...res.downstream.map((o: { id: string }) => o.id));
    }
    expect(reached).toContain(to);
    await link.click();
    await expect(page).toHaveURL(new RegExp(`#/build/destinations/${encodeURIComponent(to)}$`));
    return `see that ${route.source} reaches ${to}`;
  },
};

const openChange: Move = {
  name: 'open-change',
  leadsTo: ['comment', 'deploy', 'close-change', 'bring-current'],
  weight: (w) => (w.branchSaved && w.change === null ? 3 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    const title = `Change ${world.made++}`;
    await goto(page, leader, '#/build');
    await page.getByRole('button', { name: 'Open for review' }).click();
    await page.getByLabel('Title').fill(title);
    await page.getByRole('button', { name: 'Open for review' }).click();
    await expect(page.getByRole('heading', { name: title })).toBeVisible();
    world.change = title;
    const branches: { name: string }[] = (await (await j.truth()).get('/api/branches')).branches;
    expect(JSON.stringify(branches.find((b) => b.name === world.branch))).toContain(title);
    return `open "${title}" for review`;
  },
};

const comment: Move = {
  name: 'comment',
  weight: (w) => (w.change && !w.closed ? 1 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    const text = `Looked at ${world.change}, note ${world.made++}.`;
    await goto(page, leader, `#/changes/review/${world.branch}`);
    await page.getByRole('textbox', { name: 'Comment', exact: true }).fill(text);
    await page.getByRole('button', { name: 'Submit' }).click();
    await expect(page.getByText(text)).toBeVisible();
    await page.reload();
    await expect(page.getByText(text)).toBeVisible();
    const timeline = await (await j.truth()).get(`/api/branches/${world.branch}/timeline`);
    expect(JSON.stringify(timeline)).toContain(text);
    return `comment on "${world.change}"`;
  },
};

type History = { deployed?: string; held?: object; commits: { commit: string; subject: string }[] };

const deploy: Move = {
  name: 'deploy',
  leadsTo: [
    'rows-arrive',
    'roll-back',
    'enroll-in-group',
    'capture',
    'bring-current',
    'declare-from-production',
    // A source deployed without a route is a stream no route takes.
    'route-stream',
  ],
  weight: (w) => (w.change && !w.closed ? 3 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    const title = world.change!;
    await goto(page, leader, `#/changes/review/${world.branch}`);
    // Held by a rollback, an approval merges and deploys nothing, and says so.
    const verb = world.held ? 'Approve' : 'Approve & deploy';
    await page.getByRole('button', { name: verb, exact: true }).click();
    await page
      .getByRole('dialog', { name: verb.toLowerCase(), exact: true })
      .getByRole('button', { name: verb, exact: true })
      .click();
    // The deploy itself, then the reload it ends with, can outlast the default wait on a busy machine.
    await expect(page).not.toHaveURL(/#\/changes\/review/, { timeout: 30_000 });
    const api = await j.truth();
    const history: History = await api.get('/api/main/history');
    expect(history.commits[0].subject).toBe(title);
    world.deploys.push({ subject: title, config: copy(world.editing) });
    // A rollback's hold outlives an approval: main moves, and the fleet stays where it was held.
    if (world.held) expect(history.deployed).not.toBe(history.commits[0].commit);
    else {
      expect(history.deployed).toBe(history.commits[0].commit);
      world.running = world.deploys.length - 1;
    }
    const branches: { name: string }[] = (await api.get('/api/branches')).branches;
    expect(branches.map((b) => b.name)).not.toContain(world.branch);
    world.branch = null;
    world.branchSaved = false;
    world.change = null;
    await expect(page.getByRole('button', { name: /^Branch: / })).toHaveAccessibleName(
      /^Branch: main\b/,
    );
    return `approve and deploy "${title}"`;
  },
};

/** Whether the map, which draws the branch's routes, draws `source`. */
const mapped = (w: World, source: string) => w.editing.routes.some((r) => r.source === source);

/** Whether the rows of `source` keep moving. Every route takes them, so a route to nothing, or to a destination that may
 * take none, can stop the source. Each Elasticsearch destination the moves add takes them. */
const moving = (w: World, source: string) =>
  w.deploys[w.running].config.routes.every(
    (r) => r.source !== source || /^(dst|ds)-/.test(r.to ?? ''),
  );

/** The routes the fleet runs that carry rows to the sink, from a source the map draws: from a metrics source, which
 * makes rows of its own, unlike a receiver nothing sends to. */
const flowing = (w: World) =>
  w.deploys[w.running].config.routes.filter(
    (r) => r.source.startsWith('src-') && mapped(w, r.source) && moving(w, r.source),
  );

const rowsArrive: Move = {
  name: 'rows-arrive',
  weight: (w) => (flowing(w).length && heartbeating(w, 'default').length ? 6 : 0),
  run: async (j) => {
    const { page, leader, sink, world } = j;
    const route = flowing(world)[0];
    // The destination's own index takes the rows, since no move's pipeline names another.
    const index = route.to === null ? undefined : world.indexes.get(route.to);
    if (index === undefined) throw new Error(`no Elasticsearch destination ${route.to} was added`);
    const before = sink.byIndex.get(index) ?? 0;
    await goto(page, leader, '#/map');
    const band = page.getByRole('region', { name: 'default', exact: true });
    await expect(band.getByRole('link', { name: new RegExp(`^${route.source} `) })).toContainText(
      MOVING,
      {
        timeout: 60_000,
      },
    );
    await expect
      .poll(() => sink.byIndex.get(index) ?? 0, { timeout: 60_000 })
      .toBeGreaterThan(before);
    if (route.to!.startsWith('ds-'))
      expect(
        [...sink.created.keys()].filter((path) => path.endsWith(index)).sort(),
        'the data stream was created from its templates',
      ).toEqual([
        `_component_template/smeltr-${index}`,
        `_data_stream/${index}`,
        `_index_template/smeltr-${index}`,
      ]);
    return `rows flow from ${route.source} to ${route.to}, index ${index}`;
  },
};

/** The metrics sources the fleet runs on a route, which the map draws. */
const routed = (w: World) => [
  ...new Set(
    w.deploys[w.running].config.routes
      .map((r) => r.source)
      .filter((s) => s.startsWith('src-') && mapped(w, s)),
  ),
];

/** Picks, on a routed source's panel, the preset it is judged against its normal at, or the one its senders are. */
const pickPreset: Move = {
  name: 'pick-preset',
  weight: (w) => (routed(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const source = rng.pick(routed(world));
    const senders = rng.below(2) === 1;
    const preset = rng.pick(['fast', 'sensitive', 'balanced', 'quiet', 'off'] as const);
    const name = preset[0].toUpperCase() + preset.slice(1);
    // The journey's sources run in `default`, so that is where the map marks them.
    const card = page.locator(`a.node[title="${source}"][href*="group=default"]`);
    const panel = page.getByRole('complementary', { name: source, exact: true });
    const tab = panel.getByRole('link', { name: senders ? 'Senders' : 'History' });
    await goto(page, leader, '#/map');
    await expect(async () => {
      // A card drawn once rows arrive comes with a new layout.
      await page.reload();
      await card.click({ timeout: 2_000 });
      await expect(tab).toBeVisible({ timeout: 2_000 });
    }).toPass({ timeout: 60_000 });
    await tab.click();
    const picker = panel.getByRole('group', {
      name: senders ? "Senders' preset" : 'Preset',
      exact: true,
    });
    const button = picker.getByRole('button', { name, exact: true });
    // A pick asks first, unless it is the preset already in force.
    const already = (await button.getAttribute('aria-pressed')) === 'true';
    await button.click();
    if (!already)
      await page
        .getByRole('dialog')
        .getByRole('button', { name: `Change to ${name}` })
        .click();
    await expect(picker.getByRole('button', { name, exact: true })).toHaveAttribute(
      'aria-pressed',
      'true',
    );
    const at = `/api/areas/default/sources/${encodeURIComponent(source)}`;
    const read = await (await j.truth()).get(senders ? `${at}/senders` : `${at}/past`);
    expect(read.preset, `${source}'s ${senders ? "senders' " : ''}preset`).toBe(preset);
    return `judge ${source}${senders ? "'s senders" : ''} at ${name}`;
  },
};

const rollBack: Move = {
  name: 'roll-back',
  leadsTo: ['release'],
  weight: (w) => (!w.held && w.running > 0 ? 2 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const to = rng.below(world.running);
    const subject = world.deploys[to].subject;
    await goto(page, leader, '#/changes/history');
    await historyRow(page, subject).getByRole('button', { name: 'Roll back to here' }).click();
    await page
      .getByRole('dialog', { name: 'deploy' })
      .getByRole('button', { name: 'Deploy' })
      .click();
    await expect(page).toHaveURL(/#\/status\?deploying=/);
    const api = await j.truth();
    const history: History = await api.get('/api/main/history');
    expect(history.held).toBeDefined();
    expect(history.commits.find((c) => c.commit === history.deployed)?.subject).toBe(subject);
    // Until a worker has taken the rollback, it still reports the commit a release returns to, and a capture after
    // the release would take that report for the release's own. One that will not run it says why. A worker whose
    // destination is stalled can take its whole graceful stop, then the hard stop, to let go of the old commit; the
    // wait outlasts both.
    type Row = {
      workerId: string;
      commit: string;
      supervising?: { desiredCommit?: string; failure?: string };
    };
    await expect
      .poll(
        async () => {
          const rows = await threads<Row>(api);
          return heartbeating(world).every((w) =>
            rows.some(
              (t) =>
                t.workerId === w &&
                (t.commit === history.deployed ||
                  (t.supervising?.desiredCommit === history.deployed && !!t.supervising?.failure)),
            ),
          );
        },
        { timeout: 150_000 },
      )
      .toBe(true);
    world.held = true;
    world.running = to;
    return `roll back to "${subject}"`;
  },
};

const release: Move = {
  name: 'release',
  weight: (w) => (w.held ? 2 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    await goto(page, leader, '#/changes/history');
    await page.getByRole('button', { name: 'Release' }).click();
    await page
      .getByRole('dialog', { name: 'release' })
      .getByRole('button', { name: 'Release' })
      .click();
    await expect(page).toHaveURL(/#\/status\?deploying=/);
    const history: History = await (await j.truth()).get('/api/main/history');
    expect(history.held).toBeUndefined();
    expect(history.deployed).toBe(history.commits[0].commit);
    world.held = false;
    world.running = world.deploys.length - 1;
    return 'release the hold';
  },
};

type Secret = { name: string; versions: { format?: string }[] };

const addSecret: Move = {
  name: 'add-secret',
  leadsTo: ['rotate-secret'],
  weight: (w) => (w.password && w.secrets.size < 2 ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const name = `secret-${world.made++}`;
    const value = `value-${rng.below(1_000_000_000)}`;
    await openAdmin(page, 'Secrets');
    await page.getByRole('button', { name: '+ Add secret' }).click();
    const add = page.getByRole('dialog', { name: 'new secret' });
    await add.getByRole('textbox', { name: /^Name\b/ }).fill(name);
    await add.getByLabel('value', { exact: true }).fill(value);
    await add.getByRole('button', { name: 'Add' }).click();
    const row = page
      .getByRole('row')
      .filter({ has: page.getByRole('cell', { name, exact: true }) });
    await expect(row.getByRole('cell', { name: 'v1', exact: true })).toBeVisible();
    world.secrets.set(name, 1);
    const secrets: Secret[] = await (await j.truth()).get('/api/secrets').then((a) => a.secrets);
    expect(secrets.find((s) => s.name === name)?.versions).toHaveLength(1);
    expect(JSON.stringify(secrets)).not.toContain(value);
    expect(await page.content()).not.toContain(value);
    return `add secret ${name}`;
  },
};

/** Makes a secret from the field that needs it, an Elasticsearch destination's API key, and finds it picked there.
 * The destination is then cancelled: nothing the moves deploy names a secret (`rotate-secret`). */
const secretFromField: Move = {
  name: 'secret-from-field',
  leadsTo: ['rotate-secret'],
  weight: (w) => (w.password && w.secrets.size < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = `secret-${world.made++}`;
    const value = `value-${rng.below(1_000_000_000)}`;
    await goto(page, leader, '#/build/destinations');
    await page.getByRole('button', { name: '+ Add destination' }).click();
    await page.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new Elasticsearch destination/ });
    await form.getByRole('combobox', { name: /^credential/ }).selectOption('apiKey');
    const key = form.getByRole('combobox', { name: 'API key source' });
    await pick(key, { label: '+ New secret\u2026' });
    const add = page.getByRole('dialog', { name: 'new secret' });
    await add.getByRole('textbox', { name: /^Name\b/ }).fill(name);
    await add.getByLabel('value', { exact: true }).fill(value);
    await add.getByRole('button', { name: 'Add' }).click();
    await expect(add).toBeHidden();
    await expect(key).toHaveValue(name);
    await form.getByRole('button', { name: 'Cancel', exact: true }).click();
    await expect(form).toBeHidden();
    world.secrets.set(name, 1);
    const secrets: Secret[] = await (await j.truth()).get('/api/secrets').then((a) => a.secrets);
    expect(secrets.find((s) => s.name === name)?.versions.map((v) => v.format)).toEqual(['text']);
    expect(JSON.stringify(secrets)).not.toContain(value);
    return `add secret ${name} from an API key field`;
  },
};

const rotateSecret: Move = {
  name: 'rotate-secret',
  weight: (w) => (w.secrets.size ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const name = rng.pick([...world.secrets.keys()].sort());
    const version = world.secrets.get(name)! + 1;
    const value = `value-${rng.below(1_000_000_000)}`;
    await openAdmin(page, 'Secrets');
    const row = page
      .getByRole('row')
      .filter({ has: page.getByRole('cell', { name, exact: true }) });
    await row.getByRole('button', { name: 'New value' }).click();
    await page.getByLabel('the new value', { exact: true }).fill(value);
    await page.getByRole('button', { name: 'Store', exact: true }).click();
    // Nothing the moves deploy names a secret, so a new value points nothing anywhere: it needs no branch, and
    // the page says so.
    await expect(page.getByText('Stored. Nothing references it yet.')).toBeVisible();
    await expect(page.getByRole('dialog', { name: 'branch required' })).toHaveCount(0);
    await expect(row.getByRole('cell', { name: `v${version}`, exact: true })).toBeVisible();
    world.secrets.set(name, version);
    const secrets: Secret[] = await (await j.truth()).get('/api/secrets').then((a) => a.secrets);
    expect(secrets.find((s) => s.name === name)?.versions).toHaveLength(version);
    expect(JSON.stringify(secrets)).not.toContain(value);
    return `rotate ${name} to v${version}`;
  },
};

/** Where the journey's leader keeps its secrets encryption key: the default, under its own directory. */
const keyFile = (leader: Leader) =>
  path.join(leader.proc.dir, 'smeltr-leader-secrets', 'sealing.key');

/** The key file is lost, which is not something the GUI does; finding out and regenerating it is. Only while
 * nothing else is sealed: single sign-on and the agents would stop working until entered again, and no move
 * enters them again. */
const regenerateKey: Move = {
  name: 'regenerate-key',
  leadsTo: ['rotate-secret'],
  weight: (w) => (w.password && w.secrets.size ? 3 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    // The settings it encrypts, each entered again from the link beside it, so a later move finds them working.
    const settings = [
      ...(world.sso
        ? [
            {
              key: 'oidc.client_secret',
              label: 'Single sign-on client secret',
              field: 'client secret',
              value: CLIENT_SECRET,
            },
          ]
        : []),
      ...(world.agentsOn
        ? [
            {
              key: 'agents.api_key',
              label: 'AI agents API key',
              field: 'API key',
              value: MODEL_KEY,
            },
          ]
        : []),
    ];
    fs.rmSync(keyFile(leader));
    await openAdmin(page, 'Secrets');
    await expect(page.getByText(/^The key file is missing/)).toBeVisible();
    await page
      .getByRole('navigation', { name: 'Secrets' })
      .getByRole('link', { name: 'Encryption key', exact: true })
      .click();
    await page.getByRole('button', { name: 'Regenerate key' }).click();
    await page
      .getByRole('dialog', { name: 'regenerate the encryption key' })
      .getByRole('button', { name: 'Regenerate key' })
      .click();
    await expect(page.getByText('To enter again')).toBeVisible();
    for (const name of world.secrets.keys())
      await expect(page.getByText(name, { exact: true })).toBeVisible();
    expect(fs.existsSync(keyFile(leader))).toBe(true);
    const unopenable = async () => {
      const key: { state: string; unopenable: { name: string }[] } = await (
        await j.truth()
      ).get('/api/settings/encryption-key');
      expect(key.state).toBe('held');
      // While ordering is on, the leader orders the certificate again whether or not it is in force, so it may
      // be sealed or not.
      return key.unopenable
        .map((u) => u.name)
        .filter((name) => !(world.ordered && name === 'acme'))
        .sort();
    };
    // An ordered certificate is not entered again, and the leader's own certificate is renewed at once, so only
    // what an admin entered is left to enter again.
    await expect
      .poll(unopenable, { timeout: 30_000 })
      .toEqual(
        [
          ...world.secrets.keys(),
          ...world.certificates.keys(),
          ...settings.map((s) => s.key),
        ].sort(),
      );
    // Each certificate is entered again from its link, as it was uploaded.
    for (const [name, pki] of world.certificates) {
      await page
        .getByRole('listitem')
        .filter({ has: page.getByText(name, { exact: true }) })
        .getByRole('link', { name: 'Certificates' })
        .click();
      await expect(page).toHaveURL(/#\/admin\/certificates$/);
      await replaceCertificate(page, name, pki);
      await openAdmin(page, 'Secrets');
      await page
        .getByRole('navigation', { name: 'Secrets' })
        .getByRole('link', { name: 'Encryption key', exact: true })
        .click();
      await expect(page.getByText(name, { exact: true })).toHaveCount(0);
    }
    for (const setting of settings) {
      await page.getByRole('listitem').filter({ hasText: setting.label }).getByRole('link').click();
      // A value the key cannot open reads as none stored, so the page offers an empty input, not Replace.
      await page.getByRole('textbox', { name: setting.field, exact: true }).fill(setting.value);
      await page.getByRole('button', { name: 'Save', exact: true }).click();
      await expect(
        page.getByRole('button', { name: `replace the ${setting.field}` }),
      ).toBeVisible();
      await openAdmin(page, 'Secrets');
      await page
        .getByRole('navigation', { name: 'Secrets' })
        .getByRole('link', { name: 'Encryption key', exact: true })
        .click();
      await expect(page.getByText(setting.label, { exact: true })).toHaveCount(0);
    }
    expect(await unopenable()).toEqual([...world.secrets.keys()].sort());
    const again = [...world.certificates.keys(), ...settings.map((s) => s.label)];
    const entered = again.length ? `, ${again.join(' and ')} entered again` : '';
    return `regenerate the key, ${world.secrets.size} to enter again${entered}`;
  },
};

/** Adds a step to `pipeline` that sets `field` to `expr`, at the end or above a step the pipeline has, and returns
 * where. */
async function addEval(j: Journey, pipeline: string, field: string, expr: string) {
  const { page, leader, rng, world } = j;
  await goto(page, leader, '#/build/pipelines');
  await page.getByRole('link', { name: pipeline, exact: true }).click();
  const above = page.getByRole('button', { name: 'Insert step' });
  await expect(page.getByRole('button', { name: 'Add step' })).toBeVisible();
  const at = rng.below((await above.count()) + 1);
  const end = at === (await above.count());
  await (end ? page.getByRole('button', { name: 'Add step' }) : above.nth(at)).click();
  await page
    .getByRole('dialog', { name: 'add step' })
    .getByRole('button', { name: 'Eval', exact: true })
    .click();
  // The new step is the open one with nothing in it yet. Found by its id, because it stops being empty once filled.
  const id = await page
    .locator('.card.open')
    .filter({ has: page.locator('input[placeholder="target field"]:placeholder-shown') })
    .getAttribute('id');
  const step = page.locator(`[id="${id}"]`);
  await step.getByPlaceholder('target field').fill(field);
  await step.getByPlaceholder('expression').fill(expr);
  await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
  world.editing.steps.push(`${pipeline}:${field}`);
  await editingIsSaved(j);
  return end ? 'at the end' : `above step ${at + 1}`;
}

const addStep: Move = {
  name: 'add-step',
  weight: (w) => (w.editing.pipelines.length ? 1 : 0),
  run: async (j) => {
    const { rng, world } = j;
    const pipeline = rng.pick(world.editing.pipelines);
    const field = `journey_${world.made++}`;
    const where = await addEval(j, pipeline, field, `"${field}"`);
    return `add a step to "${pipeline}" ${where} that sets ${field}`;
  },
};

/** The metrics sources with no route yet, so that a new one takes the source's rows. */
const unrouted = (w: World) =>
  w.editing.sources.filter(
    (s) => s.startsWith('src-') && !w.editing.routes.some((r) => r.source === s),
  );

const createDataStream: Move = {
  name: 'create-data-stream',
  leadsTo: ['open-change'],
  weight: (w) =>
    !w.password || !unrouted(w).length || w.editing.destinations.some((d) => d.startsWith('ds-'))
      ? 0
      : 1,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const source = rng.pick(unrouted(world));
    await addPipeline.run(j);
    const pipeline = world.editing.pipelines.at(-1)!;
    await addEval(j, pipeline, '["@timestamp"]', 'now()');
    const id = `ds-${world.made++}`;
    const index = `stream-${id}`;
    await goto(page, leader, '#/build/destinations');
    await page.getByRole('button', { name: '+ Add destination' }).click();
    await addElasticsearch(j, id, index, true);
    await save(j, unsaved(page));
    world.editing.destinations.push(id);
    await savedWith(j, 'destinations', id, { defaultIndex: index, autoCreate: true });
    const card = await startRoute(j, source, pipeline);
    await sendTo(j, card, id);
    await save(j, unsaved(page));
    world.editing.routes.push({ source, pipeline, to: id });
    await editingIsSaved(j);
    return `send ${source} through "${pipeline}" to ${id}, which creates data stream ${index}`;
  },
};

/** The pipelines made from a capture that the fleet runs, which nothing has deleted since: each a JSON Parser production has read. */
const parsedInProduction = (w: World) =>
  w.deploys[w.running].config.routes
    .map((r) => r.pipeline)
    .filter((p) => p.endsWith('-parse') && w.editing.pipelines.includes(p));

/** The card of the Parser a capture's pipeline starts with (`src/leader/onboard.rs`). fix-schema-type adds others. */
const CAPTURE_PARSER = '#step-parse';

const declareFromProduction: Move = {
  name: 'declare-from-production',
  weight: (w) => (heartbeating(w, 'default').length && parsedInProduction(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const pipeline = rng.pick(parsedInProduction(world));
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    // The editor opens on the steps it opened last, so the Parser may be open already.
    const step = page.locator(CAPTURE_PARSER);
    const parser = step.getByRole('button', { name: /^Parser .*as JSON/ });
    // At its start: on a narrow page the step's controls, arriving on hover, cover the head's middle.
    if ((await parser.getAttribute('aria-expanded')) !== 'true')
      await parser.click({ position: { x: 8, y: 8 } });
    const suggested = step.getByRole('group', { name: 'Suggested fields' });
    // Shown once a worker's heartbeat has carried what the parser read to the leader. Suggesting again reads again.
    await expect(async () => {
      await step.getByRole('button', { name: 'Suggest fields' }).click();
      await expect(suggested).toContainText('production', { timeout: 2_000 });
    }).toPass({ timeout: 60_000 });
    const offered = suggested
      .getByRole('group')
      .filter({ has: page.getByRole('button', { name: 'Add', exact: true }) })
      .filter({ hasNotText: 'not in production' });
    const rows = await offered.count();
    if (rows === 0)
      return { nothing: `nothing production read of "${pipeline}" is left to declare` };
    const row = offered.nth(rng.below(rows));
    const field = await row.getByRole('textbox').inputValue();
    const type = await row.getByRole('combobox').inputValue();
    await row.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    await editingIsSaved(j);
    const truth = await j.truth();
    const declared: { name: string; type: unknown }[] = [];
    for (const scope of ['shared', 'default']) {
      const res = await truth.get(
        `/api/areas/${scope}?branch=${encodeURIComponent(world.branch!)}`,
      );
      for (const p of res.config.pipelines as {
        name: string;
        steps: { type: string; declared?: { name: string; type: unknown }[] }[];
      }[])
        if (p.name === pipeline)
          for (const step of p.steps) if (step.type === 'parser') declared.push(...step.declared!);
    }
    // The picker names an array `array of str`, which the file spells `{"type": "array", "of": "str"}`.
    const spelled = (t: unknown) =>
      typeof t === 'string' ? t : `array of ${(t as { of: string }).of}`;
    expect(
      spelled(declared.find((d) => d.name === field)?.type),
      `${field} is declared as shown`,
    ).toBe(type);
    return `declare ${field} as ${type} in "${pipeline}", from what production read`;
  },
};

/** The pipelines made from a capture, which nothing has deleted since: each a JSON Parser over `_raw`. */
const parsing = (w: World) => w.editing.pipelines.filter((p) => p.endsWith('-parse'));

const writeInto: Move = {
  name: 'write-into',
  weight: (w) => (parsing(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const pipeline = rng.pick(parsing(world));
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    // The step's head: once records show, each field's step glyph names the step too.
    const step = page.locator(CAPTURE_PARSER);
    const parser = step.getByRole('button', { name: /^Parser .*as JSON/ });
    if ((await parser.getAttribute('aria-expanded')) !== 'true')
      await parser.click({ position: { x: 8, y: 8 } });
    const box = step.getByRole('textbox', { name: 'write into' });
    // Advanced is open where it holds something set.
    if (!(await box.isVisible())) await step.getByRole('button', { name: /^Advanced/ }).click();
    // An object of its own, or the record again: never the one it writes into now, which leaves nothing to save.
    const into = (await box.inputValue()) !== '$' && rng.chance(4) ? '$' : `o${world.made++}`;
    await box.fill(into);
    await expect(parser).toContainText(into === '$' ? /as JSON( \(|\s*$)/ : `as JSON into ${into}`);
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    await editingIsSaved(j);
    const truth = await j.truth();
    const written: (string | undefined)[] = [];
    for (const scope of ['shared', 'default']) {
      const res = await truth.get(
        `/api/areas/${scope}?branch=${encodeURIComponent(world.branch!)}`,
      );
      for (const p of res.config.pipelines as {
        name: string;
        steps: { id: string; into: string }[];
      }[])
        if (p.name === pipeline) written.push(p.steps.find((s) => s.id === 'parse')?.into);
    }
    expect(written, `${pipeline} writes into ${into}`).toEqual([into]);
    return `parse "${pipeline}" into ${into === '$' ? 'the record' : into}`;
  },
};

const addReceiver: Move = {
  name: 'add-receiver',
  weight: (w) => (w.password && !receiving(w) && !grouping(w) ? 1 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    const id = `in-${world.made++}`;
    const port = await freePort();
    await goto(page, leader, '#/build/sources');
    await page.getByRole('button', { name: '+ Add source' }).click();
    await page.getByRole('button', { name: /^Push, all workers/ }).click();
    await page.getByRole('button', { name: 'Syslog receiver', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new Syslog receiver source/ });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    // The receiver is added, edited in its settings, and saved with those edits.
    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await openSettings(page, id);
    // A receiver admits only the networks it is given; a port of its own keeps it off the others'.
    await page
      .getByRole('spinbutton', { name: /^port\b/ })
      .last()
      .fill(String(port));
    await page
      .getByRole('textbox', { name: /^allow from\b/ })
      .last()
      .fill('127.0.0.0/8');
    await page.keyboard.press('Enter');
    await save(j, unsaved(page));
    world.editing.sources.push(id);
    await editingIsSaved(j);
    await savedWith(j, 'sources', id, { port, allowFrom: ['127.0.0.0/8'] });
    return `add syslog receiver ${id} on port ${port}`;
  },
};

/** The journey's receiver serves TLS under the leader's certificate, and admits a sender by its certificate's
 * fingerprint. The fingerprint is random, so after this move the receiver admits none of the journey's senders. */
const admitSenders: Move = {
  name: 'admit-senders',
  weight: (w) => (w.password && w.editing.sources.some((s) => s.startsWith('in-')) ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = world.editing.sources.find((s) => s.startsWith('in-'))!;
    const bytes = Array.from({ length: 32 }, () => rng.below(256).toString(16).padStart(2, '0'));
    const fingerprint = `sha-256:${bytes.join(':').toUpperCase()}`;
    await goto(page, leader, '#/build/sources');
    await openSettings(page, id);
    const tls = page.getByRole('button', { name: /^TLS\b/ }).last();
    if ((await tls.getAttribute('aria-expanded')) === 'false') await tls.click();
    await page
      .getByRole('combobox', { name: /^server certificate\b/ })
      .last()
      .selectOption('leader');
    await page
      .getByRole('textbox', { name: /^sender fingerprints\b/ })
      .last()
      .fill(fingerprint);
    await page.keyboard.press('Enter');
    await save(j, unsaved(page));
    await editingIsSaved(j);
    const saved = await savedOn(j, 'sources', id);
    expect(saved.certificate, `${id} serves the leader's certificate`).toBe('leader');
    expect(saved.senderFingerprints, `${id} admits ${fingerprint}`).toContain(fingerprint);
    return `${id} admits a sender by its fingerprint`;
  },
};

const addOtherDestination: Move = {
  name: 'add-other-destination',
  weight: (w) =>
    w.password && w.editing.destinations.filter((d) => d.startsWith('out-')).length < 2 ? 1 : 0,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `out-${world.made++}`;
    const kind = rng.pick(['HTTP', 'S3'] as const);
    await goto(page, leader, '#/build/destinations');
    await page.getByRole('button', { name: '+ Add destination' }).click();
    await page.getByRole('button', { name: kind, exact: true }).click();
    const form = page.getByRole('dialog', { name: new RegExp(`new ${kind} destination`) });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    const [field, value] =
      kind === 'HTTP' ? ['url', `http://127.0.0.1:9/${id}`] : ['bucket', `bucket-${id}`];
    await form.getByRole('textbox', { name: new RegExp(`^${field}`) }).fill(value);
    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await save(j, unsaved(page));
    world.editing.destinations.push(id);
    await editingIsSaved(j);
    await savedWith(j, 'destinations', id, { [field]: value });
    return `add ${kind} destination ${id}`;
  },
};

const addLookup: Move = {
  name: 'add-lookup',
  leadsTo: ['bring-current'],
  weight: (w) => (w.password && w.editing.lookups.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `table-${world.made++}`;
    const rows = 1 + rng.below(3);
    await goto(page, leader, '#/build/lookups');
    await page.getByRole('button', { name: '+ Add table' }).click();
    const dialog = page.getByRole('dialog');
    await dialog.getByRole('button', { name: 'Built by hand' }).click();
    await dialog.getByLabel('id').fill(id);
    await dialog.getByRole('button', { name: 'Add' }).click();
    await expect(dialog).toBeHidden();
    for (let r = 1; r <= rows; r++) {
      await page.getByRole('button', { name: '+ row' }).click();
      await page.getByLabel(`row ${r} key`).fill(`k${r}`);
      await page.getByLabel(`row ${r} value`).fill(`v${r}`);
    }
    await save(j, unsaved(page));
    world.editing.lookups.push(id);
    await editingIsSaved(j);
    await savedWith(j, 'lookupTables', id, {
      rows: Array.from({ length: rows }, (_, r) => [`k${r + 1}`, `v${r + 1}`]),
    });
    return `add lookup table ${id} of ${rows} row(s)`;
  },
};

const addGrokPattern: Move = {
  name: 'add-grok-pattern',
  leadsTo: ['bring-current'],
  weight: (w) => (w.password && w.editing.grokPatterns.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `PATTERN_${world.made++}`;
    const pattern = rng.pick(['%{WORD:vendor}-%{INT:code}', '%{IP:client} %{NOTSPACE}']);
    await goto(page, leader, '#/build/grok');
    await page.getByRole('button', { name: '+ Add pattern' }).click();
    await page.getByRole('textbox', { name: 'name', exact: true }).last().fill(id);
    await page.getByRole('textbox', { name: `${id} pattern` }).fill(pattern);
    await save(j, unsaved(page));
    world.editing.grokPatterns.push(id);
    await editingIsSaved(j);
    const res = await (await j.truth()).get(`/api/areas/shared?branch=${world.branch}`);
    const saved = res.config.grokPatterns.find((p: { id: string }) => p.id === id);
    expect(saved.pattern).toBe(pattern);
    return `add grok pattern ${id}`;
  },
};

/** A field's type in each format a schema is read from, the type the schema's table spells it as, and how it maps
 * in Elasticsearch where that is not its type's own. */
const FORMAT_TYPES = [
  { json: 'string', ecs: 'keyword', ocsf: 'string_t', common: 'VARCHAR', type: 'str' },
  { json: 'integer', ecs: 'long', ocsf: 'integer_t', common: 'BIGINT', type: 'i64' },
  { json: 'number', ecs: 'double', ocsf: 'float_t', common: 'double', type: 'f64' },
  { json: 'boolean', ecs: 'boolean', ocsf: 'boolean_t', common: 'Boolean', type: 'bool' },
  {
    json: 'string',
    ecs: 'ip',
    ocsf: 'ip_t',
    common: 'String',
    type: 'str',
    elasticsearch: { type: 'ip' },
  },
] as const;

/** The tile each format is added from. */
const FORMAT_TILES = {
  empty: 'Empty schema',
  'json-schema': 'JSON Schema',
  csv: 'CSV of fields',
  ecs: 'ECS',
  ocsf: 'OCSF',
} as const;

type SchemaFormat = keyof typeof FORMAT_TILES;

/** A field as the move writes it, and as the leader keeps it. */
type Drawn = {
  field: string;
  type: string;
  requirement?: 'required' | 'recommended';
  description?: string;
  example?: string;
  elasticsearch?: { type: string };
};

const addSchema: Move = {
  name: 'add-schema',
  leadsTo: ['produce-schema', 'map-schema-field'],
  weight: (w) => (w.password && w.editing.schemas.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `schema-${world.made++}`;
    const format = rng.pick(Object.keys(FORMAT_TILES) as SchemaFormat[]);
    // A few fields, some required and some recommended, read from the format drawn. ECS requires only fields of its
    // own and recommends its core ones, JSON Schema has no word for recommended, and an OCSF class read as by default
    // takes the required and the recommended.
    const drawn = Array.from({ length: format === 'empty' ? 0 : 1 + rng.below(3) }, (_, i) => {
      const t = rng.pick(FORMAT_TYPES);
      const requirement = i === 0 ? 'required' : rng.pick(['required', 'recommended', 'optional']);
      return { i, t, requirement, example: rng.chance(2) ? `e${i}, "quoted"` : '' };
    });
    const onlyRequired = format === 'ocsf' && rng.chance(3);
    const taken = drawn.filter(
      (d) =>
        format !== 'ocsf' ||
        d.requirement === 'required' ||
        (d.requirement === 'recommended' && !onlyRequired),
    );
    const fields: Drawn[] = taken.map(({ i, t, requirement, example }) => ({
      field: `f${i}`,
      type: t.type,
      ...(format === 'ecs'
        ? requirement !== 'optional'
          ? { requirement: 'recommended' as const }
          : {}
        : requirement === 'required' || (requirement === 'recommended' && format !== 'json-schema')
          ? { requirement }
          : {}),
      ...(format === 'csv' || format === 'ecs' || format === 'ocsf'
        ? { description: `Field ${i}.` }
        : {}),
      ...(example && format !== 'json-schema' ? { example } : {}),
      ...('elasticsearch' in t && format !== 'json-schema'
        ? { elasticsearch: t.elasticsearch }
        : {}),
    }));
    // A CSV's columns picked by hand, under a header that names none of them; its types as other systems spell them.
    const picked = format === 'csv' && rng.chance(2);
    const common = taken.map(() => rng.chance(2));
    const told = taken.map(() => format === 'csv' && rng.chance(4));
    const cell = (s: string) => (/[",\n]/.test(s) ? `"${s.replaceAll('"', '""')}"` : s);
    const file = {
      empty: '',
      'json-schema': JSON.stringify({
        type: 'object',
        required: drawn.filter((d) => d.requirement === 'required').map((d) => `f${d.i}`),
        properties: Object.fromEntries(drawn.map((d) => [`f${d.i}`, { type: d.t.json }])),
      }),
      csv:
        (picked
          ? 'Name,Kind,Must,About,Sample,Index\n'
          : 'Field,Type,Requirement,Description,Example,Elasticsearch\n') +
        fields
          .map((f, i) =>
            [
              f.field,
              // As another system spells it, a type the leader knows, or one it is told.
              told[i] ? `kind ${i}` : common[i] ? taken[i].t.common : f.type,
              f.requirement === 'required' ? rng.pick(['yes', 'required']) : (f.requirement ?? ''),
              f.description!,
              f.example ?? '',
              f.elasticsearch?.type ?? '',
            ]
              .map(cell)
              .join(','),
          )
          .join('\n'),
      ecs:
        'ECS_Version,Indexed,Field_Set,Field,Type,Level,Normalization,Example,Description\n' +
        drawn
          .map((d) =>
            [
              '9.1.0',
              'true',
              'base',
              `f${d.i}`,
              d.t.ecs,
              d.requirement === 'optional' ? 'extended' : 'core',
              '',
              d.example,
              `Field ${d.i}.`,
            ]
              .map(cell)
              .join(','),
          )
          .join('\n'),
      ocsf: JSON.stringify({
        classes: {
          web: {
            attributes: Object.fromEntries(
              drawn.map((d) => [
                `f${d.i}`,
                {
                  type: d.t.ocsf,
                  requirement: d.requirement,
                  description: `Field ${d.i}.`,
                  ...(d.example ? { example: d.example } : {}),
                },
              ]),
            ),
          },
        },
        objects: {},
      }),
    }[format];
    await goto(page, leader, '#/build/schemas');
    await page.getByRole('button', { name: '+ Add schema' }).click();
    const dialog = page.getByRole('dialog');
    await dialog.getByRole('button', { name: FORMAT_TILES[format], exact: true }).click();
    await dialog.getByLabel('id', { exact: true }).fill(id);
    if (format === 'json-schema') {
      await dialog.getByRole('textbox', { name: 'JSON Schema' }).fill(file);
    } else if (format !== 'empty') {
      const name = { csv: 'fields.csv', ecs: 'fields.csv', ocsf: 'ocsf.json' }[format];
      if (format === 'ecs' || format === 'ocsf') {
        await dialog.getByRole('button', { name: 'Upload a file', exact: true }).click();
      }
      await dialog
        .getByLabel(/^File/)
        .setInputFiles({ name, mimeType: 'text/plain', buffer: Buffer.from(file) });
    }
    if (format === 'csv' && picked) {
      const roles = ['field', 'type', 'requirement', 'description', 'example', 'elasticsearch'];
      const names = ['Name', 'Kind', 'Must', 'About', 'Sample', 'Index'];
      for (const [i, role] of roles.entries()) {
        await dialog.getByRole('combobox', { name: `Column ${names[i]} holds` }).selectOption(role);
      }
    }
    for (const [i, f] of fields.entries()) {
      if (told[i]) {
        await dialog
          .getByRole('combobox', { name: `Type of kind ${i}`, exact: true })
          .selectOption(f.type);
      }
    }
    if (format === 'ocsf') {
      await expect(dialog.getByRole('combobox', { name: 'Class' })).toHaveValue('web');
      if (onlyRequired) await dialog.getByRole('checkbox', { name: 'recommended' }).uncheck();
    }
    await dialog.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(dialog).toBeHidden();
    await save(j, unsaved(page));
    world.editing.schemas.push(id);
    if (fields.length) world.fielded.push(id);
    await editingIsSaved(j);
    const saved = await savedOn(j, 'schemas', id);
    expect(saved.fields, `${id} from ${format}`).toEqual(fields);
    return `add schema ${id} from ${format}, of ${fields.length} field(s)`;
  },
};

const addBuiltInSchema: Move = {
  name: 'add-built-in-schema',
  leadsTo: ['produce-schema'],
  weight: (w) => (w.password && w.editing.schemas.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `schema-${world.made++}`;
    const format = rng.pick(['ecs', 'ocsf'] as const);
    const truth = await j.truth();
    const standards = await truth.get('/api/preview/schema-standards');
    // Any release it carries; the newest is the one the dialog starts on.
    const releases = standards[format] as {
      version: string;
      classes?: { name: string; profiles: { name: string; caption: string }[] }[];
    }[];
    const release = rng.pick(releases);
    const newest = release === releases[0];
    // An OCSF class, cut as deep and to the requirements drawn.
    const chosen = format === 'ocsf' ? rng.pick(release.classes!) : undefined;
    const klass: string = chosen?.name ?? '';
    // Some of the profiles it takes.
    const profiles = (chosen?.profiles ?? []).filter(() => rng.chance(4));
    const depth = 1 + rng.below(3);
    const levels = ['required', 'recommended', 'optional'].filter(
      (l, i) => i === 0 || rng.chance(2),
    );
    await goto(page, leader, '#/build/schemas');
    await page.getByRole('button', { name: '+ Add schema' }).click();
    const dialog = page.getByRole('dialog');
    await dialog.getByRole('button', { name: FORMAT_TILES[format], exact: true }).click();
    await dialog.getByLabel('id', { exact: true }).fill(id);
    const name = `${FORMAT_TILES[format]} ${release.version}, built in`;
    const button = dialog.getByRole('button', { name, exact: true });
    if (newest) await expect(button).toHaveAttribute('aria-pressed', 'true');
    else await button.click();
    if (format === 'ocsf') {
      await dialog.getByRole('combobox', { name: 'Class' }).selectOption(klass);
      await dialog.getByRole('spinbutton', { name: 'Depth' }).fill(String(depth));
      for (const l of ['recommended', 'optional']) {
        await dialog.getByRole('checkbox', { name: l }).setChecked(levels.includes(l));
      }
      for (const p of profiles) {
        await dialog.getByRole('checkbox', { name: p.caption, exact: true }).check();
      }
    }
    await dialog.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(dialog).toBeHidden();
    await save(j, unsaved(page));
    world.editing.schemas.push(id);
    await editingIsSaved(j);
    const saved = await savedOn(j, 'schemas', id);
    const read = await truth.post('/api/preview/schema-read', {
      id,
      format,
      builtIn: true,
      release: release.version,
      ...(format === 'ocsf'
        ? { class: klass, cut: { depth, levels, profiles: profiles.map((p) => p.name) } }
        : {}),
    });
    expect(saved.fields, `${id} from ${name}`).toEqual(read.schema.fields);
    return `add schema ${id} from ${name}${format === 'ocsf' ? `, ${klass} ${depth} deep, ${levels.join(' and ')}${profiles.length ? `, with ${profiles.map((p) => p.name).join(' and ')}` : ''}` : ''}`;
  },
};

/** The schemas on the branch that have fields. */
const fielded = (w: World) => w.fielded.filter((s) => w.editing.schemas.includes(s));

const mapSchemaField: Move = {
  name: 'map-schema-field',
  weight: (w) => (fielded(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = rng.pick(fielded(world));
    // Landing on it opens it alone, so the dropdowns are its own.
    await goto(page, leader, `#/build/schemas?open=${id}`);
    await page.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
    const selects = page.getByRole('combobox', { name: /^Elasticsearch type of / });
    await expect(selects.first()).toBeVisible();
    // A field whose type maps one way only, a bool's, offers no other choice.
    const choices: number[] = [];
    for (let i = 0; i < (await selects.count()); i++) {
      if ((await selects.nth(i).locator('option').count()) > 1) choices.push(i);
    }
    if (!choices.length) return { nothing: `map nothing: every field of ${id} maps one way only` };
    const select = selects.nth(rng.pick(choices));
    const field = (await select.getAttribute('aria-label'))!.replace('Elasticsearch type of ', '');
    // Another than it shows, so the choice is an edit. The first is its type's own, which saves no mapping.
    const was = await select.inputValue();
    const offered = await select
      .locator('option')
      .evaluateAll((os) => os.map((o) => (o as HTMLOptionElement).value));
    const type = rng.pick(offered.filter((t) => t !== was));
    await select.selectOption(type);
    await save(j, unsaved(page));
    await editingIsSaved(j);
    const schema = await savedOn(j, 'schemas', id);
    const saved = schema.fields.find((f: { field: string }) => f.field === field);
    // An integer's date in seconds is a date its format reads as seconds.
    const mapping =
      type === 'date in seconds'
        ? { type: 'date', format: 'epoch_second||strict_date_optional_time' }
        : { type };
    expect(saved.elasticsearch, `${id}'s ${field} maps as chosen`).toEqual(
      type === offered[0] ? undefined : mapping,
    );
    // The export maps it as chosen, or, a variant that says nothing, as the first type it allows.
    const truth = await j.truth();
    const exported = await truth.post('/api/preview/schema-export', {
      schema,
      format: 'elasticsearch',
    });
    expect(exported.document.mappings.properties[field]).toMatchObject(
      type ? mapping : { type: offered[1] },
    );
    return `map ${id}'s ${field} in Elasticsearch as ${type || 'dynamic'}`;
  },
};

/** Each pipeline and schema the pipeline does not yet produce, as `pipeline:schema`. */
const unproduced = (w: World) =>
  w.editing.pipelines.flatMap((p) =>
    w.editing.schemas.map((s) => `${p}:${s}`).filter((ps) => !w.editing.produces.includes(ps)),
  );

const produceSchema: Move = {
  name: 'produce-schema',
  weight: (w) => (unproduced(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const pair = rng.pick(unproduced(world));
    const [pipeline, schema] = pair.split(':');
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    const produces = page.locator('.produces');
    await pick(produces.getByRole('combobox', { name: 'Add a schema it produces' }), schema);
    await expect(produces.getByRole('link', { name: schema, exact: true })).toBeVisible();
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    world.editing.produces.push(pair);
    await editingIsSaved(j);
    return `name schema ${schema} under what "${pipeline}" produces`;
  },
};

/** Opens New schema from the schema picker named `named`, a pipeline's Produces, makes a schema with the id `id` from
 * the built-in ECS release, and saves it, naming a branch if the GUI asks for one. */
async function newSchemaFrom(j: Journey, named: string, id: string, listed: string[]) {
  const { page } = j;
  // A picker with no schema left to offer is the New schema button alone, under the picker's name. Until the
  // schemas load it is the button whatever is left, so which it settles on comes from the branch.
  if (j.world.editing.schemas.some((s) => !listed.includes(s))) {
    await pick(page.getByRole('combobox', { name: named }), { label: '+ New schema…' });
  } else await page.getByRole('button', { name: named }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('button', { name: 'ECS', exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill(id);
  await saveBy(j, dialog.getByRole('button', { name: 'Add', exact: true }), () =>
    expect(dialog).toBeHidden({ timeout: 30_000 }),
  );
  j.world.editing.schemas.push(id);
  await expect(page.getByRole('link', { name: id, exact: true })).toBeVisible();
}

const makeSchemaInPlace: Move = {
  name: 'make-schema-in-place',
  weight: (w) => (w.password && w.editing.schemas.length < 2 && w.editing.pipelines.length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const id = `schema-${world.made++}`;
    const pipeline = rng.pick(world.editing.pipelines);
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    const produced = world.editing.produces.filter((ps) => ps.startsWith(`${pipeline}:`));
    await newSchemaFrom(
      j,
      'Add a schema it produces',
      id,
      produced.map((ps) => ps.slice(pipeline.length + 1)),
    );
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    world.editing.produces.push(`${pipeline}:${id}`);
    await editingIsSaved(j);
    return `make schema ${id} from what "${pipeline}" produces`;
  },
};

/** The fields the schemas in `ids` type alike (every schema that names one gives it the same type), each with that
 * type: i64, f64, bool or datetime. A Parser that declares one as str is warned, and the warning's button writes that
 * type. */
function schemaTyped(
  schemas: { id: string; fields: { field: string; type: unknown }[] }[],
  ids: string[],
) {
  const named = schemas.filter((s) => ids.includes(s.id)).flatMap((s) => s.fields);
  const types = new Map<string, Set<unknown>>();
  for (const { field, type } of named) types.set(field, (types.get(field) ?? new Set()).add(type));
  return (
    [...types]
      // A Parser declares keys of objects, so a field inside an array is left out.
      .filter(
        ([field, ts]) =>
          ts.size === 1 &&
          !named.some((f) => field.startsWith(`${f.field}.`) && f.type !== 'object'),
      )
      .map(([field, ts]) => ({ field, type: [...ts][0] }))
      .filter((f): f is { field: string; type: string } =>
        ['i64', 'f64', 'bool', 'datetime'].includes(f.type as string),
      )
  );
}

/** The pipelines this move can fix a field in: they produce a schema, and no Avro source routes to them, so a Parser
 * of `_raw` compiles in them. */
const fixable = (w: World) => [
  ...new Set(
    w.editing.produces
      .map((ps) => ps.split(':')[0])
      .filter((p) => !w.editing.routes.some((r) => r.pipeline === p && declares(r.source))),
  ),
];

const fixSchemaType: Move = {
  name: 'fix-schema-type',
  weight: (w) => (w.password && fixable(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const pipeline = rng.pick(fixable(world));
    const on = world.branch === null ? '' : `?branch=${encodeURIComponent(world.branch)}`;
    const { config } = await (await j.truth()).get(`/api/areas/shared${on}`);
    const { produces, steps } = config.pipelines.find(
      (p: { name: string }) => p.name === pipeline,
    ) as { produces: string[]; steps: { type: string; declared?: { name: string }[] }[] };
    // A field's type is stated once, so a field a Parser in the pipeline already declares is left out.
    const declared = steps
      .flatMap((s) => (s.type === 'parser' ? s.declared! : []))
      .map((d) => d.name);
    const typed = schemaTyped(config.schemas, produces).filter((f) => !declared.includes(f.field));
    if (!typed.length)
      return { nothing: `nothing "${pipeline}" produces types a field other than str` };
    const { field, type } = rng.pick(typed);
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    await page.getByRole('button', { name: 'Add step' }).click();
    await page
      .getByRole('dialog', { name: 'add step' })
      .getByRole('button', { name: 'Parser', exact: true })
      .click();
    // The new step is the last expanded one. A field it declares starts as str.
    const step = page.locator('.card.open').last();
    await step.getByRole('button', { name: '+ field' }).click();
    await step.getByPlaceholder('name').last().fill(field);
    const write = page.getByRole('button', { name: `Write ${field} as ${type}` });
    if (rng.chance(2)) {
      // Press the button in the popover that the mark on the field's line opens.
      await step
        .getByRole('button', { name: new RegExp(`is str, but .* has it as ${type}`) })
        .click();
      await write.last().click();
    } else
      // Press the button in the step's warning.
      await step
        .locator('.step-errors')
        .getByRole('button', { name: `Write ${field} as ${type}` })
        .click();
    await expect(write).toHaveCount(0, { timeout: 15_000 });
    await save(j, () => expect(page.getByText('Saved.')).toBeVisible());
    if (!world.editing.parses.includes(pipeline)) world.editing.parses.push(pipeline);
    await editingIsSaved(j);
    const saved = (
      await (await j.truth()).get(`/api/areas/shared?branch=${encodeURIComponent(world.branch!)}`)
    ).config.pipelines.find((p: { name: string }) => p.name === pipeline);
    expect(saved.steps.at(-1).declared, `${field} is written as ${type}`).toEqual([
      { name: field, type },
    ]);
    return `declare ${field} in a Parser of "${pipeline}", and write it as ${type} as the schemas have it`;
  },
};

const pasteSample: Move = {
  name: 'paste-sample',
  leadsTo: ['edit-sample', 'delete-sample', 'save-output-sample'],
  weight: (w) => (w.password && w.editing.samples.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = `sample ${world.made++}`;
    const records = 1 + rng.below(4);
    await goto(page, leader, '#/build');
    await page.getByRole('button', { name: 'Add sample' }).click();
    await page.getByRole('dialog').getByRole('button', { name: 'Paste' }).click();
    // Found by what it holds: a branch prompt can open beside it.
    const dialog = page.getByRole('dialog').filter({ has: page.getByLabel(/^Records/) });
    await dialog.getByLabel('Name').fill(name);
    await dialog
      .getByLabel(/^Records/)
      .fill(
        Array.from({ length: records }, (_, i) => JSON.stringify({ id: i, total: i * 10 })).join(
          '\n',
        ),
      );
    await expect(dialog.getByText(`${records} record${records === 1 ? '' : 's'}`)).toBeVisible();
    await saveBy(j, dialog.getByRole('button', { name: 'Save sample' }), () =>
      expect(dialog).toBeHidden(),
    );
    world.editing.samples.push(name);
    await expect(page.getByRole('row', { name: new RegExp(name) })).toBeVisible();
    await editingIsSaved(j);
    return `paste ${name} of ${records} record(s)`;
  },
};

/** Pastes a sample that stands for a source made from its own picker. The source is saved there and then, on the
 * branch being edited, and the sample's form keeps what was typed meanwhile. */
const sampleForNewSource: Move = {
  name: 'sample-for-new-source',
  leadsTo: ['add-route', 'edit-sample'],
  weight: (w) =>
    w.password && w.editing.sources.length < 3 && w.editing.samples.length < 2 ? 1 : 0,
  run: async (j) => {
    const { page, leader, world } = j;
    const name = `sample ${world.made++}`;
    const id = `src-${world.made++}`;
    await goto(page, leader, '#/build');
    await page.getByRole('button', { name: 'Add sample' }).click();
    await page.getByRole('dialog').getByRole('button', { name: 'Paste' }).click();
    const dialog = page.getByRole('dialog').filter({ has: page.getByLabel(/^Records/) });
    await dialog.getByLabel('Name').fill(name);
    await dialog.getByLabel(/^Records/).fill(JSON.stringify({ id: 0, total: 0 }));
    const standsFor = dialog.getByLabel(/^Source it stands for/);
    await pick(standsFor, { label: '+ New source\u2026' });
    const kinds = page.getByRole('dialog', { name: 'add source' });
    await kinds.getByRole('button', { name: /^Local, each worker/ }).click();
    await kinds.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
    const form = page.getByRole('dialog', { name: /new smeltr metrics source/ });
    await form.getByRole('textbox', { name: /^id/ }).fill(id);
    await form.getByRole('button', { name: 'Add', exact: true }).click();
    await nameBranch(j);
    await expect(form).toBeHidden();
    await expect(standsFor).toHaveValue(id);
    await expect(dialog.getByLabel('Name')).toHaveValue(name);
    world.editing.sources.push(id);
    await savedWith(j, 'sources', id, { type: 'metrics' });
    await saveBy(j, dialog.getByRole('button', { name: 'Save sample' }), () =>
      expect(dialog).toBeHidden(),
    );
    world.editing.samples.push(name);
    await expect(page.getByRole('row', { name: new RegExp(name) })).toContainText(id);
    await editingIsSaved(j);
    return `paste ${name}, standing for a new source ${id}`;
  },
};

/** The samples pasted on the Samples page, which shows `shared/`'s; a capture's belongs to its group. */
const pasted = (w: World) => w.editing.samples.filter((s) => s.startsWith('sample '));

/** The fields of `record` a cell shows as its own: all but the internal ones, where it was read from and how it was
 * captured. */
function ownFields(record: Record<string, unknown>): string[] {
  return Object.keys(record).filter((k) => !k.startsWith('__'));
}

/** Edits a sample on its row, a pasted one or a capture: cuts it down to the ticked records or drops them, removes
 * one, sets a text field and pastes another record, each as the draw falls, and checks the leader holds the records
 * the draft did, each still read from where it was. */
const editSample: Move = {
  name: 'edit-sample',
  weight: (w) => (w.editing.samples.length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick(world.editing.samples);
    const api = await j.truth();
    // Read where the GUI edits: main until a save names a branch. A capture made in a group's scope is saved there.
    const on = `branch=${encodeURIComponent(world.branch ?? 'main')}`;
    let scope = 'shared';
    let id: string | undefined;
    for (scope of ['shared', 'default']) {
      const { samples } = await api.get(`/api/areas/${scope}/samples?${on}`);
      id = samples.find((s: { name: string }) => s.name === name)?.id;
      if (id) break;
    }
    const read = async () => {
      // Read where the GUI edits now: saving the edit on main names a branch.
      const on = `branch=${encodeURIComponent(world.branch ?? 'main')}`;
      return recordsOf(
        (await api.get(`/api/areas/${scope}/samples/${encodeURIComponent(id!)}?${on}`)).sample,
      );
    };
    // Each record by the number the editor gives it, which it keeps while others go.
    let draft = (await read()).map((record, i) => ({ n: i + 1, record }));
    const taken = (draft[0].record.__capture as { timestamp?: string } | undefined)?.timestamp;
    // The editor reads pasted lines as text wherever a record has `_raw`, whatever other fields it shows.
    const raw = draft.some((r) => '_raw' in r.record);
    await goto(page, leader, '#/build');
    if (scope !== 'shared') await switchScope(page, 'shared', scope);
    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Edit', exact: true }).click();
    const editor = page.locator('form').filter({ has: page.getByLabel('Search records') });
    await expect(editor.getByLabel(`Select record ${draft[0].n}`)).toBeVisible();
    const done: string[] = [];

    if (draft.length > 1 && rng.chance(2)) {
      const ticked = draft.filter(() => rng.chance(2));
      if (ticked.length === 0) ticked.push(rng.pick(draft));
      const keep = ticked.length === draft.length || rng.chance(2);
      for (const r of ticked) await editor.getByLabel(`Select record ${r.n}`).check();
      await editor
        .getByRole('button', { name: keep ? 'Keep only selected' : 'Remove selected' })
        .click();
      // Keeping every record changes nothing, so it is no edit and leaves nothing to save.
      if (!keep || ticked.length < draft.length)
        done.push(`${keep ? 'keep' : 'remove'} ${ticked.length} ticked`);
      draft = draft.filter((r) => ticked.includes(r) === keep);
    } else if (draft.length > 1 && rng.chance(2)) {
      const r = rng.pick(draft);
      await editor.getByRole('button', { name: `Remove record ${r.n}` }).click();
      draft = draft.filter((d) => d !== r);
      done.push(`remove record ${r.n}`);
    }
    // A text field that did not fail its type: any text is still one.
    const failed = (rec: Record<string, unknown>) =>
      ((rec.__capture as { mistyped?: string[] } | undefined)?.mistyped ?? []) as string[];
    const texts = draft.flatMap((r) =>
      ownFields(r.record)
        .filter((f) => typeof r.record[f] === 'string' && !failed(r.record).includes(f))
        .map((field) => ({ r, field })),
    );
    if (texts.length && rng.chance(2)) {
      const { r, field } = rng.pick(texts);
      const text = `edited ${world.made++} ü`;
      // Its number, not its middle: the middle of a row can be its remove button.
      await editor
        .getByRole('row')
        .filter({ has: page.getByLabel(`Select record ${r.n}`) })
        .getByRole('cell')
        .nth(1)
        .click();
      const cell = editor.getByLabel(`${field}, record ${r.n}`, { exact: true });
      await cell.fill(text);
      await cell.press('Enter');
      const source = r.record.__source as Record<string, unknown> | undefined;
      r.record = { ...r.record, [field]: text };
      // A byte record is read from its bytes, so they change with its text.
      if (field === '_raw' && typeof source?.bytes === 'string')
        r.record.__source = { ...source, bytes: Buffer.from(text).toString('base64') };
      done.push(`set record ${r.n}'s ${field}`);
    }
    if (done.length === 0 || rng.chance(2)) {
      // A sample of text takes a line a record, and one of fields a JSON object a line.
      const line = raw ? `pasted ${world.made++}` : JSON.stringify({ pasted: world.made++ });
      await editor.getByLabel('Add records').fill(line);
      const record = raw ? { _raw: line } : JSON.parse(line);
      // A row added to a saved sample takes the sample's instant, so every row reads the same now().
      if (taken) record.__capture = { timestamp: taken };
      draft.push({ n: 0, record });
      done.push('paste one');
    }

    await saveBy(j, editor.getByRole('button', { name: 'Save sample' }), () =>
      expect(editor).toBeHidden(),
    );
    expect(await read(), `${name} holds the edited records`).toEqual(draft.map((r) => r.record));
    await editingIsSaved(j);
    if (scope !== 'shared') await switchScope(page, scope, 'shared');
    return `edit ${name}${scope === 'shared' ? '' : ` in ${scope}`}: ${done.join(', ')}`;
  },
};

/** A kind of object a remove move takes out of the branch: where its page is, which of it the world holds, the
 * routes that still name one, and what goes from the world with it. */
type Removable = {
  kind: 'source' | 'destination' | 'pipeline' | 'lookup table';
  at: string;
  ids: (w: World) => string[];
  routes: (w: World, id: string) => Config['routes'];
  take: (c: Config, id: string) => void;
};

const REMOVABLES: readonly Removable[] = [
  {
    // A source's row removes it with every route that reads it.
    kind: 'source',
    at: '#/build/routes',
    ids: (w) => w.editing.sources,
    routes: () => [],
    take: (c, id) => {
      c.sources = c.sources.filter((s) => s !== id);
      c.routes = c.routes.filter((r) => r.source !== id);
    },
  },
  {
    kind: 'destination',
    at: '#/build/destinations',
    ids: (w) => w.editing.destinations,
    routes: (w, id) => w.editing.routes.filter((r) => r.to === id),
    take: (c, id) => (c.destinations = c.destinations.filter((d) => d !== id)),
  },
  {
    kind: 'pipeline',
    at: '#/build/pipelines',
    ids: (w) => w.editing.pipelines,
    routes: (w, id) => w.editing.routes.filter((r) => r.pipeline === id),
    take: (c, id) => {
      const of = (ps: string) => ps.startsWith(`${id}:`);
      c.pipelines = c.pipelines.filter((p) => p !== id);
      c.steps = c.steps.filter((s) => !of(s));
      c.produces = c.produces.filter((p) => !of(p));
      c.parses = c.parses.filter((p) => p !== id);
    },
  },
  {
    kind: 'lookup table',
    at: '#/build/lookups',
    ids: (w) => w.editing.lookups,
    // No move's step looks a table up.
    routes: () => [],
    take: (c, id) => (c.lookups = c.lookups.filter((l) => l !== id)),
  },
];

/** Removes an object of `r`'s kind from its page. One a route still names is removed too, the leader says which
 * route names it, and the routes of each source that does are removed after it. */
function removeMove(r: Removable): Move {
  const named = (w: World) => r.ids(w).filter((id) => r.routes(w, id).length);
  const free = (w: World) => r.ids(w).filter((id) => !r.routes(w, id).length);
  return {
    name: `remove-${r.kind.replace(' ', '-')}`,
    weight: (w) => (w.password && r.ids(w).length ? 1 : 0),
    run: async (j) => {
      const { page, leader, rng, world } = j;
      const id = rng.pick(
        named(world).length && (!free(world).length || rng.chance(2)) ? named(world) : free(world),
      );
      const routes = r.routes(world, id);
      await goto(page, leader, r.at);
      if (r.kind === 'lookup table')
        await page.getByRole('button', { name: new RegExp(`^${id}\\b`) }).click();
      await openRowMenu(page, `More actions for ${id}`);
      if (r.kind === 'pipeline') {
        // Deleting saves at once.
        await page.getByRole('button', { name: 'Delete', exact: true }).click();
        const ask = page.getByRole('dialog', { name: 'delete pipeline' });
        const go = ask.getByRole('button', { name: 'Delete' });
        await saveBy(j, go, () => expect(ask).toBeHidden());
      } else {
        await page.getByRole('button', { name: 'Remove', exact: true }).click();
        await save(j, unsaved(page));
      }
      r.take(world.editing, id);
      if (!routes.length) {
        await editingIsSaved(j);
        return `remove ${r.kind} ${id}`;
      }
      // The leader says which route names it, and its sources, with their routes, go after it.
      await expect(
        page.getByRole('alert').filter({ hasText: `references unknown ${r.kind}` }),
      ).toBeVisible();
      const sources = [...new Set(routes.map((route) => route.source))];
      await goto(page, leader, '#/build/routes');
      for (const source of sources) {
        await openRowMenu(page, `More actions for ${source}`);
        await page.getByRole('button', { name: 'Remove', exact: true }).click();
      }
      await save(j, unsaved(page));
      for (const source of sources) REMOVABLES[0].take(world.editing, source);
      await editingIsSaved(j);
      return `remove ${r.kind} ${id}, said to break ${routes.length} route(s), then the routes of ${sources.join(', ')}`;
    },
  };
}

const deleteSample: Move = {
  name: 'delete-sample',
  weight: (w) => (pasted(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick(pasted(world));
    await goto(page, leader, '#/build');
    const row = page.getByRole('row', { name: new RegExp(`^${name}\\b`) });
    await openRowMenu(page, `More actions for ${name}`);
    await page.getByRole('button', { name: 'Delete', exact: true }).click();
    await saveBy(
      j,
      page.getByRole('dialog', { name: 'delete sample' }).getByRole('button', { name: 'Delete' }),
      () => expect(row).toHaveCount(0),
    );
    world.editing.samples = world.editing.samples.filter((s) => s !== name);
    await editingIsSaved(j);
    return `delete ${name}`;
  },
};

/** Moves a pasted sample to `default` and back from its row on the Samples page, taking the tests over it along. */
const moveSample: Move = {
  name: 'move-sample',
  weight: (w) => (w.password && pasted(w).length ? 1 : 0),
  run: async (j) => {
    const { rng, world } = j;
    const truth = await j.truth();
    const on = () => `branch=${encodeURIComponent(world.branch ?? 'main')}`;
    const name = rng.pick(pasted(world));
    const id: string = (await truth.get(`/api/areas/shared/samples?${on()}`)).samples.find(
      (s: { name: string }) => s.name === name,
    ).id;
    const holds = async (area: string) => ({
      sample: (await truth.get(`/api/areas/${area}/samples?${on()}`)).samples.some(
        (s: { id: string }) => s.id === id,
      ),
      tests: (
        (await truth.get(`/api/areas/${area}/tests?${on()}`)).tests as {
          id: string;
          sample: string;
        }[]
      )
        .filter((t) => t.sample === id)
        .map((t) => t.id)
        .sort(),
    });
    const { tests } = await holds('shared');
    await thereAndBack(
      j,
      { at: '#/build', part: 'sample', name },
      holds,
      { sample: true, tests },
      { sample: false, tests: [] },
    );
    return `move ${name} with ${tests.length} tests to default and back`;
  },
};

/** The pipelines the journey added, whose steps each set a field to its own name and read none, so any pasted
 * record runs. */
const added = (w: World) => w.editing.pipelines.filter((p) => p.startsWith('pipe '));
const outputs = (w: World) => w.editing.samples.filter((s) => s.startsWith('output '));

/** Runs a pipeline the journey added over a pasted sample and saves its output as a sample, and checks the leader
 * holds each record as the pipeline finished it: its own fields, and each field the pipeline's steps set. */
const saveOutputSample: Move = {
  name: 'save-output-sample',
  weight: (w) => (added(w).length && pasted(w).length && outputs(w).length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const pipeline = rng.pick(added(world));
    const input = rng.pick(pasted(world));
    const name = `output ${world.made++}`;
    const api = await j.truth();
    const sampleNamed = async (n: string) => {
      // Read where the GUI edits now: saving the output on main names a branch.
      const on = `branch=${encodeURIComponent(world.branch ?? 'main')}`;
      const { samples } = await api.get(`/api/areas/shared/samples?${on}`);
      const id = samples.find((s: { name: string }) => s.name === n).id;
      const { sample } = await api.get(`/api/areas/shared/samples/${encodeURIComponent(id)}?${on}`);
      return { source: sample.source as string | undefined, records: recordsOf(sample) };
    };
    const records = (await sampleNamed(input)).records;

    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    const menu = page.getByRole('button', { name: 'Choose a sample' });
    await menu.click();
    await page
      .getByRole('listbox', { name: 'Samples' })
      .getByRole('option', { name: new RegExp(`^${input}\\b`) })
      .click();
    await page.getByRole('button', { name: 'Save or download', exact: true }).click();
    const saveOutput = page.getByRole('button', { name: /^Save output as sample/ });
    await expect(saveOutput).toBeEnabled();
    await saveOutput.click();
    const dialog = page.getByRole('dialog', { name: 'save output as sample' });
    const count = `${records.length} record${records.length === 1 ? '' : 's'}`;
    await expect(dialog.getByText(count, { exact: true })).toBeVisible();
    await dialog.getByLabel('Name').fill(name);
    await saveBy(j, dialog.getByRole('button', { name: 'Save sample' }), () =>
      expect(dialog).toBeHidden(),
    );
    world.editing.samples.push(name);

    const saved = await sampleNamed(name);
    expect(saved.source, `${name} does not name a source`).toBeUndefined();
    expect(saved.records, `${name} holds one record for each record of ${input}`).toHaveLength(
      records.length,
    );
    const set = world.editing.steps
      .filter((s) => s.startsWith(`${pipeline}:journey_`))
      .map((s) => s.slice(pipeline.length + 1));
    records.forEach((record, i) => {
      for (const field of ownFields(record))
        expect(saved.records[i][field], `${name}'s record ${i + 1} should keep ${field}`).toEqual(
          record[field],
        );
      for (const field of set)
        expect(saved.records[i][field], `"${pipeline}" should have set ${field}`).toBe(field);
    });
    await editingIsSaved(j);
    return `save "${pipeline}"'s output over ${input} as ${name}`;
  },
};

/** Picks scope `to` from the section rail's scope chip, which mounts the page afresh in it. */
async function switchScope(page: Page, from: string, to: string) {
  // A narrow window folds the rail, and the chip with it.
  const unfold = page.getByRole('button', { name: /^Show .* section names$/ });
  if (await unfold.isVisible()) await unfold.click();
  // Shared is no worker group: the chip and its menu row call it the shared configuration.
  const chip = (scope: string) =>
    scope === 'shared' ? 'Shared configuration' : `Worker group ${scope}`;
  const option = page.getByRole('button', {
    name: to === 'shared' ? /^Shared configuration\b/ : new RegExp(`^${to}\\b`),
  });
  // The chip lists the groups it reads when it opens; a click before the page is ready opens nothing, and the
  // list can close again before its option is clicked. The reload the click starts is waited for below, not here.
  await expect(async () => {
    if (!(await option.isVisible()))
      await page.getByRole('button', { name: chip(from), exact: true }).click();
    await option.click({ timeout: 2_000, noWaitAfter: true });
  }).toPass({ timeout: 15_000 });
  await expect(page.getByRole('button', { name: chip(to), exact: true })).toBeVisible();
}

/** The threads the leader has heard from, as `/api/workers` lists them. */
async function threads<Thread>(api: Awaited<ReturnType<Journey['truth']>>): Promise<Thread[]> {
  const { workers } = await api.get('/api/workers');
  return workers.flatMap((worker: { threads: Thread[] }) => worker.threads);
}

/** Waits until a worker of `default` runs the deployed commit and is not stopping it: a capture asks the workers
 * running the route, and a deploy reaches them in time. One may never take it: the workers share a host, so only one
 * holds a receiver's port, and the others keep what they ran. */
async function deployReached(j: Journey) {
  const api = await j.truth();
  await expect
    .poll(
      async () => {
        const { deployed } = await api.get('/api/main/history?limit=1');
        return (
          await threads<{
            workerId: string;
            groupId: string;
            commit: string;
            supervising?: { phase?: string };
          }>(api)
        ).some(
          (t) =>
            t.groupId === 'default' &&
            heartbeating(j.world).includes(t.workerId) &&
            t.commit === deployed &&
            t.supervising?.phase === 'running',
        );
      },
      // As long as a rollback has: a stalled destination can take a whole graceful stop, then the hard stop.
      { timeout: 150_000 },
    )
    .toBe(true);
}

const capture: Move = {
  name: 'capture',
  weight: (w) => {
    const live = new Set(flowing(w).map((r) => r.to));
    return heartbeating(w, 'default').length && w.editing.destinations.some((d) => live.has(d))
      ? 3
      : 0;
  },
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const live = new Set(flowing(world).map((r) => r.to));
    const destination = rng.pick(world.editing.destinations.filter((d) => live.has(d)));
    const name = `captured ${world.made++}`;
    await goto(page, leader, '#/build/destinations');
    // A capture runs on a group's workers, so it is started from the group's scope.
    await switchScope(page, 'shared', 'default');
    await openRowMenu(page, `More actions for ${destination}`);
    await page
      .getByRole('menuitem', { name: 'Capture' })
      .or(page.getByRole('button', { name: 'Capture' }))
      .first()
      .click();
    await captureTwo(
      j,
      page.getByRole('dialog', { name: new RegExp(destination) }),
      name,
      async (saving) => {
        // A `__` field starts hidden, as in a pipeline's preview, and the Fields menu lists it.
        await saving.getByRole('button', { name: 'Choose fields' }).click();
        await expect(saving.getByRole('group', { name: 'Fields' })).toContainText(
          '__destination.route',
        );
        await saving.getByRole('button', { name: 'Choose fields' }).click();
      },
      (saving) => expect(saving).toBeHidden(),
    );
    await editingIsSaved(j);
    await switchScope(page, 'default', 'shared');
    return `capture 2 rows at ${destination} as ${name}`;
  },
};

/** The running routes from a metrics source whose source and pipeline the branch still holds: a capture from its
 * editor's sample menu reads the source on the workers running it. */
const capturable = (w: World) =>
  w.deploys[w.running].config.routes.filter(
    (r) =>
      r.source.startsWith('src-') &&
      moving(w, r.source) &&
      w.editing.sources.includes(r.source) &&
      w.editing.pipelines.includes(r.pipeline),
  );

/** Runs a pipeline over a capture of its source without saving it, then saves that input as a sample from the menu
 * beside the output's save, and checks the sample stands for the source and holds what was captured. */
const saveInputSample: Move = {
  name: 'save-input-sample',
  weight: (w) => (heartbeating(w, 'default').length && capturable(w).length ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const { source, pipeline } = rng.pick(capturable(world));
    const name = `input ${world.made++}`;
    await deployReached(j);
    await goto(page, leader, '#/build/pipelines');
    await page.getByRole('link', { name: pipeline, exact: true }).click();
    const chip = page.getByRole('button', { name: 'Choose a sample' });
    await chip.click();
    await page.getByRole('button', { name: 'Add sample' }).click();
    const form = page.getByRole('dialog');
    await form.getByRole('button', { name: 'Capture' }).click();
    // The form starts on the pipeline's first source, and this route's may be another.
    await form.getByRole('combobox', { name: /^Capture target/ }).selectOption(`source:${source}`);
    await form.getByRole('spinbutton', { name: 'records' }).fill('2');
    await form.getByRole('spinbutton', { name: 'seconds' }).fill('45');
    await form.getByRole('button', { name: 'Start' }).click();
    const use = page.getByRole('button', { name: 'Use these records' });
    await expect(use).toBeEnabled({ timeout: 60_000 });
    await use.click();
    await expect(chip).toContainText('Your records');
    await expect(chip).toContainText(/\d+ records?/, { timeout: 30_000 });
    // A capture ends at its deadline holding fewer than it asked for, when the source was slow.
    const held = Number((await chip.textContent())?.match(/(\d+) records?/)?.[1]);

    await page.getByRole('button', { name: 'Save or download', exact: true }).click();
    await page.getByRole('button', { name: /^Save input as sample/ }).click();
    // Found by what it holds: a branch prompt can open beside it.
    const dialog = page.getByRole('dialog').filter({ has: page.getByLabel('Name') });
    await dialog.getByLabel('Name').fill(name);
    await saveBy(j, dialog.getByRole('button', { name: 'Save sample' }), () =>
      expect(dialog).toBeHidden(),
    );
    await expect(chip).toContainText(name);
    world.editing.samples.push(name);
    await editingIsSaved(j);

    const api = await j.truth();
    const on = encodeURIComponent(world.branch ?? 'main');
    const { samples } = await api.get(`/api/areas/shared/samples?branch=${on}`);
    expect(
      samples.find((s: { name: string }) => s.name === name),
      `${name} stands for ${source}`,
    ).toMatchObject({ source, records: held });
    expect(
      (await api.get('/api/captures/mine')).capture,
      'the capture is held no longer',
    ).toBeUndefined();
    return `run ${pipeline} over a capture of ${source}, then save that input as ${name}`;
  },
};

const addGroup: Move = {
  name: 'add-group',
  leadsTo: ['enroll-in-group'],
  weight: (w) => (w.password && w.editing.groups.length < 2 ? 1 : 0),
  run: async (j) => {
    const { page, world } = j;
    const name = `Group ${world.made++}`;
    const id = name.toLowerCase().replace(' ', '-');
    await openAdmin(page, 'Worker groups');
    await page.getByRole('button', { name: '+ Add group' }).click();
    const dialog = page.getByRole('dialog', { name: 'new worker group' });
    await dialog.getByRole('textbox', { name: /^Name\b/ }).fill(name);
    // The id is the name's, made fit for a directory.
    await expect(dialog.getByRole('textbox', { name: /^Id\b/ })).toHaveValue(id);
    await saveBy(j, dialog.getByRole('button', { name: 'Add' }), () =>
      expect(page.getByText(`Group ${id} saved on branch ${world.branch}`)).toBeVisible(),
    );
    await page.getByRole('button', { name: 'Done' }).click();
    world.editing.groups.push(id);
    await editingIsSaved(j);
    return `add worker group ${id}`;
  },
};

const enrollInGroup: Move = {
  name: 'enroll-in-group',
  weight: (w) =>
    w.deploys[w.running].config.groups.length && heartbeating(w).length < 3 && !receiving(w)
      ? 1
      : 0,
  run: async (j) => {
    const { page, fleet, rng, world } = j;
    // Only a group the fleet runs takes workers.
    const group = rng.pick(world.deploys[world.running].config.groups);
    const name = `w${world.made++}`;
    await openAdmin(page, 'Workers');
    await openWorkersTab(page, 'Enrollment codes');
    await page.getByRole('button', { name: '+ Add enrollment code' }).click();
    const mint = page.getByRole('dialog', { name: 'new enrollment code' });
    await mint.getByLabel(/^Group/).selectOption({ label: group.replace('group-', 'Group ') });
    await mint.getByRole('button', { name: 'Mint' }).click();
    const lines = await page
      .locator('pre')
      .filter({ hasText: 'SMELTR_WORKER_ENROLLMENT_CODE=' })
      .innerText();
    expect(lines).toContain(`SMELTR_WORKER_GROUP=${group}`);
    await page.getByRole('button', { name: 'Done' }).click();
    startWorkerFromLines(fleet, name, lines);
    await openWorkersTab(page, 'Workers');
    await workerRow(page, name, 'Heartbeating');
    world.workers.set(name, { state: 'heartbeating', group });
    const workers: { workerId: string; revoked: boolean }[] = await (
      await j.truth()
    )
      .get('/api/workers')
      .then((a) => a.workers);
    expect(workers.find((w) => w.workerId === name)?.revoked).toBe(false);
    return `enroll ${name} in ${group}`;
  },
};

type Account = {
  username?: string;
  displayName: string;
  enabled: boolean;
  authSource: string;
  roles: string[];
  groups: string[];
  access: { administrator: boolean };
  keys?: { label: string; createdAt: number; expiresAt: number | null }[];
};

/** A day, in the milliseconds a key's expiry is kept in. */
const DAY_MILLIS = 86_400_000;

/** In the open access form, some of the roles there are, the administrator role among them, or none. Answers
 * them, sorted as the leader keeps them. */
async function chooseAccess(j: Journey, within: Locator): Promise<string[]> {
  const { rng, world } = j;
  const offered = [...world.roles.keys()].sort();
  const roles = offered.filter(() => rng.chance(3));
  for (const role of offered)
    await within
      .getByRole('checkbox', { name: role, exact: true })
      .setChecked(roles.includes(role));
  return roles;
}

function said(roles: string[]): string {
  return roles.length ? `holding ${roles.join(', ')}` : 'holding nothing';
}

/** The roles a person holding `groups` is given by the roles the world has. */
function givenBy(world: World, groups: string[]): string[] {
  return [...world.roles]
    .filter(([, given]) => given.some((g) => groups.includes(g)))
    .map(([name]) => name)
    .sort();
}

const addAccount: Move = {
  name: 'add-account',
  leadsTo: ['disable-account', 'change-access', 'find-account'],
  weight: (w) => (w.password && w.accounts.size < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, browser, rng, world } = j;
    const username = `person${world.made++}`;
    await openAdmin(page, 'Accounts');
    await page.getByRole('button', { name: '+ Add account' }).click();
    const dialog = page.getByRole('dialog', { name: 'new account' });
    await dialog.getByRole('textbox', { name: /^Display name\b/ }).fill(displayed(username));
    await dialog.getByRole('textbox', { name: /^Username\b/ }).fill(username);
    const access = await chooseAccess(j, dialog);
    await dialog.getByRole('button', { name: 'Add' }).click();
    const handover = page.locator('section.handover').filter({ hasText: username });
    await expect(handover.getByText('it is shown only once')).toBeVisible();
    const temporary = (await handover.locator('.secret code').innerText()).trim();
    await handover.getByRole('button', { name: 'Done' }).click();
    await expect(handover).toHaveCount(0);
    world.accounts.set(username, true);
    const users: Account[] = await (await j.truth()).get('/api/accounts').then((a) => a.accounts);
    expect(users.find((u) => u.username === username)).toMatchObject({
      enabled: true,
      authSource: 'local',
      roles: access,
    });
    if (!rng.chance(2)) return `add ${username}, ${said(access)}`;

    // The one handed the password signs in with it, and chooses their own.
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    try {
      const theirs = await context.newPage();
      await theirs.goto(leader.url);
      await signInLocally(theirs, world, username, temporary);
      if (access.length === 0) {
        await expect(theirs.getByRole('alert')).toContainText('ask an administrator');
        return `add ${username}, ${said(access)}, who is refused at sign-in`;
      }
      const chosen = `${username}-own-password`;
      await theirs.getByLabel('New password', { exact: true }).fill(chosen);
      await theirs.getByLabel('Confirm new password').fill(chosen);
      await theirs.getByRole('button', { name: 'Change password' }).click();
      await expect(theirs.getByRole('status')).toHaveText(
        'password changed -- sign in with your new one',
      );
      await signInLocally(theirs, world, username, chosen);
      await expect(theirs.getByRole('button', { name: /^signed in as / })).toBeVisible();
    } finally {
      await context.close();
    }
    return `add ${username}, ${said(access)}, who signs in and chooses a password`;
  },
};

/** The roster's row for the account shown under exactly `name`. */
function accountRow(page: Page, name: string): Locator {
  return page
    .getByRole('row')
    .filter({ has: page.locator('.name').getByText(name, { exact: true }) });
}

/** The name a local account's row shows. */
const displayed = (username: string) => `Person ${username}`;

const disableAccount: Move = {
  name: 'disable-account',
  leadsTo: ['delete-account'],
  weight: (w) => ([...w.accounts.values()].some((e) => e) ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const username = rng.pick([...world.accounts].filter(([, e]) => e).map(([u]) => u));
    await openAdmin(page, 'Accounts');
    await accountRow(page, displayed(username)).getByRole('button', { name: 'Manage' }).click();
    await page.getByRole('button', { name: 'Disable account' }).click();
    await page
      .getByRole('dialog', { name: 'disable account' })
      .getByRole('button', { name: 'Disable account' })
      .click();
    await expect(page.getByRole('status')).toHaveText('account disabled; its sessions are over');
    world.accounts.set(username, false);
    const users: Account[] = await (await j.truth()).get('/api/accounts').then((a) => a.accounts);
    expect(users.find((u) => u.username === username)?.enabled).toBe(false);
    return `disable ${username}`;
  },
};

/** A disabled account deleted, found under the Disabled chip. */
const deleteAccount: Move = {
  name: 'delete-account',
  weight: (w) => ([...w.accounts.values()].some((e) => !e) ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const username = rng.pick([...world.accounts].filter(([, e]) => !e).map(([u]) => u));
    await openAdmin(page, 'Accounts');
    await page
      .getByRole('group', { name: 'Filter accounts by state' })
      .getByRole('button', { name: /^Disabled/ })
      .click();
    await accountRow(page, displayed(username)).getByRole('button', { name: 'Manage' }).click();
    await page.getByRole('button', { name: 'Delete account' }).click();
    await page
      .getByRole('dialog', { name: 'delete account' })
      .getByRole('button', { name: 'Delete account' })
      .click();
    await expect(page.getByRole('status')).toHaveText('account deleted');
    await expect(accountRow(page, displayed(username))).toHaveCount(0);
    world.accounts.delete(username);
    const users: Account[] = await (await j.truth()).get('/api/accounts').then((a) => a.accounts);
    expect(users.some((u) => u.username === username)).toBe(false);
    return `delete ${username}`;
  },
};

const addKeyAccount: Move = {
  name: 'add-key-account',
  leadsTo: ['revoke-key', 'change-access'],
  weight: (w) => (w.password && w.keyAccounts.size < 2 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = `key-account-${world.made++}`;
    const days = rng.pick([null, 1, 30, 90]);
    await openAdmin(page, 'Accounts');
    await page.getByRole('button', { name: '+ Add account' }).click();
    const dialog = page.getByRole('dialog', { name: 'new account' });
    await dialog.getByRole('button', { name: 'Key' }).click();
    await dialog.getByRole('textbox', { name: /^Display name\b/ }).fill(name);
    const access = await chooseAccess(j, dialog);
    const administrator = access.includes('administrator');
    await dialog.getByRole('button', { name: 'Add' }).click();
    await expect(dialog).toHaveCount(0);

    // The new account's row opens on its own, and a key is made there.
    await page.getByRole('button', { name: '+ New key' }).click();
    await page.getByRole('textbox', { name: /^Label\b/ }).fill('journey');
    // The form starts at 90.
    if (days !== 90)
      await page.getByRole('spinbutton', { name: /^Expires in \(days\)/ }).fill(String(days ?? ''));
    await page.getByRole('button', { name: 'Create key' }).click();
    const handover = page.locator('section.handover').filter({ hasText: name });
    await expect(handover.getByText('it is shown only once')).toBeVisible();
    const key = (await handover.locator('.secret code').innerText()).trim();
    await handover.getByRole('button', { name: 'Done' }).click();
    await expect(handover).toHaveCount(0);
    world.keyAccounts.set(name, key);

    const accounts: Account[] = await (
      await j.truth()
    )
      .get('/api/accounts')
      .then((a) => a.accounts);
    const made = accounts.find((a) => a.displayName === name)!;
    expect(made).toMatchObject({ authSource: 'key', roles: access, keys: [{ label: 'journey' }] });
    const [held] = made.keys!;
    expect(held.expiresAt).toBe(days === null ? null : held.createdAt + days * DAY_MILLIS);
    // The accounts are the administrator's alone; a role reads no more than shared.
    expect(await withKey(leader, key, 'GET', '/api/accounts')).toBe(administrator ? 200 : 403);
    const lasts = days === null ? 'never expires' : `expires in ${days} days`;
    return `add key account ${name}, ${said(access)}, with a key that ${lasts}`;
  },
};

const revokeKey: Move = {
  name: 'revoke-key',
  weight: (w) => ([...w.keyAccounts.values()].some((k) => k) ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick([...world.keyAccounts].filter(([, k]) => k).map(([n]) => n));
    const key = world.keyAccounts.get(name)!;
    await openAdmin(page, 'Accounts');
    await accountRow(page, name).getByRole('button', { name: 'Manage' }).click();
    await page
      .getByRole('table', { name: 'Keys' })
      .getByRole('row')
      .filter({ hasText: 'journey' })
      .getByRole('button', { name: 'Revoke' })
      .click();
    await page
      .getByRole('dialog', { name: 'revoke key' })
      .getByRole('button', { name: 'Revoke key' })
      .click();
    await expect(page.getByRole('status')).toHaveText('key revoked');
    world.keyAccounts.set(name, null);
    const accounts: Account[] = await (
      await j.truth()
    )
      .get('/api/accounts')
      .then((a) => a.accounts);
    expect(accounts.find((a) => a.displayName === name)?.keys).toEqual([]);
    expect(await withKey(leader, key, 'GET', '/api/accounts')).toBe(403);
    return `revoke ${name}'s key`;
  },
};

/** A local or key account the journey made, changed to hold something else, and the leader holds it. */
const changeAccess: Move = {
  name: 'change-access',
  weight: (w) => (w.accounts.size + w.keyAccounts.size > 0 ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const name = rng.pick([
      ...[...world.accounts.keys()].map((u) => ({ local: true, name: u })),
      ...[...world.keyAccounts.keys()].map((n) => ({ local: false, name: n })),
    ]);
    await openAdmin(page, 'Accounts');
    const row = accountRow(page, name.local ? displayed(name.name) : name.name);
    await row.getByRole('button', { name: 'Manage' }).click();
    await page.getByRole('button', { name: 'Change access' }).click();
    const form = page.locator('tr.fold form');
    const access = await chooseAccess(j, form);
    await form.getByRole('button', { name: 'Save access' }).click();
    await expect(form).toHaveCount(0);
    const accounts: Account[] = await (
      await j.truth()
    )
      .get('/api/accounts')
      .then((a) => a.accounts);
    const changed = accounts.find((a) =>
      name.local ? a.username === name.name : a.displayName === name.name,
    );
    expect(changed).toMatchObject({ roles: access });
    const key = name.local ? null : world.keyAccounts.get(name.name);
    if (key) {
      const expected = access.includes('administrator') ? 200 : 403;
      expect(await withKey(leader, key, 'GET', '/api/accounts')).toBe(expected);
    }
    return `change ${name.name} to ${said(access)}`;
  },
};

/** Admin › Accounts searched and filtered by sign-in, and the roster shows what the leader's answer does. */
const findAccount: Move = {
  name: 'find-account',
  weight: (w) => (w.password && w.accounts.size + w.keyAccounts.size > 0 ? 1 : 0),
  run: async (j) => {
    const { page, rng } = j;
    await openAdmin(page, 'Accounts');
    const accounts: (Account & { providerLogin?: string })[] = await (
      await j.truth()
    )
      .get('/api/accounts')
      .then((a) => a.accounts);
    const kinds = { local: 'Password', oidc: 'SSO', key: 'Key' } as const;
    const kind = rng.pick([null, 'local', 'oidc', 'key'] as const);
    const named = rng.pick(accounts);
    const query = rng.pick([
      '',
      named.displayName,
      named.username ?? named.displayName,
      named.displayName.slice(1, 4).toUpperCase(),
    ]);
    const search = page.getByRole('searchbox', { name: 'Search accounts' });
    const chips = page.getByRole('group', { name: 'Filter accounts by sign-in' });
    await search.fill(query);
    await chips
      .getByRole('button', { name: new RegExp(`^${kind === null ? 'All' : kinds[kind]}\\b`) })
      .click();
    const needle = query.trim().toLowerCase();
    const expected = accounts
      .filter((a) => kind === null || a.authSource === kind)
      .filter((a) =>
        [a.displayName, a.username, a.providerLogin].some((n) => n?.toLowerCase().includes(needle)),
      )
      .map((a) => a.displayName)
      .sort();
    const shown = page.locator('tbody tr:not(.fold) .name');
    await expect
      .poll(async () => (await shown.allInnerTexts()).map((n) => n.replace(/ · you$/, '')).sort())
      .toEqual(expected);
    if (expected.length === 0) await expect(page.getByText('No account matches.')).toBeVisible();
    // Left as found, so the next move sees every account.
    await search.fill('');
    await chips.getByRole('button', { name: /^All\b/ }).click();
    const by = kind === null ? 'every sign-in' : kinds[kind];
    return `find "${query}" among ${by}: ${expected.length} shown`;
  },
};

/** The group the journey's provider puts the one person it signs in into. */
export const PROVIDER_GROUP = 'journey-people';
/** Their other group, which gives no role until an administrator makes one from it on the roster. */
export const REVIEW_GROUP = 'journey-reviewers';
/** A group the provider puts nobody into. */
const OTHER_GROUP = 'journey-others';
/** A group no move gives a role, which the provider's person holds alone when they are refused. */
const STRANGER_GROUP = 'journey-strangers';

const LEVELS = ['viewer', 'editor', 'deployer'] as const;

type Role = { name: string; builtIn: boolean; groups: string[]; areas: Record<string, string> };

/** The open role's groups field. */
function groupsField(page: Page): Locator {
  return page.locator('tr.fold form').getByRole('textbox', { name: /^SSO groups\b/ });
}

/** Gives the role whose row is open `groups` and, unless it is the administrator role, a level in shared; saves
 * it, and checks the leader holds it. Answers what it gives. */
async function saveRole(j: Journey, name: string, groups: string[]): Promise<string> {
  const { page, rng, world } = j;
  await groupsField(page).fill(groups.join('\n'));
  const level = name === 'administrator' ? null : rng.pick(LEVELS);
  if (level !== null)
    await page.getByRole('combobox', { name: 'shared level' }).selectOption(level);
  await page.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(groupsField(page)).toHaveCount(0);
  world.roles.set(name, groups);
  const roles: Role[] = await (await j.truth()).get('/api/roles').then((a) => a.roles);
  expect(roles.find((r) => r.name === name)).toMatchObject({
    groups: [...groups].sort(),
    areas: level === null ? {} : { shared: level },
  });
  return level === null ? 'everything' : `${level} in shared`;
}

const addRole: Move = {
  name: 'add-role',
  leadsTo: ['sso-sign-in'],
  weight: (w) => (w.password && w.roles.size < 3 ? 1 : 0),
  run: async (j) => {
    const { page, world } = j;
    // The first is given by the provider's group, so the person it signs in holds it.
    const name = `role-${world.made++}`;
    const groups = world.roles.size > 1 ? [] : [PROVIDER_GROUP];
    await openAdmin(page, 'Accounts');
    await page.getByRole('link', { name: 'Roles', exact: true }).click();
    await page.getByRole('button', { name: '+ Add role' }).click();
    const dialog = page.getByRole('dialog', { name: 'new role' });
    await dialog.getByRole('textbox', { name: /^Role\b/ }).fill(name);
    await dialog.getByRole('button', { name: 'Add' }).click();
    const gives = await saveRole(j, name, groups);
    return `add role ${name}, given by ${groups.join(', ') || 'no group'}, ${gives}`;
  },
};

/** A role, the administrator role among them, given by other groups. The administrator role cannot be removed. */
const roleGroups: Move = {
  name: 'role-groups',
  leadsTo: ['sso-sign-in'],
  weight: (w) => (w.password ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const name = rng.pick([...world.roles.keys()].sort());
    const groups = [PROVIDER_GROUP, REVIEW_GROUP, OTHER_GROUP].filter(() => rng.chance(3));
    await openAdmin(page, 'Accounts');
    await page.getByRole('link', { name: 'Roles', exact: true }).click();
    await page
      .getByRole('row')
      .filter({ has: page.locator('.name').getByText(name, { exact: true }) })
      .getByRole('button', { name: 'Manage' })
      .click();
    await expect(page.getByRole('button', { name: 'Remove role' })).toHaveCount(
      name === 'administrator' ? 0 : 1,
    );
    const gives = await saveRole(j, name, groups);
    return `give ${name} to ${groups.join(', ') || 'no group'}, ${gives}`;
  },
};

const turnOnAgents: Move = {
  name: 'turn-on-agents',
  leadsTo: ['set-agent-permissions', 'set-agent-instructions', 'set-agent-sites', 'ask-agent'],
  weight: (w) => (w.password && !w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, leader, model, world } = j;
    await goto(page, leader, '#/admin/system/agents');
    await page.getByRole('switch', { name: 'AI agents enabled' }).check();
    await expect(page.getByRole('combobox', { name: /^Provider\b/ })).toHaveValue('anthropic');
    await page.getByRole('textbox', { name: /^Endpoint URL\b/ }).fill(model.base);
    await expect(page.getByRole('textbox', { name: /^Model\b/ })).toHaveValue('claude-opus-5-5');
    await page.getByRole('textbox', { name: 'API key', exact: true }).fill(MODEL_KEY);
    await page.getByRole('button', { name: 'Save', exact: true }).click();
    await expect(page.getByRole('button', { name: 'replace the API key' })).toBeVisible();
    world.agentsOn = true;
    const truth = await j.truth();
    expect((await truth.get('/api/settings/agent')).settings).toEqual({
      enabled: true,
      provider: 'anthropic',
      endpoint: model.base,
      model: 'claude-opus-5-5',
      apiKeySet: true,
      keepDays: 90,
      contextTokens: MODEL_CONTEXT,
      instructions: '',
      sites: [],
    });
    expect((await truth.get('/api/auth/session')).agents).toBe(true);
    return 'turn AI agents on';
  },
};

const setAgentPermissions: Move = {
  name: 'set-agent-permissions',
  weight: (w) => (w.password && w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, rng } = j;
    await page.getByRole('button', { name: /^signed in as / }).click();
    await page.getByRole('button', { name: 'My agent', exact: true }).click();
    await expect(page.getByRole('heading', { name: 'My agent' })).toBeVisible();
    // The journey's person is an administrator, so they are offered the administrator role for their agent, and
    // holding it leaves no levels to set.
    const administrator = page.getByRole('checkbox', { name: 'Your agent is an administrator' });
    let expected: object;
    if (rng.chance(3)) {
      await administrator.check();
      await expect(page.getByRole('combobox', { name: /^Every area\b/ })).toHaveCount(0);
      expected = { administrator: true };
    } else {
      const level = rng.pick(LEVELS);
      const shared = rng.pick(LEVELS);
      await administrator.uncheck();
      await page.getByRole('combobox', { name: /^Every area\b/ }).selectOption(level);
      await page.getByRole('combobox', { name: 'shared level' }).selectOption(shared);
      expected = { administrator: false, default: level, areas: { shared } };
    }
    // What was picked may be what is saved already, which leaves nothing to save.
    const save = page
      .getByRole('form', { name: /^Permissions\b/ })
      .getByRole('button', { name: 'Save', exact: true });
    if (await save.isVisible()) await save.click();
    await expect(save).toHaveCount(0);
    expect(await (await j.truth()).get('/api/me/agent-permissions')).toMatchObject({
      ok: true,
      errors: [],
      ...expected,
    });
    return `set my agent's permissions to ${JSON.stringify(expected)}`;
  },
};

const setAgentInstructions: Move = {
  name: 'set-agent-instructions',
  weight: (w) => (w.password && w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, rng } = j;
    await page.getByRole('button', { name: /^signed in as / }).click();
    await page.getByRole('button', { name: 'My agent', exact: true }).click();
    const form = page.getByRole('form', { name: 'Instructions' });
    const text = `Name each new source after team ${rng.below(1_000_000)}.`;
    await form.getByRole('textbox', { name: /^Yours\b/ }).fill(text);
    const save = form.getByRole('button', { name: 'Save', exact: true });
    await save.click();
    await expect(save).toHaveCount(0);
    expect(await (await j.truth()).get('/api/me/agent-instructions')).toMatchObject({
      instructions: text,
    });
    return `tell my agent: ${text}`;
  },
};

const setAgentSites: Move = {
  name: 'set-agent-sites',
  weight: (w) => (w.password && w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng } = j;
    await goto(page, leader, '#/admin/system/agents');
    const sites = page.getByRole('group', { name: /^Sites agents may read\b/ });
    const remove = sites.getByRole('button', { name: 'remove' });
    const settings = async () => (await (await j.truth()).get('/api/settings/agent')).settings;
    // An earlier such move may have listed a site.
    const { sites: before } = await settings();
    await expect(remove).toHaveCount(before.length);
    for (let i = 0; i < before.length; i++) await remove.first().click();
    const name = `site-${rng.below(1_000_000)}.example.com`;
    await sites.getByRole('button', { name: '+ site' }).click();
    await sites.getByRole('textbox', { name: 'site' }).fill(name);
    const save = page.getByRole('button', { name: 'Save', exact: true });
    await save.click();
    // Save is off while it saves too, so the page does not tell when the leader has the site.
    await expect.poll(async () => (await settings()).sites).toEqual([name]);
    await expect(save).toBeDisabled();
    return `let agents read ${name}`;
  },
};

/** The leader keeps the administrator's conversations the world says they have. */
async function conversationsAsKept(j: Journey) {
  const listed: { conversations: { title: string }[] } = await (
    await j.truth()
  ).get('/api/agent/conversations');
  expect(listed.conversations.map((c) => c.title).sort()).toEqual(
    [...j.world.conversations].sort(),
  );
}

const askAgent: Move = {
  name: 'ask-agent',
  leadsTo: ['delete-conversation', 'ask-agent-in-panel', 'restart-conversation'],
  weight: (w) => (w.password && w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, model, rng, world } = j;
    await openAgent(page);
    const going = world.conversations.length > 0 && rng.chance(2);
    const title = going ? rng.pick(world.conversations) : `Question ${world.made++}`;
    if (going) await openConversation(page, title);
    else await page.getByRole('link', { name: 'New conversation' }).click();
    const answer = `Answer ${world.made++}`;
    model.answer([request('GET', '/api/me/agent-permissions')], [say(answer)]);
    const picked = rng.chance(2) ? await pickModel(page, rng) : null;
    await page.getByRole('textbox', { name: 'Message' }).fill(going ? 'And then?' : title);
    const before = model.asked.length;
    await page.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(page.getByText(answer)).toBeVisible();
    if (picked) {
      const sent = model.asked[before] as { model?: string; output_config?: { effort?: string } };
      expect([sent.model, sent.output_config?.effort]).toEqual([picked.model, picked.effort]);
    }
    await expect(
      page.getByRole('button', { name: /^GET \/api\/me\/agent-permissions/ }).last(),
    ).toContainText('200');
    if (!going) world.conversations.push(title);
    world.restarted = world.restarted.filter((t) => t !== title);
    await conversationsAsKept(j);
    return going ? `ask my agent more in ${title}` : `ask my agent ${title}`;
  },
};

const askAgentInPanel: Move = {
  name: 'ask-agent-in-panel',
  weight: (w) => (w.password && w.agentsOn ? 1 : 0),
  run: async (j) => {
    const { page, leader, model, rng, world } = j;
    await goto(page, leader, rng.pick(['#/build/sources', '#/map', '#/admin/system/agents']));
    const chip = page.getByRole('button', { name: 'Agent panel', exact: true });
    if ((await chip.getAttribute('aria-pressed')) !== 'true') await chip.click();
    const panel = page.getByRole('complementary', { name: 'Agent' });
    const going = world.conversations.length > 0 && rng.chance(2);
    const title = going ? rng.pick(world.conversations) : `Question ${world.made++}`;
    const conversation = panel.getByRole('combobox', { name: 'Conversation' });
    if (!world.conversations.length) await expect(conversation).toBeDisabled();
    else await conversation.selectOption({ label: going ? title : 'New conversation' });
    const answer = `Answer ${world.made++}`;
    model.answer([say(answer)]);
    const box = panel.getByRole('textbox', { name: 'Message' });
    await box.fill(going ? 'And here?' : title);
    await box.press('Enter');
    await expect(panel.getByText(answer)).toBeVisible();
    if (!going) world.conversations.push(title);
    world.restarted = world.restarted.filter((t) => t !== title);
    await conversationsAsKept(j);
    if (rng.chance(2)) {
      await panel.getByRole('button', { name: 'Close the agent panel' }).click();
      await expect(panel).toHaveCount(0);
    }
    return going
      ? `ask my agent more in ${title}, in the panel`
      : `ask my agent ${title}, in the panel`;
  },
};

const restartConversation: Move = {
  name: 'restart-conversation',
  weight: (w) =>
    w.password && w.agentsOn && w.conversations.some((t) => !w.restarted.includes(t)) ? 1 : 0,
  run: async (j) => {
    const { page, model, rng, world } = j;
    const title = rng.pick(world.conversations.filter((t) => !world.restarted.includes(t)));
    await openAgent(page);
    await openConversation(page, title);
    // The conversation, once read, lays its composer out anew, and the gauge with it.
    await settled(page);
    const summarize = rng.chance(2);
    const summary = `Summary ${world.made++}`;
    if (summarize) model.answer([say(summary)]);
    const before = model.asked.length;
    // An earlier one stays on the page, so the new one is told by the count.
    const done = page.getByText(summarize ? /^Summarized\./ : /^Cleared\./);
    const earlier = await done.count();
    await openRowMenu(page, /^Context \d+% full$/);
    await page
      .getByRole('button', { name: summarize ? 'Summarize now' : 'Clear', exact: true })
      .click();
    if (summarize) {
      await expect(done).toHaveCount(earlier + 1);
      const asked = JSON.stringify(model.asked[before].messages.at(-1));
      expect(asked).toContain('Summarize the conversation');
    } else {
      await page
        .getByRole('dialog', { name: 'clear context' })
        .getByRole('button', { name: 'Clear', exact: true })
        .click();
      await expect(done).toHaveCount(earlier + 1);
      expect(model.asked.length).toBe(before);
    }
    world.restarted.push(title);
    return summarize ? `summarize ${title} for my agent` : `clear what my agent reads of ${title}`;
  },
};

const deleteConversation: Move = {
  name: 'delete-conversation',
  weight: (w) => (w.password && w.agentsOn && w.conversations.length > 0 ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    const title = rng.pick(world.conversations);
    await openAgent(page);
    await openConversation(page, title);
    await page.getByRole('button', { name: 'Delete conversation' }).click();
    await page
      .getByRole('dialog', { name: 'delete conversation' })
      .getByRole('button', { name: 'Delete', exact: true })
      .click();
    world.conversations = world.conversations.filter((t) => t !== title);
    world.restarted = world.restarted.filter((t) => t !== title);
    await expect(conversationLink(page, title)).toHaveCount(0);
    await conversationsAsKept(j);
    return `delete my conversation ${title}`;
  },
};

const setUpSso: Move = {
  name: 'set-up-sso',
  leadsTo: ['sso-sign-in', 'refused-sign-in'],
  weight: (w) => (w.password && !w.sso ? 1 : 0),
  run: async (j) => {
    const { page, leader, provider, world } = j;
    await goto(page, leader, '#/admin/accounts/oidc');
    await page.getByRole('switch', { name: 'single sign-on enabled' }).check();
    await page.getByRole('textbox', { name: /^Issuer URL\b/ }).fill(provider.base);
    await page.getByRole('textbox', { name: /^Client ID\b/ }).fill(CLIENT_ID);
    await page.getByLabel('client secret', { exact: true }).fill(CLIENT_SECRET);
    await page.getByRole('button', { name: 'Save', exact: true }).click();
    // Saved, the secret is held and offers no input to type over, only Replace.
    await expect(page.getByRole('button', { name: 'replace the client secret' })).toBeVisible();
    await expect(page.getByLabel('client secret', { exact: true })).toHaveCount(0);
    world.sso = true;
    const { settings } = await (await j.truth()).get('/api/settings/oidc');
    expect(settings).toMatchObject({
      enabled: true,
      issuer: provider.base,
      clientId: CLIENT_ID,
      clientSecretSet: true,
    });
    expect(JSON.stringify(settings)).not.toContain(CLIENT_SECRET);
    return 'set up single sign-on';
  },
};

const ssoSignIn: Move = {
  name: 'sso-sign-in',
  leadsTo: ['role-from-group'],
  weight: (w) => (w.sso && givenBy(w, [PROVIDER_GROUP, REVIEW_GROUP]).length > 0 ? 1 : 0),
  run: async (j) => {
    const { leader, browser, provider, world } = j;
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    try {
      const theirs = await context.newPage();
      await theirs.goto(leader.url);
      await theirs.getByRole('link', { name: 'Sign in with SSO' }).click();
      await expect(theirs.getByRole('button', { name: /^signed in as / })).toHaveAccessibleName(
        new RegExp(provider.person.name),
      );
    } finally {
      await context.close();
    }
    world.ssoSignedIn = true;
    const users: Account[] = await (await j.truth()).get('/api/accounts').then((a) => a.accounts);
    const person = users.find((u) => u.authSource === 'oidc');
    expect(person).toMatchObject({
      displayName: provider.person.name,
      groups: [PROVIDER_GROUP, REVIEW_GROUP],
    });
    const held = givenBy(world, [PROVIDER_GROUP, REVIEW_GROUP]);
    expect([...person!.roles].sort()).toEqual(held);
    expect(person!.access.administrator).toBe(held.includes('administrator'));
    return `${provider.person.name} signs in through the provider`;
  },
};

/** The provider's person is turned away while their groups give no role, and an administrator reads why. They hold
 * only a group no role is given by, so whatever roles the journey has made, nothing lets them in. */
const refusedSignIn: Move = {
  name: 'refused-sign-in',
  weight: (w) => (w.sso && !w.refusalSeen ? 1 : 0),
  run: async (j) => {
    const { page, leader, browser, provider, world } = j;
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    const groups = provider.person.groups;
    provider.person.groups = [STRANGER_GROUP];
    try {
      const theirs = await context.newPage();
      await theirs.goto(leader.url);
      await theirs.getByRole('link', { name: 'Sign in with SSO' }).click();
      await expect(theirs.getByText('single sign-on refused that account')).toBeVisible();
    } finally {
      provider.person.groups = groups;
      await context.close();
    }
    await openAdmin(page, 'Accounts');
    await page.getByRole('link', { name: 'Roles', exact: true }).click();
    await page.getByRole('button', { name: 'Refused sign-ins' }).click();
    const row = page.getByRole('row').filter({ hasText: 'an OIDC sign-in was refused' }).first();
    // The leader's own logs reach the page on its next pass, so the page is read again until they do.
    await expect(async () => {
      await page.reload();
      await expect(row).toBeVisible({ timeout: 1000 });
    }).toPass({ timeout: 60_000 });
    await row.getByRole('button', { name: /^\d+ fields?$/ }).click();
    await expect(row).toContainText(STRANGER_GROUP);
    world.refusalSeen = true;
    return `${provider.person.name} is refused, and the logs name their groups`;
  },
};

/** A role made from a group the roster shows the person holds and no role lists yet, given by that group. */
const roleFromGroup: Move = {
  name: 'role-from-group',
  leadsTo: ['sso-sign-in'],
  weight: (w) =>
    w.ssoSignedIn && !w.roles.has(REVIEW_GROUP) && givenBy(w, [REVIEW_GROUP]).length === 0 ? 1 : 0,
  run: async (j) => {
    const { page } = j;
    await openAdmin(page, 'Accounts');
    await page
      .getByRole('navigation', { name: 'Accounts' })
      .getByRole('link', { name: 'Accounts', exact: true })
      .click();
    await page.getByRole('button', { name: `+ ${REVIEW_GROUP}` }).click();
    await expect(page.getByRole('link', { name: 'Roles', exact: true })).toHaveAttribute(
      'aria-current',
      'page',
    );
    await expect(groupsField(page)).toHaveValue(REVIEW_GROUP);
    const gives = await saveRole(j, REVIEW_GROUP, [REVIEW_GROUP]);
    return `make the role ${REVIEW_GROUP} from the roster, ${gives}`;
  },
};

const sessions: Move = {
  name: 'sessions',
  weight: (w) => (w.password ? 1 : 0),
  run: async (j) => {
    const { page, rng, world } = j;
    await openAdmin(page, 'System');
    await page.getByRole('link', { name: 'Sessions', exact: true }).click();
    const idle = page.getByLabel('Idle timeout');
    const maximum = await page.getByLabel('Maximum session age').inputValue();
    const save = page.getByRole('button', { name: 'Save sessions' });
    let drew = '';
    if (rng.chance(2)) {
      // Longer than the maximum age, in whichever unit the form shows each.
      await idle.fill(String(Number(maximum) * 100_000));
      await expect(page.getByRole('alert')).toHaveText(
        'An idle timeout longer than the maximum session age could never be reached.',
      );
      await expect(save).toBeDisabled();
      await page.getByRole('button', { name: 'Discard' }).click();
      drew = ', an impossible one refused first';
    }
    // Never shorter than it was, so the journey's own session does not idle out, and short of the maximum age.
    const before = await (await j.truth()).get('/api/settings/sessions');
    const unit = before.idleSeconds / Number(await idle.inputValue());
    const value = Math.min(
      Number(await idle.inputValue()) + 1 + rng.below(5),
      Math.floor((before.absoluteSeconds - 1) / unit),
    );
    await idle.fill(String(value));
    await save.click();
    await expect(page.getByRole('status')).toHaveText(
      'saved -- these apply to every session on the next request it makes',
    );
    const after = await (await j.truth()).get('/api/settings/sessions');
    expect(after.idleSeconds).toBe(value * unit);
    world.idle = after.idleSeconds;
    return `idle timeout ${after.idleSeconds}s${drew}`;
  },
};

/** The workers keep reporting to the leader through its changed certificate. */
async function fleetStillHeard(j: Journey) {
  const { page, world } = j;
  if (heartbeating(world).length) await openAdmin(page, 'Workers');
  for (const name of heartbeating(world)) await workerRow(page, name, 'Heartbeating');
}

const uploadCertificate: Move = {
  name: 'upload-certificate',
  weight: (w) => (w.password && !w.supplied ? 1 : 0),
  leadsTo: ['withdraw-certificate'],
  run: async (j) => {
    const pki = j.fleet.externalPki();
    j.world.certificates.set(await switchToUploaded(j.page, pki), pki);
    j.world.supplied = true;
    const { supplied, rotation } = await (await j.truth()).get('/api/settings/tls');
    expect({ supplied, rotation }).toEqual({ supplied: true, rotation: null });
    await fleetStillHeard(j);
    return `switch to an uploaded certificate, with ${heartbeating(j.world).length} workers following`;
  },
};

const withdrawCertificate: Move = {
  name: 'withdraw-certificate',
  weight: (w) => (w.supplied ? 1 : 0),
  run: async (j) => {
    await switchToLeaderIssued(j.page);
    j.world.supplied = false;
    j.world.acme = false;
    const { supplied, rotation } = await (await j.truth()).get('/api/settings/tls');
    expect({ supplied, rotation }).toEqual({ supplied: false, rotation: null });
    await fleetStillHeard(j);
    return `switch back to the leader's own certificate, with ${heartbeating(j.world).length} workers following`;
  },
};

/** The name the fleet reaches the leader by, which the authority must reach it by too. */
const LEADER_NAME = '127.0.0.1';

const orderAcme: Move = {
  name: 'order-acme',
  weight: (w) => (w.password && !w.supplied ? 1 : 0),
  leadsTo: ['renew-acme', 'acme-new-root', 'withdraw-certificate'],
  run: async (j) => {
    await switchToAcme(j.page, j.authority, [LEADER_NAME]);
    j.world.supplied = true;
    j.world.acme = true;
    j.world.ordered = true;
    const { source, rotation, served } = await (await j.truth()).get('/api/settings/tls');
    expect({ source, rotation }).toEqual({ source: 'acme', rotation: null });
    expect(served.names).toContain(LEADER_NAME);
    await fleetStillHeard(j);
    return `order a certificate over ACME, with ${heartbeating(j.world).length} workers following`;
  },
};

const renewAcmeCertificate: Move = {
  name: 'renew-acme',
  weight: (w) => (w.acme ? 1 : 0),
  run: async (j) => {
    const challenge = j.rng.pick(['TLS-ALPN-01', 'HTTP-01'] as const);
    const before = await (await j.truth()).get('/api/settings/tls');
    await renewAcme(j.page, challenge);
    const after = await (await j.truth()).get('/api/settings/tls');
    expect(after.source).toBe('acme');
    expect(after.served.fingerprint).not.toBe(before.served.fingerprint);
    expect(after.authority.fingerprint).toBe(before.authority.fingerprint);
    await fleetStillHeard(j);
    return `renew the ACME certificate over ${challenge}`;
  },
};

const acmeDns01Refused: Move = {
  name: 'acme-dns-01-refused',
  weight: (w) => (w.acme ? 1 : 0),
  run: async (j) => {
    const before = await (await j.truth()).get('/api/settings/tls/acme');
    await refuseDns01(j.page, `cf-${j.rng.below(1_000_000)}`, LEADER_NAME);
    // Refused whole: neither the challenge nor the token was stored.
    expect(await (await j.truth()).get('/api/settings/tls/acme')).toEqual(before);
    return `DNS-01 refused for ${LEADER_NAME}, an IP address`;
  },
};

const acmeUnderNewRoot: Move = {
  name: 'acme-new-root',
  weight: (w) => (w.acme ? 1 : 0),
  run: async (j) => {
    const before = await (await j.truth()).get('/api/settings/tls');
    await acmeNewRoot(j.page, j.authority);
    const after = await (await j.truth()).get('/api/settings/tls');
    expect({ source: after.source, rotation: after.rotation }).toEqual({
      source: 'acme',
      rotation: null,
    });
    expect(after.authority.fingerprint).not.toBe(before.authority.fingerprint);
    await fleetStillHeard(j);
    return `the authority issues under a new root, with ${heartbeating(j.world).length} workers following`;
  },
};

const refusedRemote: Move = {
  name: 'refused-remote',
  weight: (w) => (w.password ? 1 : 0),
  run: async (j) => {
    const { page, rng } = j;
    await openAdmin(page, 'System');
    await page.getByRole('link', { name: 'Git remote', exact: true }).click();
    const url = page.getByRole('textbox', { name: /^URL\b/ });
    const tried = rng.pick([
      'git@git.example.com:team/config.git',
      'ftp://git.example.com/team/config.git',
    ]);
    await url.fill(tried);
    await url.blur();
    await expect(page.getByRole('alert')).toHaveText('URL needs to start with http:// or https://');
    await expect(page.getByRole('button', { name: 'Save' })).toBeDisabled();
    await url.fill('');
    // Nothing was saved: the leader has no remote.
    const { settings } = await (await j.truth()).get('/api/settings/git-remote');
    expect(settings?.url || null).toBeNull();
    return `the git remote ${tried} is refused`;
  },
};

const closeChange: Move = {
  name: 'close-change',
  leadsTo: ['reopen-change'],
  weight: (w) => (w.change && !w.closed ? 1 : 0),
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const reason = rng.chance(2) ? `Not yet, note ${world.made++}.` : null;
    await goto(page, leader, `#/changes/review/${world.branch}`);
    if (reason) await page.getByRole('textbox', { name: 'Comment', exact: true }).fill(reason);
    await page.getByRole('button', { name: 'Close change' }).click();
    await expect(page.getByText(reason ?? /Closed without a reason/).first()).toBeVisible();
    await expect(page.getByRole('button', { name: 'Reopen change' })).toBeVisible();
    await expect(page.getByRole('button', { name: /^Approve/ })).toBeDisabled();
    world.closed = true;
    const branches: { name: string; change?: { state: string } }[] = (
      await (await j.truth()).get('/api/branches')
    ).branches;
    expect(branches.find((b) => b.name === world.branch)?.change?.state).toBe('closed');
    return `close "${world.change}"${reason ? ' with a reason' : ''}`;
  },
};

const reopenChange: Move = {
  name: 'reopen-change',
  weight: (w) => (w.closed ? 2 : 0),
  run: async (j) => {
    const { page, leader, world } = j;
    await goto(page, leader, `#/changes/review/${world.branch}`);
    await page.getByRole('button', { name: 'Reopen change' }).click();
    await expect(page.getByRole('button', { name: 'Close change' })).toBeVisible();
    world.closed = false;
    const branches: { name: string; change?: { state: string } }[] = (
      await (await j.truth()).get('/api/branches')
    ).branches;
    expect(branches.find((b) => b.name === world.branch)?.change?.state).toBe('open');
    return `reopen "${world.change}"`;
  },
};

/** Picks `name` from the branch chip, which reloads the page onto it. */
async function switchBranch(page: Page, name: string) {
  await page.getByRole('button', { name: /^Branch: / }).click();
  await page.getByRole('button', { name: new RegExp(`^${name} `) }).click();
  await expect(page.getByRole('button', { name: /^Branch: / })).toHaveAccessibleName(
    new RegExp(`^Branch: ${name}\\b`),
  );
}

/** Sets the first value of lookup table `id` on `branch`, which the page edits, and saves it there. */
async function setFirstValue(j: Journey, branch: string, id: string, value: string) {
  const { page, leader } = j;
  await goto(page, leader, '#/build/lookups');
  await page.getByRole('button', { name: new RegExp(`^${id}\\b`) }).click();
  await page.getByLabel('row 1 value').fill(value);
  await page.getByRole('button', { name: 'Save', exact: true }).click();
  await unsaved(page)();
  const res = await (await j.truth()).get(`/api/areas/shared?branch=${branch}`);
  const table = res.config.lookupTables.find((t: { id: string }) => t.id === id);
  expect(table.rows[0][1], `${id} on ${branch}`).toBe(value);
}

const bringCurrent: Move = {
  name: 'bring-current',
  // A table main runs and the open change holds both, which another change then edits under it.
  weight: (w) =>
    w.change &&
    !w.closed &&
    w.deploys[w.deploys.length - 1].config.lookups.some((t) => w.editing.lookups.includes(t))
      ? 2
      : 0,
  run: async (j) => {
    const { page, leader, rng, world } = j;
    const mine = world.branch!;
    const id = rng.pick(
      world.deploys[world.deploys.length - 1].config.lookups.filter((t) =>
        world.editing.lookups.includes(t),
      ),
    );
    const n = world.made++;
    await setFirstValue(j, mine, id, `mine-${n}`);

    // Somebody else's change to the same value goes in first.
    const theirs = `other-${n}`;
    const title = `Change ${theirs}`;
    await goto(page, leader, '#/changes');
    await page.getByPlaceholder('a name for new work').fill(theirs);
    await page.getByRole('button', { name: 'Start a branch' }).click();
    // The branch menu lists the branches as they are when it opens, so not before this one is there.
    await expect(page.getByRole('row').filter({ hasText: theirs })).toBeVisible();
    await switchBranch(page, theirs);
    await setFirstValue(j, theirs, id, `theirs-${n}`);
    await goto(page, leader, '#/build');
    await page.getByRole('button', { name: 'Open for review' }).click();
    await page.getByLabel('Title').fill(title);
    await page.getByRole('button', { name: 'Open for review' }).click();
    await expect(page.getByRole('heading', { name: title })).toBeVisible();
    const verb = world.held ? 'Approve' : 'Approve & deploy';
    await page.getByRole('button', { name: verb, exact: true }).click();
    await page
      .getByRole('dialog', { name: verb.toLowerCase(), exact: true })
      .getByRole('button', { name: verb, exact: true })
      .click();
    // The deploy itself, then the reload it ends with, can outlast the default wait on a busy machine.
    await expect(page).not.toHaveURL(/#\/changes\/review/, { timeout: 30_000 });
    world.deploys.push({
      subject: title,
      config: copy(world.deploys[world.deploys.length - 1].config),
    });
    if (!world.held) world.running = world.deploys.length - 1;

    // Back on the change, which is now behind, and whose author settles the conflict.
    await switchBranch(page, mine);
    await goto(page, leader, `#/changes/review/${mine}`);
    await expect(page.getByText('Behind main by 1 commit', { exact: true })).toBeVisible();
    await expect(page.getByRole('button', { name: /^Approve/ })).toBeDisabled();
    await page.getByRole('button', { name: 'Bring current' }).click();
    await expect(page.getByRole('heading', { name: 'Conflicts' })).toBeVisible();
    const keep = rng.pick(['main', 'work'] as const);
    await page.getByLabel('Keep').selectOption(keep);
    await page.getByRole('button', { name: 'Apply' }).click();
    await expect(page.getByText('Current with main', { exact: true })).toBeVisible();
    const res = await (await j.truth()).get(`/api/areas/shared?branch=${mine}`);
    const table = res.config.lookupTables.find((t: { id: string }) => t.id === id);
    expect(table.rows[0][1]).toBe(keep === 'main' ? `theirs-${n}` : `mine-${n}`);
    await editingIsSaved(j);
    return `"${title}" edits ${id} under "${world.change}", which keeps ${keep === 'main' ? "main's" : 'its own'}`;
  },
};

/** Seeds a run takes when nothing asks for more: one long journey, which makes only some of the moves. */
export const JOURNEY_SEEDS = 1;

/** Every move. */
export const MOVES: readonly Move[] = [
  firstStart,
  signOutIn,
  enrollWorker,
  revokeWorker,
  addSource,
  routeStream,
  refusedSource,
  fillAvro,
  readColumns('Delta'),
  readColumns('Iceberg'),
  addDestination,
  duplicateDestination,
  moveSource,
  moveDestination,
  moveSample,
  addPipeline,
  exportPipeline,
  importPipeline,
  addRoute,
  addRouteToNewDestination,
  brokenRoute,
  blastRadius,
  openChange,
  comment,
  deploy,
  rowsArrive,
  pickPreset,
  rollBack,
  release,
  addSecret,
  secretFromField,
  rotateSecret,
  regenerateKey,
  addStep,
  declareFromProduction,
  writeInto,
  addReceiver,
  admitSenders,
  addOtherDestination,
  createDataStream,
  addLookup,
  addGrokPattern,
  addSchema,
  addBuiltInSchema,
  mapSchemaField,
  produceSchema,
  makeSchemaInPlace,
  fixSchemaType,
  pasteSample,
  sampleForNewSource,
  editSample,
  deleteSample,
  ...REMOVABLES.map(removeMove),
  saveOutputSample,
  capture,
  saveInputSample,
  addGroup,
  enrollInGroup,
  addAccount,
  disableAccount,
  deleteAccount,
  addRole,
  roleGroups,
  addKeyAccount,
  revokeKey,
  changeAccess,
  findAccount,
  turnOnAgents,
  setAgentPermissions,
  setAgentInstructions,
  setAgentSites,
  askAgent,
  askAgentInPanel,
  restartConversation,
  deleteConversation,
  setUpSso,
  ssoSignIn,
  refusedSignIn,
  roleFromGroup,
  sessions,
  uploadCertificate,
  withdrawCertificate,
  orderAcme,
  renewAcmeCertificate,
  acmeDns01Refused,
  acmeUnderNewRoot,
  refusedRemote,
  closeChange,
  reopenChange,
  bringCurrent,
];

/** How much more a move the journey has not made yet, or one on the way to it, is drawn than one it has. Both
 * weigh the same, so the long way to records flowing is taken as readily as a move that is one step away. */
const UNMADE = 16;

/** Draws the next move the world allows, or `null` when none does. A move not in `made` is drawn first, and then
 * one on the way to it, so one journey of a few more moves than there are makes them all. */
export function nextMove(rng: Rng, world: World, made: ReadonlySet<string>): Move | null {
  const byName = new Map(MOVES.map((m) => [m.name, m]));
  const toward = (m: Move, seen = new Set<string>()): boolean =>
    (m.leadsTo ?? []).some((n) => {
      if (seen.has(n)) return false;
      seen.add(n);
      return !made.has(n) || toward(byName.get(n)!, seen);
    });
  const offered = MOVES.flatMap((m) =>
    Array<Move>(m.weight(world) * (!made.has(m.name) || toward(m) ? UNMADE : 1)).fill(m),
  );
  return offered.length ? rng.pick(offered) : null;
}
