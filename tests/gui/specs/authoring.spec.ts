// The data analyst's stories (A1-A10 in docs/user-stories.md): samples, the schema a sample proposes, where a sample
// is thin, a route preview, samples locked as tests, bad rows, lookup tables, and sources and destinations from a
// form. Each test drives the real binary through the GUI from an empty data directory; `api` only arranges what a
// test is not about.
//
// A fresh browser edits branch `work` in the `shared` scope, which is where `api` arranges things too.
import {
  test,
  expect,
  goto,
  settled,
  signedIn,
  signInThroughGui,
  watchRequests,
  type Api,
  type Leader,
} from '../fleet';
import { DELTA_BUCKET, DELTA_LOCATION, FakeS3, ICEBERG_BUCKETS, ORDERS_FIELDS } from '../buckets';
import { pasted, recordsOf } from '../samples';
import { openRowMenu } from '../moves/admin';
import { drag } from '../moves/docs';
import { saveAndWait } from '../moves/save';
import { openSettings, pill, pillDests, routeFrom, showExceptions } from '../moves/routes';
import { REPO } from '../demo';
import { onScreen } from '../onscreen';
import { freePort } from '../ports';
import type { Download, Locator, Page, Request } from '@playwright/test';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { execFileSync } from 'node:child_process';
import { gunzipSync } from 'node:zlib';
import { choicesOf, pick } from '../pick';

const ON = '?branch=work';
const MMDB_FIXTURE = path.join(REPO, 'src/lookup/test-data/test-city.mmdb');

/** Captures three records in the open capture dialog and saves them as the sample `name`. */
async function captureThree(page: Page, name: string, enter = false) {
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('spinbutton', { name: 'records' }).fill('3');
  await dialog.getByRole('spinbutton', { name: 'seconds' }).fill('60');
  await dialog.getByRole('button', { name: 'Start' }).click();
  const capture = page.getByRole('dialog', { name: /^Captured (from|at) / });
  await expect(capture).toBeVisible({ timeout: 90_000 });
  await expect(capture.getByText(/3\s*of 3/)).toBeVisible();
  await capture.getByLabel('Save as').fill(name);
  // Enter in the name saves, though the window's primary is Use these records.
  if (enter) await capture.getByLabel('Save as').press('Enter');
  else await capture.getByRole('button', { name: 'Save sample' }).click();
  await expect(capture).toBeHidden();
}

/** Opens the form of a new `kind` destination from the Destinations page, and answers its dialog. */
async function newDestination(page: Page, leader: Leader, kind: string): Promise<Locator> {
  await goto(page, leader, '#/build/destinations');
  await expect(page.getByRole('heading', { name: 'Destinations' })).toBeVisible();
  await page.getByRole('button', { name: '+ Add destination' }).click();
  const dialog = page.getByRole('dialog');
  await dialog.getByRole('button', { name: kind, exact: true }).click();
  return dialog;
}

// A1, a sample that no longer loads -- written in a shape this build does not read -- is not lost from view.
test('A1: a sample that does not load is listed on the Samples page and can be deleted', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/samples/old${ON}`, {
    id: 'old',
    name: 'old',
    ...pasted([{ a: 1 }]),
  });
  // Rewritten straight into the leader's repository, since no route saves a sample it cannot read.
  const clone = fs.mkdtempSync(path.join(os.tmpdir(), 'old-sample-'));
  const git = (...args: string[]) =>
    execFileSync('git', ['-c', 'user.name=t', '-c', 'user.email=t@t', ...args], { cwd: clone });
  git(
    'clone',
    '-q',
    '-b',
    'work',
    path.join(leader.proc.dir, 'smeltr-leader-data/repos/config.git'),
    '.',
  );
  fs.writeFileSync(
    path.join(clone, 'shared/samples/old.json'),
    '{"id": "old", "name": "old", "records": ["x"]}',
  );
  git('commit', '-qam', 'an old sample');
  git('push', '-q', 'origin', 'work');
  fs.rmSync(clone, { recursive: true });

  await goto(admin, leader, '#/build');
  const unreadable = admin.getByRole('alert').filter({ hasText: 'shared/samples/old.json' });
  await expect(unreadable).toContainText('missing field columns');
  await expect(unreadable.locator('code', { hasText: 'columns' })).toBeVisible();
  await expect(unreadable.getByRole('link', { name: 'Edit' })).toBeVisible();
  await admin.screenshot({ path: 'results/unreadable-sample.png' });
  await unreadable.getByRole('link', { name: 'Edit' }).click();
  await expect(admin.getByRole('textbox')).toHaveValue(/"records": \["x"\]/);
  await admin.screenshot({ path: 'results/unreadable-sample-edit.png' });
  await admin.getByRole('link', { name: 'Back' }).click();
  await unreadable.getByRole('button', { name: 'Delete' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Delete' }).click();
  await expect(unreadable).toBeHidden();
  await expect(admin.getByText('No samples yet')).toBeVisible();
  await admin.screenshot({ path: 'results/unreadable-sample-deleted.png' });
});

// A1, real records to work from.
test('A1: a pasted sample is saved under its name and is there to come back to', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'orders-west', type: 'logs' }],
  });
  await goto(admin, leader, '#/build');
  await expect(admin.getByRole('heading', { name: 'Samples' })).toBeVisible();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Paste' }).click();
  await dialog.getByLabel('Name').fill('orders, an ordinary hour');
  await pick(dialog.getByLabel(/^Source it stands for/), 'orders-west');
  await dialog.getByLabel(/^Records/).fill('{"id":1,"total":20}\n{"id":2,"total":35}\n');
  await expect(dialog.getByText('2 records')).toBeVisible();
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toBeHidden();

  const row = admin.locator('[id^="sample-"]', { hasText: 'orders, an ordinary hour' });
  await expect(row).toContainText('orders-west');
  await expect(row.getByText('2', { exact: true })).toBeVisible();

  await admin.reload();
  await expect(
    admin.locator('[id^="sample-"]', { hasText: 'orders, an ordinary hour' }),
  ).toBeVisible();
});

// A1, a sample stands for a source made there and then, and the sample's own form keeps what was typed.
test('A1: a sample stands for a source made from its picker', async ({ admin, leader, api }) => {
  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog', { name: 'paste a sample' });
  await admin.getByRole('dialog').getByRole('button', { name: 'Paste' }).click();
  await dialog.getByLabel('Name').fill('metrics, an ordinary minute');
  await dialog.getByLabel(/^Records/).fill('{"cpu":0.5}\n');
  await pick(dialog.getByLabel(/^Source it stands for/), { label: '+ New source\u2026' });
  const made = admin.getByRole('dialog', { name: 'add source' });
  await made.getByRole('button', { name: /^Local, each worker/ }).click();
  await made.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
  const form = admin.getByRole('dialog', { name: /new smeltr metrics source/ });
  await form.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(form).toBeHidden();
  await expect(dialog.getByLabel(/^Source it stands for/)).toHaveValue('metrics-1');
  await expect(dialog.getByLabel('Name')).toHaveValue('metrics, an ordinary minute');
  // Saved there and then, as one made from a route's card is.
  const config = await api.get(`/api/areas/shared${ON}`);
  expect(config.config.sources).toContainEqual(
    expect.objectContaining({ id: 'metrics-1', type: 'metrics' }),
  );
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toBeHidden();
  await expect(
    admin.locator('[id^="sample-"]', { hasText: 'metrics, an ordinary minute' }),
  ).toContainText('metrics-1');
});

// A1, a new source is saved with the scope's others, which the dialog must have read first: saved without them, the
// scope would keep only the new one.
test('A1: a sample whose sources could not be read offers no new source', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'orders-west', type: 'logs' }],
  });
  await goto(admin, leader, '#/build');
  await expect(admin.getByRole('heading', { name: 'Samples' })).toBeVisible();
  await admin.route(/\/api\/areas\/shared\?branch=/, (route) =>
    route.fulfill({ status: 500, body: 'unavailable' }),
  );
  await admin.getByRole('button', { name: 'Add sample' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Paste' }).click();
  const standsFor = admin.getByRole('dialog').getByLabel(/^Source it stands for/);
  await expect(standsFor).toBeDisabled();
  await expect(standsFor.getByRole('option', { name: '+ New source\u2026' })).toHaveCount(0);
});

// A1, records taken away to look at elsewhere.
test("A1: a sample, and a pipeline's input and output, download as files of one record per line", async ({
  admin,
  leader,
  api,
}) => {
  const records = [{ _raw: 'GET /a 200' }, { _raw: 'GET /b 404' }, { _raw: 'GET /c 200' }];
  await api.put(`/api/areas/shared/samples/access${ON}`, {
    id: 'access',
    name: 'access log',
    ...pasted(records),
  });
  await api.put(`/api/areas/shared/pipelines/tag${ON}`, {
    id: 'tag',
    name: 'tag',
    steps: [{ type: 'eval', id: 'mark', assignments: [{ target: 'seen', expr: 'true' }] }],
  });
  const lines = async (download: Download) =>
    fs
      .readFileSync(await download.path(), 'utf8')
      .trimEnd()
      .split('\n')
      .map((line) => JSON.parse(line));

  await goto(admin, leader, '#/build');
  await openRowMenu(admin, 'More actions for access log');
  const [sample] = await Promise.all([
    admin.waitForEvent('download'),
    admin.getByRole('button', { name: 'Download', exact: true }).click(),
  ]);
  expect(sample.suggestedFilename()).toBe('access-log.ndjson');
  // Each with the instant the paste was saved at, which a preview's now() reads.
  const at = { __capture: { timestamp: expect.any(String) } };
  expect(await lines(sample)).toEqual(records.map((r) => ({ ...r, ...at })));
  // A sample gone since the page loaded downloads nothing, and the refusal is shown.
  await api.delete(`/api/areas/shared/samples/access${ON}`);
  let downloaded = false;
  admin.on('download', () => (downloaded = true));
  await openRowMenu(admin, 'More actions for access log');
  await admin.getByRole('button', { name: 'Download', exact: true }).click();
  await expect(
    admin.getByRole('alert').filter({ hasText: 'no sample by that name' }),
  ).toBeVisible();
  expect(downloaded).toBe(false);
  await api.put(`/api/areas/shared/samples/access${ON}`, {
    id: 'access',
    name: 'access log',
    ...pasted(records),
  });

  await goto(admin, leader, '#/build/pipelines/tag/for/access');
  await expect(admin.getByText('3 rows')).toBeVisible();
  // A filter leaves its rows on screen, and the output's download holds those, each with every field.
  await admin.getByRole('combobox', { name: 'Search the output' }).fill('404');
  await expect(admin.getByText('1 of 3 rows')).toBeVisible();
  const menu = admin.getByRole('button', { name: 'Save or download', exact: true });
  await menu.click();
  await expect(admin.getByRole('button', { name: /^Download input/ })).toContainText('3 records');
  const [input] = await Promise.all([
    admin.waitForEvent('download'),
    admin.getByRole('button', { name: /^Download input/ }).click(),
  ]);
  expect(input.suggestedFilename()).toBe('tag-input.ndjson');
  expect(await lines(input)).toEqual(records.map((r) => ({ ...r, ...at })));
  await menu.click();
  await expect(admin.getByRole('button', { name: /^Download output/ })).toContainText(
    'The 1 row on screen',
  );
  const [output] = await Promise.all([
    admin.waitForEvent('download'),
    admin.getByRole('button', { name: /^Download output/ }).click(),
  ]);
  expect(output.suggestedFilename()).toBe('tag-output.ndjson');
  // Each with every field, and where it came from.
  const [row] = await lines(output);
  expect(row).toMatchObject({ _raw: 'GET /b 404', seen: true, __capture: { sample: 'access' } });
  expect(await lines(output)).toHaveLength(1);
});

// A1, real records to work from.
test('A1: an uploaded file becomes a sample, one record per line', async ({
  admin,
  leader,
}, testInfo) => {
  const file = testInfo.outputPath('checkout.log');
  fs.writeFileSync(file, 'GET /cart 200\nPOST /checkout 500\n\nGET /health 200\n');

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Upload' }).click();
  await dialog.getByLabel(/^File/).setInputFiles(file);
  await expect(dialog.getByLabel('Name')).toHaveValue('checkout');
  await expect(dialog.getByText('3 records')).toBeVisible();
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toBeHidden();

  const row = admin.locator('[id^="sample-"]', { hasText: 'checkout' });
  await expect(row).toContainText('pasted');
  await expect(row.getByText('3', { exact: true })).toBeVisible();
});

// A1, real records to work from.
test("A1: a capture from smeltr's own metrics source, read by a worker, is saved as a sample", async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Capture' }).click();
  await expect(dialog.getByRole('combobox', { name: /^Capture target/ })).toHaveValue(
    'own-metrics',
  );
  await expect(dialog.getByRole('combobox', { name: /^Worker group/ })).toHaveValue('default');
  await captureThree(admin, 'worker counters', true);

  const row = admin.locator('[id^="sample-"]', { hasText: 'worker counters' });
  await expect(row).toContainText('own-metrics');
  await expect(row.getByText('3', { exact: true })).toBeVisible();
});

// A1, a viewer captures what a group runs, to look at and download. Saving it as a sample is an editor's, and the
// audit says what the capture read. The capture window is the one a pipeline editor opens: kept from the map, the
// capture is there to run a pipeline over.
test('A1: a viewer captures a deployed source from the map and downloads it', async ({
  api,
  leader,
  fleet,
  browser,
}) => {
  await api.put('/api/areas/shared/sources-and-routes?branch=arrive', {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await api.put('/api/areas/shared/pipelines/tidy?branch=arrive', {
    id: 'tidy',
    name: 'tidy',
    steps: [],
  });
  await api.openChange('arrive', 'Read own metrics');
  await api.deploy('arrive');
  await fleet.startWorker(leader, api, 'default', 'w1');
  await api.put('/api/roles/smeltr-readers', { areas: { default: 'viewer' } });
  const made = await api.post('/api/accounts', {
    authSource: 'local',
    username: 'vera',
    displayName: 'Vera Viewer',
    roles: ['smeltr-readers'],
  });
  const first = await signedIn(leader, 'vera', made.temporaryPassword);
  await first.put('/api/auth/password', { username: 'vera', newPassword: 'vera-chosen-password' });
  await first.ctx.dispose();

  const viewer = await (await browser.newContext({ ignoreHTTPSErrors: true })).newPage();
  await viewer.addInitScript(() => localStorage.setItem('smeltr-scope', 'shared'));
  await viewer.goto(leader.url);
  await signInThroughGui(viewer, 'vera', 'vera-chosen-password');
  await expect(viewer.getByRole('button', { name: 'Sign in' })).toHaveCount(0);
  // The map draws the source once the worker reports the rows no route takes.
  await goto(viewer, leader, '#/map');
  const capture = viewer.getByRole('button', { name: 'Capture', exact: true });
  await expect(async () => {
    await viewer.reload();
    await viewer.locator('a.node[title="own-metrics"]').click({ timeout: 2_000 });
    await expect(capture).toBeVisible({ timeout: 2_000 });
  }).toPass({ timeout: 60_000 });
  await capture.click();
  const form = viewer.getByRole('dialog');
  await form.getByRole('spinbutton', { name: 'records' }).fill('3');
  await form.getByRole('button', { name: 'Start' }).click();

  const captured = viewer.getByRole('dialog', { name: 'Captured from own-metrics' });
  await expect(captured).toBeVisible({ timeout: 60_000 });
  await expect(captured.getByRole('button', { name: 'Download' })).toBeVisible();
  await expect(captured.getByRole('button', { name: 'Save sample' })).toHaveCount(0);
  await expect(captured.getByLabel('Save as')).toHaveCount(0);

  // The leader writes its own logs into its store about once a second.
  const recorded = async () => {
    const { rows } = await api.get('/api/logs?class=api&type=recorded&typeExact=true&limit=1000');
    return rows.map((row: { fields: [string, { value: unknown }][] }) => {
      const field = Object.fromEntries(row.fields.map(([name, { value }]) => [name, value]));
      return `${field.action} ${field.subject}`;
    });
  };
  await expect.poll(recorded).toContain('capture-start default: source own-metrics as deployed');
  await captured.getByRole('button', { name: 'Use these records' }).click();
  await expect(captured).toBeHidden();

  await goto(viewer, leader, '#/build/pipelines/tidy');
  await viewer.getByRole('button', { name: 'Choose a sample' }).click();
  // A capture not yet saved is a sample all the same, and is listed before the saved ones.
  await expect(
    viewer.getByRole('listbox', { name: 'Samples' }).getByRole('option').first(),
  ).toContainText(/Your records\s*3 records · own-metrics · not saved/);
  // Searching by the source it was captured from finds it, as it finds a saved sample.
  await viewer.getByRole('searchbox', { name: 'Find a sample' }).fill('own-metrics');
  await expect(viewer.getByRole('option', { name: /Your records/ })).toBeVisible();

  // A viewer picks no secret, so Routes does not ask for the secrets a form may name.
  const asked: string[] = [];
  viewer.on('request', (r) => {
    if (r.url().includes('/api/secrets')) asked.push(r.url());
  });
  watchRequests(viewer);
  await goto(viewer, leader, '#/build/routes');
  await settled(viewer);
  expect(asked).toEqual([]);

  // Route a sample offers it too, first, and routes its records. No route takes own-metrics.
  await goto(viewer, leader, '#/build/routes/sample');
  await expect(viewer.getByRole('button', { name: 'Choose a sample' })).toContainText(
    'Your records',
  );
  await viewer.getByRole('button', { name: 'Run' }).click();
  await expect(viewer.locator('.tile', { hasText: 'unrouted' })).toContainText('3');
});

// A1, an author with unsaved edits in one pipeline opens another: the edits are not offered there, and are back when
// they return.
test('A1: unsaved edits stay with their pipeline when another is opened', async ({
  admin,
  api,
  leader,
}) => {
  for (const id of ['tidy', 'sort'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await goto(admin, leader, '#/build/pipelines/tidy');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('tidy');
  await name.fill('mine');
  const unsaved = admin.getByRole('button', { name: /Unsaved/ });
  await expect(unsaved).toContainText('mine');

  await goto(admin, leader, '#/build/pipelines/sort');
  await expect(name).toHaveValue('sort');
  await settled(admin);
  await expect(admin.getByRole('button', { name: 'Bring my edits back' })).toBeHidden();
  await expect(unsaved).not.toContainText('mine, mine');

  await admin.goBack();
  await expect(name).toHaveValue('mine');
});

/** Holds back each answer to a request that `match` picks. `asked` resolves once the leader has answered one.
 * `answer` lets that answer reach the page and waits for the page to take it. */
async function holdAnswers(page: Page, match: (r: Request) => boolean) {
  let release = () => {};
  let reached = () => {};
  const asked = new Promise<void>((done) => (reached = done));
  const released = new Promise<void>((done) => (release = done));
  await page.route('**/api/**', async (route) => {
    if (!match(route.request())) return route.fallback();
    const response = await route.fetch();
    reached();
    await released;
    await route.fulfill({ response });
  });
  const answer = async () => {
    const late = page.waitForEvent('requestfinished', match);
    release();
    await late;
    await settled(page);
  };
  return { asked, answer };
}

const savesPipeline = (r: Request) =>
  r.method() === 'PUT' && new URL(r.url()).pathname.includes('/pipelines/');
const readsPipeline = (id: string) => (r: Request) =>
  r.method() === 'GET' && new URL(r.url()).pathname.endsWith(`/pipelines/${id}`);

// A1, an author follows a link from a new pipeline to a saved one, and goes back before the saved one has loaded.
test('A1: a pipeline that answers late leaves the new one gone back to as it was', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
  await goto(admin, leader, '#/build/pipelines/new');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await name.fill('mine');

  const { asked, answer } = await holdAnswers(admin, readsPipeline('tidy'));
  await goto(admin, leader, '#/build/pipelines/tidy');
  await asked;
  await admin.goBack();
  await expect(name).toHaveValue('mine');
  await answer();
  await expect(name).toHaveValue('mine');

  // Saving "mine" adds a pipeline and does not overwrite "tidy".
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () =>
      (await api.get(`/api/areas/shared/pipelines${ON}`)).pipelines
        .map((p: { name: string }) => p.name)
        .sort(),
    )
    .toEqual(['mine', 'tidy']);
});

// A1, an author saves a new pipeline and opens another before the save answers: they stay on the one they opened.
for (const json of [false, true])
  test(`A1: a save that answers late${json ? ' from Raw JSON' : ''} leaves the pipeline opened since on screen`, async ({
    admin,
    api,
    leader,
  }) => {
    await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
    await goto(admin, leader, '#/build/pipelines/new');
    const name = admin.getByRole('textbox', { name: 'pipeline name' });
    await name.fill('mine');
    if (json) await admin.getByRole('button', { name: 'Raw JSON' }).click();

    const { asked, answer } = await holdAnswers(admin, savesPipeline);
    await admin.getByRole('button', { name: 'Save', exact: true }).click();
    await asked;
    await goto(admin, leader, '#/build/pipelines/tidy');
    await expect(name).toHaveValue('tidy');
    await name.fill('edited since');
    await answer();
    await expect(admin).toHaveURL(/#\/build\/pipelines\/tidy$/);
    await expect(name).toHaveValue('edited since');
  });

// A1, an author saves, types more, and opens another pipeline before the save answers: what they typed is still there
// when they come back.
for (const id of ['mine', 'new'])
  test(`A1: what is typed after saving ${id === 'new' ? 'a new' : 'a'} pipeline is kept when another is opened`, async ({
    admin,
    api,
    leader,
  }) => {
    await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
    await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'mine', steps: [] });
    await goto(admin, leader, `#/build/pipelines/${id}`);
    const name = admin.getByRole('textbox', { name: 'pipeline name' });
    await settled(admin);
    await name.fill('saved');
    const { asked, answer } = await holdAnswers(admin, savesPipeline);
    await admin.getByRole('button', { name: 'Save', exact: true }).click();
    await asked;
    await name.fill('typed since');
    await goto(admin, leader, '#/build/pipelines/tidy');
    await expect(name).toHaveValue('tidy');
    await answer();

    const { pipelines } = await api.get(`/api/areas/shared/pipelines${ON}`);
    const saved = pipelines.find((p: { name: string }) => p.name === 'saved');
    await goto(admin, leader, `#/build/pipelines/${saved.id}`);
    await expect(name).toHaveValue('typed since');
    await expect(admin.getByText('while your edits were waiting')).toHaveCount(0);
  });

// A1, an author adds a pipeline, leaves for the list before its save answers, and adds another: both are saved.
test('A1: two pipelines added one after the other are both saved', async ({
  admin,
  api,
  leader,
}) => {
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  const save = admin.getByRole('button', { name: 'Save', exact: true });
  const saved = async () =>
    (await api.get(`/api/areas/shared/pipelines${ON}`)).pipelines
      .map((p: { name: string }) => p.name)
      .sort();
  await goto(admin, leader, '#/build/pipelines/new');
  await name.fill('first');
  const { asked, answer } = await holdAnswers(admin, savesPipeline);
  await save.click();
  await asked;
  await goto(admin, leader, '#/build/pipelines');
  await answer();
  await goto(admin, leader, '#/build/pipelines/new');
  await name.fill('second');
  await save.click();
  await expect.poll(saved).toEqual(['first', 'second']);
});

// A1, an author adds a pipeline and is writing the next one when the first one's save answers: they stay on the one
// they are writing, and each is saved as its own.
for (const json of [false, true])
  test(`A1: a save that answers late${json ? ' from Raw JSON' : ''} leaves the next new pipeline as it is`, async ({
    admin,
    api,
    leader,
  }) => {
    const name = admin.getByRole('textbox', { name: 'pipeline name' });
    const save = admin.getByRole('button', { name: 'Save', exact: true });
    await goto(admin, leader, '#/build/pipelines/new');
    await name.fill('first');
    if (json) await admin.getByRole('button', { name: 'Raw JSON' }).click();
    const { asked, answer } = await holdAnswers(admin, savesPipeline);
    await save.click();
    await asked;
    await goto(admin, leader, '#/build/pipelines');
    await goto(admin, leader, '#/build/pipelines/new');
    await name.fill('second');
    await answer();
    await expect(admin).toHaveURL(/#\/build\/pipelines\/new$/);
    await expect(name).toHaveValue('second');
    await save.click();
    await expect
      .poll(async () =>
        (await api.get(`/api/areas/shared/pipelines${ON}`)).pipelines
          .map((p: { name: string }) => p.name)
          .sort(),
      )
      .toEqual(['first', 'second']);
  });

// A1, an author presses Save straight from a code field and opens another pipeline before the field's layout comes
// back: the save still goes to the pipeline it was pressed in.
test('A1: a save that waits for a layout is not written to the pipeline opened since', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, {
    id: 'mine',
    name: 'mine',
    steps: [{ type: 'code', id: 'c1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  await admin
    .locator('.card-head')
    .getByRole('button', { name: /line\(s\) of code/ })
    .click();
  await admin.locator('textarea').last().fill('x = 2;');
  const { asked, answer } = await holdAnswers(admin, (r) => r.url().endsWith('/preview/format'));
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await asked;
  await goto(admin, leader, '#/build/pipelines/tidy');
  await expect(admin.getByRole('textbox', { name: 'pipeline name' })).toHaveValue('tidy');
  await answer();
  const read = async (id: string) =>
    (await api.get(`/api/areas/shared/pipelines/${id}${ON}`)).pipeline;
  await expect.poll(async () => (await read('mine')).steps[0].body).toBe('x = 2;');
  expect(await read('tidy')).toMatchObject({ name: 'tidy', steps: [] });
});

// W9, an author comes back to a pipeline that changed since they edited it, and saves it as it is now without
// answering what to do with those edits. Coming back again does not put them on screen unasked.
test('W9: edits left unanswered do not come back after a save', async ({ admin, api, leader }) => {
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'mine', steps: [] });
  await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await goto(admin, leader, '#/build/pipelines/mine');
  await expect(name).toHaveValue('mine');
  await name.fill('old edit');
  await goto(admin, leader, '#/build/pipelines/tidy');
  await expect(name).toHaveValue('tidy');
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'theirs', steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  await expect(admin.getByText('while your edits were waiting')).toBeVisible();
  await name.fill('saved');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.', { exact: true })).toBeVisible();
  await goto(admin, leader, '#/build/pipelines/tidy');
  await expect(name).toHaveValue('tidy');
  await goto(admin, leader, '#/build/pipelines/mine');
  await expect(name).toHaveValue('saved');
});

// A1, an author's save is refused because the branch moved, after they opened another pipeline: they are still told.
test('A1: a save refused after another pipeline was opened is reported', async ({
  admin,
  api,
  leader,
}) => {
  for (const id of ['mine', 'tidy'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('mine');
  await settled(admin);
  await name.fill('edited');
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'theirs', steps: [] });
  const { asked, answer } = await holdAnswers(admin, savesPipeline);
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await asked;
  await goto(admin, leader, '#/build/pipelines/tidy');
  await expect(name).toHaveValue('tidy');
  await answer();
  await expect(admin.locator('.error-bar')).toContainText('moved');
});

// A1, an author's save is refused because the branch moved, and they open another pipeline.
test('A1: a refused save is not shown over the next pipeline', async ({ admin, api, leader }) => {
  for (const id of ['mine', 'tidy'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('mine');
  await settled(admin);
  await name.fill('edited');
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'theirs', steps: [] });
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  const refused = admin.getByText('This branch moved while you were editing.');
  await expect(refused).toBeVisible();
  await goto(admin, leader, '#/build/pipelines/tidy');
  await expect(name).toHaveValue('tidy');
  await expect(refused).toHaveCount(0);
});

// W9, a pipeline somebody else saved meanwhile. Picking a sample reads the branch where they left it, and the author's
// save is still refused. Their edit goes to a new branch.
test('W9: a save is refused where the pipeline changed, whatever was read since, and goes to a new branch', async ({
  admin,
  api,
  leader,
}) => {
  const put = (name: string) =>
    api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name, steps: [] });
  const nameOn = async (branch: string) =>
    (await api.get(`/api/areas/shared/pipelines/mine?branch=${branch}`)).pipeline.name;
  await api.put(`/api/areas/shared/samples/s1${ON}`, {
    id: 's1',
    name: 's1',
    ...pasted([{ a: 1 }]),
  });
  await put('read');
  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('read');
  await settled(admin);
  await put('theirs');
  const read = admin.waitForResponse((r) => r.url().includes('/samples/s1'));
  await admin
    .locator('.columns')
    .getByRole('button', { name: /sample/i })
    .first()
    .click();
  await admin.getByText('s1', { exact: true }).last().click();
  await read;
  await settled(admin);
  await name.fill('mine');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('This branch moved while you were editing.')).toBeVisible();
  expect(await nameOn('work')).toBe('theirs');
  await admin.getByRole('button', { name: 'Put my edit on a new branch' }).click();
  await admin.getByPlaceholder('a name for the branch').fill('fork');
  await admin.keyboard.press('Enter');
  await expect.poll(() => nameOn('fork').catch(() => '')).toBe('mine');
});

// W9, when an edit is put on a new branch, a change deployed since the edit was read shows up as a conflict.
test('W9: an edit put on a new branch does not undo a pipeline deployed since', async ({
  admin,
  api,
  leader,
}) => {
  const put = (branch: string, id: string, name: string) =>
    api.put(`/api/areas/shared/pipelines/${id}?branch=${branch}`, { id, name, steps: [] });
  await put('first', 'mine', 'read');
  await api.openChange('first', 'Add mine');
  await api.deploy('first');
  await put('work', 'beside', 'beside');
  await put('second', 'mine', 'theirs');
  await api.openChange('second', 'Rename mine');
  await api.deploy('second');

  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('read');
  await settled(admin);
  await put('work', 'beside', 'moved');
  await name.fill('edited');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await admin.getByRole('button', { name: 'Put my edit on a new branch' }).click();
  await admin.getByPlaceholder('a name for the branch').fill('fork');
  await admin.keyboard.press('Enter');
  const forked = () => api.get('/api/areas/shared/pipelines/mine?branch=fork');
  await expect.poll(async () => (await forked().catch(() => null))?.pipeline.name).toBe('edited');

  await api.openChange('fork', 'Edit mine');
  await goto(admin, leader, '#/changes/review/fork');
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeDisabled();
  await admin.getByRole('button', { name: 'Bring current' }).click();
  await expect(admin.getByRole('heading', { name: 'Conflicts' })).toBeVisible();
  const version = (side: string) => admin.getByRole('group', { name: side, exact: true });
  await expect(version('Main')).toContainText('theirs');
  await expect(version('This branch')).toContainText('edited');
});

// W9, when a branch is deployed while an author edits a pipeline on it, their edit goes to a new branch, and they choose
// between their edit and the deployed pipeline.
test('W9: an edit on a branch deployed meanwhile is put on a new branch and deploys', async ({
  admin,
  api,
  leader,
}) => {
  const put = (branch: string, name: string) =>
    api.put(`/api/areas/shared/pipelines/mine?branch=${branch}`, { id: 'mine', name, steps: [] });
  await put('work', 'read');
  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('read');
  await settled(admin);
  await api.openChange('work', 'Add mine');
  await api.deploy('work');
  await name.fill('edited');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await admin.getByRole('button', { name: 'Put my edit on a new branch' }).click();
  await admin.getByPlaceholder('a name for the branch').fill('fork');
  await admin.keyboard.press('Enter');
  const on = async (branch: string) =>
    (await api.get(`/api/areas/shared/pipelines/mine?branch=${branch}`)).pipeline?.name;
  await expect.poll(() => on('fork').catch(() => '')).toBe('edited');

  await api.openChange('fork', 'Edit mine');
  await goto(admin, leader, '#/changes/review/fork');
  await admin.getByRole('button', { name: 'Bring current' }).click();
  await expect(admin.getByRole('heading', { name: 'Conflicts' })).toBeVisible();
  await admin.getByLabel('Keep').selectOption('work');
  await admin.getByRole('button', { name: 'Apply' }).click();
  await expect(admin.getByText('Current with main', { exact: true })).toBeVisible();
  await api.deploy('fork');
  expect(await on('main')).toBe('edited');
});

// A1, an author saves a sample beside the pipeline they are editing, which moves the branch: their next save lands.
test('A1: a pipeline saves after a schema, a source, a sample and a test are saved beside it', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'read', steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('read');
  await settled(admin);
  await name.fill('mine');
  await admin.getByRole('button', { name: 'Add a schema it produces' }).click();
  const schema = admin.getByRole('dialog');
  await schema.getByRole('button', { name: 'Empty schema', exact: true }).click();
  await schema.getByLabel('id', { exact: true }).fill('made');
  await schema.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(schema).toBeHidden();
  await admin
    .locator('.columns')
    .getByRole('button', { name: /sample/i })
    .first()
    .click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Paste' }).click();
  const dialog = admin.getByRole('dialog', { name: 'paste a sample' });
  await dialog.getByLabel('Name').fill('beside');
  await dialog.getByLabel(/^Records/).fill('{"id":1}');
  await pick(dialog.getByLabel(/^Source it stands for/), { label: '+ New source\u2026' });
  const source = admin.getByRole('dialog', { name: 'add source' });
  await source.getByRole('button', { name: /^Local, each worker/ }).click();
  await source.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
  const form = admin.getByRole('dialog', { name: /new smeltr metrics source/ });
  await form.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(form).toBeHidden();
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toBeHidden();
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared/pipelines/mine${ON}`)).pipeline.name)
    .toBe('mine');
  await admin.getByRole('button', { name: 'Lock this as a test' }).click();
  const lock = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await lock.getByRole('textbox', { name: 'Name' }).fill('beside too');
  await lock.getByRole('button', { name: 'Lock' }).click();
  await expect(lock).toBeHidden();
  await name.fill('mine again');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared/pipelines/mine${ON}`)).pipeline.name)
    .toBe('mine again');
});

// W9, a schema somebody else added meanwhile stays when the author makes one from a pipeline's Produces.
test('W9: a schema made from a pipeline keeps one added since the page was read', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/samples/s1${ON}`, {
    id: 's1',
    name: 's1',
    ...pasted([{ _raw: 'x' }]),
  });
  await api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'read', steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  await expect(admin.getByRole('textbox', { name: 'pipeline name' })).toHaveValue('read');
  await settled(admin);
  await api.put(`/api/areas/shared/schemas${ON}`, [
    { id: 'theirs', fields: [{ field: 'a', type: 'str' }] },
  ]);
  const read = admin.waitForResponse((r) => r.url().includes('/samples/s1'));
  await admin
    .locator('.columns')
    .getByRole('button', { name: /sample/i })
    .first()
    .click();
  await admin.getByText('s1', { exact: true }).last().click();
  await read;
  await settled(admin);
  await admin.getByRole('button', { name: 'Add a schema it produces' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Empty schema', exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill('made');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const { config } = await api.get(`/api/areas/shared${ON}`);
  expect(config.schemas.map((s: { id: string }) => s.id).sort()).toEqual(['made', 'theirs']);
});

// W9, a pipeline somebody saved after the list was read is not filed in the older form that the list still has.
test('W9: a pipeline that changed since the list was read is not filed over', async ({
  admin,
  api,
  leader,
}) => {
  const put = (steps: object[]) =>
    api.put(`/api/areas/shared/pipelines/mine${ON}`, { id: 'mine', name: 'mine', steps });
  await put([]);
  await goto(admin, leader, '#/build/pipelines');
  await expect(admin.getByRole('link', { name: 'mine', exact: true })).toBeVisible();
  await settled(admin);
  const theirs = { type: 'code', id: 'theirs', filter: 'true', disabled: false, body: 'a = 1' };
  await put([theirs]);
  await openRowMenu(admin, 'More actions for mine');
  await admin.getByRole('button', { name: 'Folder…' }).click();
  const dialog = admin.getByRole('dialog', { name: 'folder for mine' });
  await dialog.getByRole('combobox', { name: 'folder' }).click();
  await admin.getByRole('option', { name: '+ New folder…' }).click();
  await dialog.getByRole('textbox', { name: 'new folder' }).fill('emea');
  await dialog.getByRole('button', { name: 'Set folder' }).click();
  await expect(admin.locator('.error-bar')).toContainText('moved');
  const { pipeline } = await api.get(`/api/areas/shared/pipelines/mine${ON}`);
  expect([pipeline.steps.map((s: { id: string }) => s.id), pipeline.folder]).toEqual([
    ['theirs'],
    undefined,
  ]);
});

// W9, a sample somebody saved while the author edits it keeps what they saved.
test('W9: a sample that changed since it was opened is not saved over', async ({
  admin,
  api,
  leader,
}) => {
  const put = (name: string) =>
    api.put(`/api/areas/shared/samples/s1${ON}`, { id: 's1', name, ...pasted([{ a: 1 }]) });
  await put('read');
  await goto(admin, leader, '#/build');
  await admin.getByRole('link', { name: 'read', exact: true }).click();
  await expect(admin.getByRole('group', { name: 'Records' })).toBeVisible();
  await settled(admin);
  await put('theirs');
  await admin.getByLabel('Name', { exact: true }).fill('mine');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('This branch moved while you were editing.')).toBeVisible();
  expect((await api.get(`/api/areas/shared/samples/s1${ON}`)).sample.name).toBe('theirs');
});

// A1, an author goes from a called pipeline to the pipeline that calls it. While the caller loads, the page already
// shows its name.
test('A1: a caller opened from the pipeline it calls shows its own name and runs', async ({
  admin,
  api,
  leader,
}) => {
  await api.put(`/api/areas/shared/pipelines/p1${ON}`, { id: 'p1', name: 'called', steps: [] });
  await api.put(`/api/areas/shared/pipelines/p2${ON}`, {
    id: 'p2',
    name: 'calls',
    steps: [{ type: 'call', id: 'c1', pipeline: 'p1' }],
  });
  await goto(admin, leader, '#/build/pipelines/p1');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('called');
  await settled(admin);
  const { asked, answer } = await holdAnswers(admin, readsPipeline('p2'));
  await goto(admin, leader, '#/build/pipelines/p2');
  await asked;
  await expect(admin.getByText('called', { exact: true })).toHaveCount(0);
  await answer();
  await expect(name).toHaveValue('calls');
  await expect(admin.locator('.builder').getByText('called', { exact: true })).toBeVisible();
  await expect(admin.getByText('Load failed')).toHaveCount(0);
});

// A1, an author undoes a pipeline's changes and opens another before the undo answers: they stay on the one they
// opened.
test('A1: an undo that answers late leaves the pipeline opened since on screen', async ({
  admin,
  api,
  leader,
}) => {
  for (const id of ['mine', 'tidy'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await goto(admin, leader, '#/build/pipelines/mine');
  await settled(admin);
  const { asked, answer } = await holdAnswers(admin, (r) => r.url().includes('/undo?'));
  await admin.getByRole('button', { name: 'Undo changes' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Undo changes' }).click();
  await asked;
  await goto(admin, leader, '#/build/pipelines/tidy');
  const name = admin.getByRole('textbox', { name: 'pipeline name' });
  await expect(name).toHaveValue('tidy');
  await answer();
  await expect(admin).toHaveURL(/#\/build\/pipelines\/tidy$/);
  await expect(name).toHaveValue('tidy');
});

// A1, a viewer: they capture a source feeding a pipeline from its editor's sample menu and run the pipeline over it,
// unsaved; the menu offers it again after a reload.
test('A1: a viewer runs a pipeline over a capture without saving it', async ({
  api,
  leader,
  fleet,
  browser,
}) => {
  await api.put('/api/areas/shared/sources-and-routes?branch=arrive', {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await api.put('/api/areas/shared/pipelines/tidy?branch=arrive', {
    id: 'tidy',
    name: 'tidy',
    steps: [],
  });
  await api.put('/api/areas/shared/destinations?branch=arrive', [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put('/api/areas/shared/sources-and-routes?branch=arrive', {
    routes: [
      {
        id: 'r1',
        source: 'own-metrics',
        condition: null,
        pipeline: 'tidy',
        deliver: [{ to: ['es-a'] }],
      },
    ],
  });
  await api.openChange('arrive', 'Tidy own metrics');
  await api.deploy('arrive');
  await fleet.startWorker(leader, api, 'default', 'w1');
  await api.put('/api/roles/smeltr-readers', { areas: { default: 'viewer' } });
  const made = await api.post('/api/accounts', {
    authSource: 'local',
    username: 'vera',
    displayName: 'Vera Viewer',
    roles: ['smeltr-readers'],
  });
  const first = await signedIn(leader, 'vera', made.temporaryPassword);
  await first.put('/api/auth/password', { username: 'vera', newPassword: 'vera-chosen-password' });
  await first.ctx.dispose();

  const viewer = await (await browser.newContext({ ignoreHTTPSErrors: true })).newPage();
  await viewer.addInitScript(() => localStorage.setItem('smeltr-scope', 'shared'));
  await viewer.goto(leader.url);
  await signInThroughGui(viewer, 'vera', 'vera-chosen-password');
  await expect(viewer.getByRole('button', { name: 'Sign in' })).toHaveCount(0);
  await goto(viewer, leader, '#/build/pipelines/tidy');

  await viewer.getByRole('button', { name: 'Choose a sample' }).click();
  // A viewer uses records and never saves them. A capture starts at the pipeline's own source.
  await viewer.getByRole('button', { name: 'Add sample' }).click();
  const form = viewer.getByRole('dialog');
  await form.getByRole('button', { name: 'Capture' }).click();
  await expect(form.getByRole('combobox', { name: /^Capture target/ })).toHaveValue('own-metrics');
  await form.getByRole('spinbutton', { name: 'records' }).fill('3');
  await form.getByRole('button', { name: 'Start' }).click();
  const use = viewer.getByRole('button', { name: 'Use these records' });
  await expect(use).toBeEnabled({ timeout: 60_000 });
  await expect(viewer.getByRole('button', { name: 'Save sample' })).toHaveCount(0);
  await use.click();
  await expect(viewer.getByRole('dialog')).toHaveCount(0);

  const chip = viewer.getByRole('button', { name: 'Choose a sample' });
  await expect(chip).toContainText('Your records');
  await expect(chip).toContainText('3 records', { timeout: 30_000 });
  await expect(viewer.getByRole('button', { name: 'Lock this as a test' })).toHaveCount(0);

  // Nothing was saved, and the leader still holds it for her after a reload.
  expect((await api.get('/api/areas/shared/samples')).samples).toEqual([]);
  await viewer.reload();
  await viewer.getByRole('button', { name: 'Choose a sample' }).click();
  await expect(viewer.getByRole('option', { name: /Your records/ })).toContainText('3 records');

  // A paste replaces the capture held, with no name and no save.
  await viewer.getByRole('button', { name: 'Add sample' }).click();
  await form.getByRole('button', { name: 'Paste' }).click();
  await expect(form.getByLabel('Name')).toHaveCount(0);
  await expect(form.getByRole('button', { name: 'Save sample' })).toHaveCount(0);
  await form.getByLabel(/^Records/).fill('{"id":1}\n');
  await form.getByRole('button', { name: 'Use these records' }).click();
  await expect(form).toHaveCount(0);
  await expect(chip).toContainText('Your records');
  await expect(chip).toContainText('1 record');
  expect((await api.get('/api/areas/shared/samples')).samples).toEqual([]);
});

// A1, an editor: the capture that could be saved as a sample is run over unsaved instead, and nothing is committed.
// Saved after, from the menu of the input's and the output's saves, it is the sample run over and a test may lock it.
test('A1: an editor runs a pipeline over a capture without saving it, then saves it', async ({
  api,
  leader,
  fleet,
  admin,
}) => {
  await api.put('/api/areas/shared/sources-and-routes?branch=arrive', {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await api.put('/api/areas/shared/pipelines/tidy?branch=arrive', {
    id: 'tidy',
    name: 'tidy',
    steps: [],
  });
  await api.put('/api/areas/shared/destinations?branch=arrive', [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put('/api/areas/shared/sources-and-routes?branch=arrive', {
    routes: [
      {
        id: 'r1',
        source: 'own-metrics',
        condition: null,
        pipeline: 'tidy',
        deliver: [{ to: ['es-a'] }],
      },
    ],
  });
  await api.openChange('arrive', 'Tidy own metrics');
  await api.deploy('arrive');
  await fleet.startWorker(leader, api, 'default', 'w1');
  await goto(admin, leader, '#/build/pipelines/tidy');

  await admin.getByRole('button', { name: 'Choose a sample' }).click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const form = admin.getByRole('dialog');
  await form.getByRole('button', { name: 'Capture' }).click();
  await expect(form.getByRole('combobox', { name: /^Capture target/ })).toHaveValue('own-metrics');
  await form.getByRole('spinbutton', { name: 'records' }).fill('3');
  await form.getByRole('button', { name: 'Start' }).click();
  const use = admin.getByRole('button', { name: 'Use these records' });
  await expect(use).toBeEnabled({ timeout: 60_000 });
  await expect(admin.getByRole('button', { name: 'Save sample' })).toBeEnabled();
  await use.click();
  await expect(admin.getByRole('dialog')).toHaveCount(0);

  const chip = admin.getByRole('button', { name: 'Choose a sample' });
  await expect(chip).toContainText('Your records');
  await expect(chip).toContainText('3 records', { timeout: 30_000 });
  expect((await api.get(`/api/areas/shared/samples${ON}`)).samples).toEqual([]);

  await admin.getByRole('button', { name: 'Save or download', exact: true }).click();
  await expect(admin.getByRole('button', { name: /^Save output as sample/ })).toContainText(
    /on 3 rows on screen/,
  );
  await admin.getByRole('button', { name: /^Save input as sample/ }).click();
  const saving = admin.getByRole('dialog');
  await expect(saving).toContainText('3 records');
  await saving.getByLabel('Name').fill('own metrics, captured');
  await saving.getByRole('button', { name: 'Save sample' }).click();
  await expect(saving).toHaveCount(0);

  await expect(chip).toContainText('own metrics, captured');
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeEnabled({
    timeout: 15_000,
  });
  // The output's save is there with no unsaved input beside it.
  await admin.getByRole('button', { name: 'Save or download', exact: true }).click();
  await expect(admin.getByRole('button', { name: /^Save output as sample/ })).toBeVisible();
  await expect(admin.getByRole('button', { name: /^Save input as sample/ })).toHaveCount(0);
  await admin.keyboard.press('Escape');
  const [sample] = (await api.get(`/api/areas/shared/samples${ON}`)).samples;
  expect(sample).toMatchObject({
    name: 'own metrics, captured',
    source: 'own-metrics',
    records: 3,
  });
  expect((await api.get('/api/captures/mine')).capture).toBeUndefined();
});

// A1, a source's card: one route to one destination is a line; a second destination turns it top to bottom, a [+]
// on a line writes a condition there, and a second pipeline is a second route from the same source.
test('A1: a route card turns at a second destination, takes conditions on its lines, and grows a pipeline', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 10 }],
  });
  for (const id of ['p', 'q'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, {
      id,
      name: id,
      steps: [{ type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' }, declared: [] }],
    });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await goto(admin, leader, '#/build/routes');
  await routeFrom(admin, 'own-metrics');
  const card = admin.locator('.flow[data-source="own-metrics"]');
  await pick(card.getByRole('combobox', { name: 'pipeline' }), 'p');
  await card.getByRole('button', { name: 'add a destination' }).click();
  await pick(admin.locator('.menu').getByRole('combobox'), 'es-a');
  await expect(card).toHaveClass(/\bline\b/);
  const plus = card.getByRole('button', { name: 'add a condition' });
  // One on the line into the pipeline, one on the line out of it.
  await expect(plus).toHaveCount(2);

  await plus.first().click();
  await card.getByRole('textbox', { name: 'takes rows where' }).fill('_raw != ""');
  await expect(card).toHaveClass(/\bline\b/);

  await card.getByRole('button', { name: 'add a destination' }).click();
  await pick(admin.locator('.menu').getByRole('combobox'), 'es-b');
  await expect(card).toHaveClass(/\btree\b/);
  await expect(card.locator('.pill')).toHaveCount(2);

  // The line to es-b, the second out of the pipeline, takes a condition of its own.
  await plus.nth(1).click();
  await card.getByRole('textbox', { name: 'sends rows where', exact: true }).fill('_raw != "x"');
  await admin.getByRole('heading', { name: 'Routes' }).click();

  // A second pipeline, wired from its socket's list.
  await card.getByRole('button', { name: 'add a pipeline' }).click();
  await pick(card.getByRole('combobox', { name: 'pipeline' }).last(), 'q');
  const line = card
    .locator('.pipe')
    .last()
    .getByRole('button', { name: /drag to a destination/ });
  await line.click();
  await admin.locator('.menu').getByRole('button', { name: 'es-a' }).click();

  // Its line is dragged to es-b. The browser may drag selected text instead.
  await admin.keyboard.press('ControlOrMeta+a');
  const to = (await pill(card, 'es-b').boundingBox())!;
  await drag(admin, line, to.x + to.width / 2, to.y + to.height / 2);

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared${ON}`)).config.routes.length)
    .toBe(2);
  const config = await api.get(`/api/areas/shared${ON}`);
  expect(config.config.routes).toEqual([
    expect.objectContaining({
      source: 'own-metrics',
      condition: '_raw != ""',
      pipeline: 'p',
      deliver: [{ to: ['es-a'] }, { when: '_raw != "x"', to: ['es-b'] }],
    }),
    expect.objectContaining({
      source: 'own-metrics',
      pipeline: 'q',
      deliver: [{ to: ['es-a', 'es-b'] }],
    }),
  ]);
});

// The routes, listed as Sources and Destinations are: a row per source, each pipeline beside its destinations.
test('the routes list pairs each pipeline with its destinations, finds a route by its destination, and shows its Exceptions when asked', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'm1', type: 'metrics', bucketSeconds: 10 },
      { id: 'm2', type: 'metrics', bucketSeconds: 10 },
    ],
  });
  for (const id of ['p', 'q'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
      {
        id: 'r2',
        source: 'm1',
        condition: null,
        pipeline: 'q',
        deliver: [{ to: ['es-b'] }],
        exceptions: { kinds: { Unmatched: 'drop' } },
      },
      { id: 'r3', source: 'm2', condition: null, pipeline: 'p', deliver: [{ to: ['es-b'] }] },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  const m1 = admin.locator('#route-card-m1');
  const m2 = admin.locator('#route-card-m2');
  await expect(m1).toContainText('p \u2192 es-a; q \u2192 es-b');

  const search = admin.getByRole('searchbox', { name: 'Search sources' });
  await search.fill('es-a');
  await expect(m1).toBeVisible();
  await expect(m2).toHaveCount(0);
  await search.fill('');

  // Only the route that answers anything itself shows its Exceptions unasked; asked, the other's opens.
  await m1.getByRole('button', { name: /^m1/ }).click();
  const folds = m1.getByRole('button', { name: /^Exceptions/ });
  await expect(folds).toHaveCount(1);
  const pipes = m1.locator('.box.pipe');
  await showExceptions(admin, pipes.first());
  await expect(folds).toHaveCount(2);
  await expect(m1.getByRole('radio', { name: 'parse: tag' }).first()).toBeVisible();

  // An answer of its own, unsaved, still shows once the page is left and the edit comes back with it.
  await m1.getByRole('radio', { name: 'parse: drop' }).first().click();
  await expect(admin.locator('.save-bar').getByText('Unsaved', { exact: true })).toBeVisible();
  await goto(admin, leader, '#/build/destinations');
  await goto(admin, leader, '#/build/routes');
  await expect(admin.locator('.save-bar').getByText('Unsaved', { exact: true })).toBeVisible();
  await m1.getByRole('button', { name: /^m1/ }).click();
  await expect(folds).toHaveCount(2);

  // An edit that remakes the card leaves its row open.
  await pick(pipes.first().getByRole('combobox', { name: 'pipeline' }), 'q');
  await expect(pipes.first().getByRole('combobox', { name: 'pipeline' })).toHaveValue('q');
  await expect(m1).toContainText('q \u2192 es-a; q \u2192 es-b');

  // A worker group's page lists shared/'s sources too, each with its routes in one line in the direction they run.
  await admin.getByRole('button', { name: 'Discard', exact: true }).click();
  await admin.getByRole('button', { name: 'Shared configuration', exact: true }).click();
  await admin.getByRole('button', { name: /^default/ }).click();
  await expect(m1).toContainText('p \u2014 shared \u2192 es-a; q \u2014 shared \u2192 es-b');
  await expect(m2).toContainText('p \u2014 shared \u2192 es-b');
});

// A source is one row with its routes: renamed, its routes follow it; removed, they go with it.
test('a source renamed keeps its routes, and a source removed takes its routes', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'm1', type: 'metrics', bucketSeconds: 10 },
      { id: 'm2', type: 'metrics', bucketSeconds: 10 },
    ],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
      { id: 'r2', source: 'm2', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await openSettings(admin, 'm1');
  const id = admin.getByRole('textbox', { name: 'id', exact: true });
  // A taken id is refused where it is typed.
  await id.fill('m2');
  await expect(admin.getByText('m2 is taken')).toBeVisible();
  await id.fill('metrics-a');
  await id.press('Tab');
  await expect(admin.locator('#route-card-metrics-a')).toContainText('p \u2192 es-a');
  await expect(admin.locator('#route-card-m1')).toHaveCount(0);
  // Each save leaves the routes naming only sources that exist, so no error is left on the page.
  const save = async () => {
    await saveAndWait(admin);
    await expect(admin.getByRole('alert')).toHaveCount(0);
  };
  await save();

  await openRowMenu(admin, 'More actions for m2');
  await admin.getByRole('button', { name: 'Remove', exact: true }).click();
  await save();
  const { config } = await api.get(`/api/areas/shared${ON}`);
  expect(config.sources.map((s: { id: string }) => s.id)).toEqual(['metrics-a']);
  expect(config.routes).toEqual([expect.objectContaining({ id: 'r1', source: 'metrics-a' })]);
});

// A group runs `shared/`'s routes too: each shows, read-only, in its source's row, beside the group's own.
test("shared/'s routes show read-only in their source's row, beside the group's own", async ({
  admin,
  leader,
  api,
}) => {
  const metrics = (id: string) => ({ id, type: 'metrics', bucketSeconds: 10 });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [metrics('m1'), metrics('m2'), metrics('m3')],
  });
  for (const id of ['p', 'q'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  const route = (id: string, source: string, pipeline: string) => ({
    id,
    source,
    condition: null,
    pipeline,
    deliver: [{ to: ['es-a'] }],
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [route('s1', 'm1', 'q'), route('s2', 'm2', 'q')],
  });
  await api.post(`/api/worker-groups${ON}`, { id: 'west', name: 'west', hue: null });
  await api.put(`/api/areas/west/sources-and-routes${ON}`, { routes: [route('w1', 'm1', 'p')] });
  await goto(admin, leader, '#/build/routes');
  await admin.evaluate(() => localStorage.setItem('smeltr-scope', 'west'));
  await admin.reload();
  // Every `shared/` source's row, routed or not, carries the `shared/` dot, and the dot's title begins the row's
  // name.
  const sharedRow = (id: string) =>
    admin.getByRole('button', { name: new RegExp(`^from shared/ ${id}\\b`) }).first();

  // m1 holds west's own route, editable, and shared/'s, which nothing in its card changes.
  await sharedRow('m1').click();
  const m1 = admin.locator('.flow[data-source="m1"]');
  await expect(m1).toHaveCount(2);
  await expect(m1.first()).not.toHaveAttribute('inert');
  await expect(m1.last()).toHaveAttribute('inert');
  // Inert takes its fields out of the accessibility tree, so they are found by position.
  await expect(m1.last().locator('input').nth(1)).toHaveValue(/^q\b/);

  // m2 holds only shared/'s route: its row still opens on it, and its row menu offers only Edit in shared/.
  await sharedRow('m2').click();
  await expect(admin.locator('.flow[data-source="m2"]')).toHaveAttribute('inert');
  await openRowMenu(admin, 'More actions for m2');
  await expect(admin.getByRole('button', { name: 'Edit in shared/', exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Remove', exact: true })).toHaveCount(0);
  await admin.keyboard.press('Escape');

  // m3 has no route yet: its row opens, and its first route is west's own.
  await sharedRow('m3').click();
  // m2's row stays open above, so the last `+ Add route` is m3's.
  await admin.getByRole('button', { name: '+ Add route', exact: true }).last().click();
  const m3 = admin.locator('.flow[data-source="m3"]');
  await expect(m3).toHaveCount(1);
  await expect(m3).not.toHaveAttribute('inert');
});

// A1, one route leaves a card: its pipeline's ⋯ moves it to another source, so a card a source change merged splits
// back one route at a time.
test('A1: one route of a card moves to another source and opens on its card', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'm1', type: 'metrics', bucketSeconds: 10 },
      { id: 'm2', type: 'metrics', bucketSeconds: 10 },
    ],
  });
  for (const id of ['p', 'q'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
      { id: 'r2', source: 'm1', condition: null, pipeline: 'q', deliver: [{ to: ['es-a'] }] },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  await card.locator('.pipe').last().getByRole('button', { name: 'more' }).click();
  await admin
    .locator('.menu')
    .getByRole('button', { name: /move to another source/ })
    .click();
  await pick(admin.locator('.menu').getByRole('combobox'), 'm2');

  // The route is on its own card, open, and the one it left is a line again.
  await expect(admin.locator('.flow[data-source="m2"]')).toBeVisible();
  await expect(card).toHaveClass(/\bline\b/);
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () =>
      (await api.get(`/api/areas/shared${ON}`)).config.routes.map(
        (r: { source: string }) => r.source,
      ),
    )
    .toEqual(['m1', 'm2']);
});

test('A1: a destination keeps its place when a condition is added on its line, and moves from its menu', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'p',
        deliver: [{ to: ['es-a', 'es-b'] }],
      },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  const order = () => pillDests(card);
  await expect.poll(order).toEqual(['es-a', 'es-b']);

  await card.getByRole('button', { name: 'add a condition' }).nth(1).click();
  await expect(card.getByRole('textbox', { name: 'sends rows where', exact: true })).toBeFocused();
  await admin.keyboard.type('_raw == "x"');
  await expect.poll(order).toEqual(['es-a', 'es-b']);

  await pill(card, 'es-a').getByRole('button', { name: 'more' }).click();
  await admin
    .locator('.menu')
    .getByRole('button', { name: /move right/ })
    .click();
  await expect.poll(order).toEqual(['es-b', 'es-a']);

  // The order is the rules' order, so it is saved with the route.
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared${ON}`)).config.routes[0].deliver)
    .toEqual([{ to: ['es-b'] }, { when: '_raw == "x"', to: ['es-a'] }]);
});

test("A1: a destination is picked on its pill, in the pill's place, and merges with a line that already goes there", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(
    `/api/areas/shared/destinations${ON}`,
    ['a', 'b', 'c'].map((x) => ({
      id: `es-${x}`,
      type: 'elasticsearch',
      url: 'http://127.0.0.1:9',
      defaultIndex: x,
    })),
  );
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'p',
        deliver: [{ to: ['es-a', 'es-b'] }, { when: '_raw == "x"', to: ['es-a'] }],
      },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  await expect.poll(() => pillDests(card)).toEqual(['es-a', 'es-b', 'es-a']);

  // The plain line to es-a goes to es-c instead, first as es-a was.
  await pick(card.locator('.pill').first().getByRole('combobox', { name: 'destination' }), 'es-c');
  await expect.poll(() => pillDests(card)).toEqual(['es-c', 'es-b', 'es-a']);
  // The plain line to es-b, picked as es-c, is the line es-c already has.
  await pick(pill(card, 'es-b').getByRole('combobox', { name: 'destination' }), 'es-c');
  await expect.poll(() => pillDests(card)).toEqual(['es-c', 'es-a']);

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared${ON}`)).config.routes[0].deliver)
    .toEqual([{ to: ['es-c'] }, { when: '_raw == "x"', to: ['es-a'] }]);
});

test('A1: a destination two pipelines send to has a pill under each, and a pipeline moves with its own', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  for (const id of ['p', 'q'])
    await api.put(`/api/areas/shared/pipelines/${id}${ON}`, { id, name: id, steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
      {
        id: 'r2',
        source: 'm1',
        condition: null,
        pipeline: 'q',
        deliver: [{ to: ['es-b', 'es-a'] }],
      },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  const order = () => pillDests(card);
  await expect.poll(order).toEqual(['es-a', 'es-b', 'es-a']);

  await card.locator('.pipe').first().getByRole('button', { name: 'more' }).click();
  await admin
    .locator('.menu')
    .getByRole('button', { name: /move right/ })
    .click();
  await expect.poll(order).toEqual(['es-b', 'es-a', 'es-a']);
});

test("A1: a condition's suggestions show over the destinations below it", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'p',
        deliver: [{ to: ['es-a', 'es-b'] }],
      },
    ],
  });
  // Tall enough that the list opens down, over the pills, rather than above the box.
  await admin.setViewportSize({ width: 1440, height: 1400 });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  await card.getByRole('button', { name: 'add a condition' }).nth(1).click();
  await admin.keyboard.type('tr');
  const list = card.getByRole('listbox');
  await expect(list).toBeVisible();
  // What is on top where the pill under the box sits is the list, not the pill.
  const box = await pill(card, 'es-a').boundingBox();
  const onTop = await admin.evaluate(
    ([x, y]) => !!document.elementFromPoint(x, y)?.closest('[role="listbox"]'),
    [box!.x + box!.width / 2, box!.y + box!.height / 2],
  );
  expect(onTop).toBe(true);
});

test("A1: a destination two of one pipeline's lines reach has a pill for each", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'p',
        deliver: [{ to: ['es-a'] }, { when: '_raw == "x"', to: ['es-a'] }],
      },
    ],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  await expect.poll(() => pillDests(card)).toEqual(['es-a', 'es-a']);

  // Taking off the condition's pill leaves the plain line's.
  await card.locator('.pill').nth(1).getByRole('button', { name: 'more' }).click();
  await admin
    .locator('.menu')
    .getByRole('button', { name: /remove this destination/ })
    .click();
  await expect.poll(() => pillDests(card)).toEqual(['es-a']);
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () => (await api.get(`/api/areas/shared${ON}`)).config.routes[0].deliver)
    .toEqual([{ to: ['es-a'] }, { when: '_raw == "x"', to: [] }]);
});

// A fresh install starts in Build on Routes. A source is added there, unsaved like any edit there, and a route is
// started on it.
test('A1: a source is added on Routes, and a route started on it waits for its pipeline', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/status');
  await admin.getByRole('link', { name: 'Build', exact: true }).click();
  await expect(admin).toHaveURL(/#\/build\/routes$/);
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog', { name: 'add source' });
  await dialog.getByRole('button', { name: /^Local, each worker/ }).click();
  await dialog.getByRole('button', { name: 'smeltr metrics', exact: true }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Add', exact: true }).click();
  await expect(admin.getByRole('dialog')).toBeHidden();
  await expect(admin.locator('.save-bar').getByText('Unsaved', { exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: /^metrics-1\b/ })).toContainText('not routed yet');

  await routeFrom(admin, 'metrics-1');
  const source = admin.getByRole('combobox', { name: 'from source' });
  await expect(source).toHaveValue('metrics-1');
  await expect(source).toHaveAttribute('aria-invalid', 'false');
  // A route holds Save back until its pipeline is chosen.
  const save = admin.getByRole('button', { name: 'Save', exact: true });
  const pipeline = admin.getByRole('combobox', { name: 'pipeline' });
  await expect(admin.getByText('a route from metrics-1 names no pipeline')).toBeVisible();
  await expect(pipeline).toBeEnabled();
  await expect(pipeline).toHaveAttribute('aria-invalid', 'true');
  await expect(save).toBeDisabled();
});

// A1, a source saved with no pipeline yet gets a route, and its pipeline from a capture. A capture that proposes no
// steps says why: its records arrive as fields, or no format read them. What the leader proposes is stubbed, since
// no source in the fleet sends either.
for (const [what, proposal, note] of [
  [
    'arrive as fields',
    { read: 0, of: 0, structured: true },
    'These records arrive as fields, so they need no parser.',
  ],
  [
    'are in no format it reads',
    { read: 0, of: 3, structured: false },
    'No format read nearly all of these records, so they need a parser of your own.',
  ],
] as const) {
  test(`A1: a capture whose records ${what} says so`, async ({ admin, leader, api, fleet }) => {
    await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
      sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
    });
    await fleet.startWorker(leader, api, 'default', 'w1');
    await admin.route('**/api/preview/onboard', (r) => r.fulfill({ json: proposal }));
    await goto(admin, leader, '#/build/routes');
    await routeFrom(admin, 'own-metrics');
    await pick(admin.getByRole('combobox', { name: 'pipeline' }), {
      label: '+ New pipeline\u2026',
    });

    await captureThree(admin, 'own metrics');

    await expect(admin.getByText(note)).toBeVisible();
  });
}

// A1, a source no route takes yet, routed from what it reads: the map marks it, + route opens a new route on the
// Routes page, a new pipeline is made there from a capture with its parser proposed, and each Save comes back.
test('A1: a source with no route is routed from the map, its pipeline made from a capture', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  // Deployed, so a worker runs it and reports the rows no route takes.
  await api.put(`/api/areas/shared/sources-and-routes?branch=arrive`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await api.openChange('arrive', 'Read own metrics');
  await api.deploy('arrive');
  // The browser's branch, from what is deployed.
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 2 }],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');

  // Once the worker reports rows no route takes, the map draws the source, and its panel lists the stream they
  // came under.
  const card = admin.locator('a.node[title="own-metrics"]');
  const plus = admin
    .getByRole('complementary', { name: 'own-metrics' })
    .getByRole('listitem')
    .filter({ hasText: '__smeltr_metrics' })
    .getByRole('button', { name: '+ Add route' });
  await goto(admin, leader, '#/map');
  await expect(async () => {
    await admin.reload();
    await card.click({ timeout: 2_000 });
    await expect(plus).toBeVisible({ timeout: 2_000 });
  }).toPass({ timeout: 90_000 });
  await plus.click();

  await expect(admin).toHaveURL(/#\/build\/routes\?only=/);
  const source = admin.getByRole('combobox', { name: 'from source' });
  await expect(source).toHaveValue('own-metrics');
  const pipeline = admin.getByRole('combobox', { name: 'pipeline' });
  await expect(pipeline).toHaveValue('');
  await pick(pipeline, { label: '+ New pipeline\u2026' });

  // The editor opens on a capture of the source.
  const dialog = admin.getByRole('dialog');
  await expect(dialog.getByRole('combobox', { name: /^Capture target/ })).toHaveValue(
    'own-metrics',
  );
  await expect(dialog.getByRole('combobox', { name: /^Worker group/ })).toHaveValue('default');
  await captureThree(admin, 'own metrics');

  // A metrics record is a line of JSON: a JSON Parser is proposed, and it declares no field.
  await expect(admin.getByText('3 of 3 records read as JSON')).toBeVisible();
  // Raw JSON holds what the editor made, and its Save comes back to the route as the editor's does.
  await admin.getByRole('button', { name: 'Raw JSON' }).click();
  await expect(admin.locator('textarea.json-editor')).toHaveValue(/"type": "parser"/);
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  // Save comes back to the route, the new pipeline on it.
  await expect(admin).toHaveURL(/#\/build\/routes\?only=/);
  await expect(pipeline).toHaveValue('own-metrics-parse');
  // The route's raw JSON holds the unsaved route, and its Save comes back to the map as the page's does.
  await admin.getByRole('button', { name: 'Edit routes JSON\u2026' }).click();
  await expect(admin.locator('textarea.json-editor')).toHaveValue(/"pipeline": "pipeline-/);
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  // And Save there comes back to the map. The warning stays until the route is deployed and an hour passes with
  // none of the stream's rows untaken.
  await expect(admin).toHaveURL(/#\/map/);

  const config = await api.get(`/api/areas/shared${ON}`);
  // Both ids are minted; the pipeline is named for the source.
  const made = config.config.pipelines.find(
    (p: { name: string }) => p.name === 'own-metrics-parse',
  );
  expect(made.id).toMatch(/^pipeline-/);
  expect(config.config.routes).toContainEqual(
    expect.objectContaining({
      id: expect.stringMatching(/^route-/),
      source: 'own-metrics',
      pipeline: made.id,
    }),
  );
  expect(made.steps[0]).toMatchObject({
    type: 'parser',
    input: '_raw',
    kind: { type: 'json' },
  });
  expect(made.steps[0].declared ?? []).toEqual([]);
});

test('a backlog says that it is growing only while the leader warns of it', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/default/pipelines/keep${ON}`, { id: 'keep', name: 'keep', steps: [] });
  await api.put(`/api/areas/default/sources-and-routes${ON}`, {
    sources: [{ id: 'orders', type: 'kafka', brokers: '127.0.0.1:9', topics: ['t'], groupId: 'g' }],
    routes: [{ id: 'r', source: 'orders', pipeline: 'keep', deliver: [] }],
  });
  const warnings: object[] = [];
  await admin.route('**/api/map/measurements*', async (route) => {
    const answer = await (await route.fetch()).json();
    answer.nodes = [{ group: 'default', kind: 'source', id: 'orders', lag: 1200, warnings }];
    await route.fulfill({ json: answer });
  });
  await goto(admin, leader, '#/map?group=default&kind=source&id=orders&panel=backlog');
  const panel = admin.getByRole('complementary', { name: 'orders' });
  await expect(panel.getByText('1,200 records')).toBeVisible();
  await expect(panel.getByText('growing')).toHaveCount(0);

  warnings.push({
    condition: 'lagClimbing',
    severity: 'warning',
    subjectKind: 'source',
    subjectId: 'orders',
    group: 'default',
    sinceMillis: null,
    message: 'the lag climbs',
  });
  await admin.reload();
  await expect(panel.getByText('growing', { exact: true })).toBeVisible();
});

test('a backlog says how far behind its source is, in time', async ({ admin, leader, api }) => {
  await api.put(`/api/areas/default/pipelines/keep${ON}`, { id: 'keep', name: 'keep', steps: [] });
  await api.put(`/api/areas/default/sources-and-routes${ON}`, {
    sources: [{ id: 'orders', type: 'kafka', brokers: '127.0.0.1:9', topics: ['t'], groupId: 'g' }],
    routes: [{ id: 'r', source: 'orders', pipeline: 'keep', deliver: [] }],
  });
  let reading: object = {};
  await admin.route('**/api/map/measurements*', async (route) => {
    const answer = await (await route.fetch()).json();
    answer.nodes = [{ group: 'default', kind: 'source', id: 'orders', warnings: [], ...reading }];
    await route.fulfill({ json: answer });
  });
  await goto(admin, leader, '#/map?group=default&kind=source&id=orders&panel=backlog');
  const behind = admin
    .getByRole('complementary', { name: 'orders' })
    .locator('dl', { hasText: 'Time behind' })
    .locator('dd');
  for (const [reports, says] of [
    [{}, '—'],
    [{ lag: 1200, behindMillis: 616_000 }, '10 minutes'],
    [{ lag: 2, behindMillis: 90 }, 'under a minute'],
    [{ lag: 1200 }, 'unknown'],
  ] as const) {
    reading = reports;
    await admin.reload();
    await expect(behind).toHaveText(says);
  }
});

test("the map lists a worker group's errors above its drawing", async ({ admin, leader, api }) => {
  await api.put(`/api/areas/default/sources-and-routes${ON}`, {
    sources: [
      { id: 'own-metrics', type: 'metrics', bucketSeconds: 1 },
      { id: 'orders', type: 'kafka', brokers: '', topics: ['t'], groupId: 'g' },
    ],
    routes: [],
  });
  await goto(admin, leader, '#/map');
  const band = admin.getByRole('region', { name: 'default' });
  await expect(band.getByRole('listitem')).toHaveText('source "orders" has no brokers');
  await expect(band.locator('a.node')).toHaveText([/orders/, /own-metrics/]);
});

// A1, records from a chosen point rather than only what arrives now.
test('A1: a capture of a Kafka source starts where it is asked to', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      {
        id: 'orders',
        type: 'kafka',
        brokers: '127.0.0.1:9',
        topics: ['orders'],
        groupId: 'orders',
      },
    ],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Capture' }).click();
  await expect(dialog.getByRole('combobox', { name: /^Capture target/ })).toHaveValue('orders');
  await expect(dialog.getByRole('combobox', { name: /^Worker group/ })).toHaveValue('default');
  await expect(dialog.getByText('defaults', { exact: true })).toBeVisible();
  await dialog.getByRole('button', { name: /Advanced/ }).click();
  await dialog.getByRole('combobox', { name: /^Start at/ }).selectOption('timestamp');
  const from = dialog.getByLabel(/^from/);
  const chosen = await from.inputValue();
  await from.fill('');
  await from.blur();
  await expect(from, 'a cleared time shows the time still sent').toHaveValue(chosen);
  await admin.screenshot({ path: test.info().outputPath('capture-start-cleared-time.png') });
  await dialog.getByRole('combobox', { name: /^Start at/ }).selectOption('earliest');
  await expect(dialog.getByText('changed from defaults')).toBeVisible();

  const sent = admin.waitForRequest(
    (r) => r.url().endsWith('/api/captures') && r.method() === 'POST',
  );
  await dialog.getByRole('button', { name: 'Start', exact: true }).click();
  expect((await sent).postDataJSON().start).toEqual({ type: 'earliest' });
});

// A1, a receiver that makes no records of what its senders send: a capture as sent keeps what they wrote, before any
// framing, from a worker that listens on the receiver's port itself, warns that it may hold secrets, and downloads.
test('A1: a receiver is captured as sent, warned of, and downloaded', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  const port = await freePort();
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'firewall', type: 'socketReceiver', framing: 'syslog', port, allowFrom: ['127.0.0.1'] },
    ],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Capture' }).click();
  await expect(dialog.getByRole('combobox', { name: /^Capture target/ })).toHaveValue('firewall');
  await dialog.getByRole('button', { name: /Advanced/ }).click();
  await dialog.getByRole('switch', { name: 'Capture as sent' }).check();
  await expect(dialog.getByLabel(/^Keep records where/)).toBeHidden();
  await dialog.getByLabel('records').fill('3');
  await dialog.getByRole('button', { name: 'Start', exact: true }).click();

  // What a sender wrote reaches the capture however little of it frames as syslog.
  const capture = admin.getByRole('dialog', { name: /^Captured (from|at) / });
  const sent = 'not syslog at all\0';
  const deadline = Date.now() + 60_000;
  while (!(await capture.isVisible())) {
    expect(Date.now(), 'the capture never filled').toBeLessThan(deadline);
    await send(port, sent).catch(() => {});
    await admin.waitForTimeout(250);
  }
  await expect(capture.getByText(/3\s*of 3/)).toBeVisible();
  await expect(capture.getByText(/may hold passwords or tokens/)).toBeVisible();

  const [download] = await Promise.all([
    admin.waitForEvent('download'),
    capture.getByRole('button', { name: 'Download' }).click(),
  ]);
  const lines = fs
    .readFileSync(await download.path(), 'utf8')
    .trim()
    .split('\n')
    .map((l) => JSON.parse(l));
  expect(lines).toHaveLength(3);
  expect(lines[0]._raw).toBe(sent);
  expect(lines[0].__source.remote).toBe('127.0.0.1');
  expect(lines[0].__source.transport).toBe('tcp');
});

/** Write `text` to `port` on one connection, and close it. */
async function send(port: number, text: string): Promise<void> {
  const net = await import('node:net');
  return new Promise((resolve, reject) => {
    const socket = net.connect(port, '127.0.0.1', () => socket.end(text, () => resolve()));
    socket.on('error', reject);
  });
}

// A1, at a destination: the same form, wherever it is opened, offers sources and destinations.
test('A1: a capture filter at a destination suggests what follows a dot and says when no route can use it', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-web', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'web' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'storefront', type: 'logs' }],
    routes: [
      { id: 'all', source: 'storefront', pipeline: 'orders', deliver: [{ to: ['es-web'] }] },
    ],
  });

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Capture' }).click();
  const dialog = admin.getByRole('dialog', { name: /capture/i });
  await pick(dialog.getByRole('combobox', { name: /^Capture target/ }), { label: 'es-web' });
  const filter = dialog.getByRole('textbox', { name: /Keep records where/ });
  await filter.click();
  await filter.pressSequentially('id.');
  const sign = admin.getByRole('option').filter({ hasText: 'sign()' });
  await expect(sign).toBeVisible();
  await expect(sign).not.toHaveClass(/misfit/);
  await admin.screenshot({ path: 'results/capture-filter-completions.png' });

  await filter.fill('id.toLowerCase() == "a"');
  await expect(dialog.getByText('No route can use this filter')).toBeVisible();
  await admin.screenshot({ path: 'results/capture-filter-warning.png' });
  await filter.fill('id > 1');
  await expect(dialog.getByText('No route can use this filter')).toHaveCount(0);
});

test('A1: a capture from the pipeline page can target a destination', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'storefront', type: 'logs' }],
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-web', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'web' },
  ]);

  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Capture' }).click();
  const target = dialog.getByRole('combobox', { name: /^Capture target/ });
  await expect(target).toHaveValue('storefront');
  await pick(target, { label: 'es-web' });
  await expect(admin.getByRole('dialog', { name: /capture at es-web/ })).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('capture-target-destination.png') });

  const sent = admin.waitForRequest(
    (r) => r.url().endsWith('/api/captures') && r.method() === 'POST',
  );
  await dialog.getByRole('button', { name: 'Start', exact: true }).click();
  const body = (await sent).postDataJSON();
  expect(body.destination).toBe('es-web');
  expect(body.source).toBeUndefined();
});

/** A pipeline of one JSON parser over `_raw` that declares `declared`, and a sample of `records` standing for
 * source `source`. */
async function jsonPipeline(
  api: Api,
  id: string,
  declared: { name: string; type: unknown }[],
  sample: { id: string; name: string; source?: string; records: string[] },
) {
  await api.put(`/api/areas/shared/pipelines/${id}${ON}`, {
    id,
    name: id,
    steps: [{ type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' }, declared }],
  });
  await api.put(`/api/areas/shared/samples/${encodeURIComponent(sample.id)}${ON}`, {
    id: sample.id,
    name: sample.name,
    source: sample.source,
    ...pasted(sample.records.map((raw) => ({ _raw: raw }))),
  });
}

const ORDERS = [
  '{"id":1,"total":20,"coupon":"SPRING"}',
  '{"id":2,"total":"35.50"}',
  '{"id":3,"total":12,"coupon":"SPRING"}',
];

// A1, a saved sample cut down to the records that matter, and a record fixed or added.
test('A1: a saved sample is edited on its page, and keeps where each record was read from', async ({
  admin,
  leader,
  api,
}) => {
  const read = (partition: number, offset: number, raw: string) => ({
    name: 'orders-west',
    type: 'kafka',
    topic: 'orders',
    partition,
    offset,
    bytes: btoa(raw),
  });
  await api.put(`/api/areas/shared/samples/busy-hour${ON}`, {
    id: 'busy-hour',
    name: 'orders, a busy hour',
    source: 'orders-west',
    columns: [
      { name: '_raw', type: 'str' },
      { name: '__source.topic', type: 'str' },
      { name: '__source.partition', type: 'i64' },
      { name: '__source.offset', type: 'i64' },
      { name: '__source.bytes', type: 'bytes' },
      { name: '__source.name', type: 'str' },
      { name: '__source.type', type: 'str' },
    ],
    rows: ORDERS.map((raw, i) => ({
      values: [raw, 'orders', i, 100 + i, btoa(raw), 'orders-west', 'kafka'],
    })),
  });
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' }, declared: [] }],
  });
  await api.put(`/api/areas/shared/tests/orders-parse${ON}`, {
    name: 'orders parse',
    pipeline: 'orders',
    sample: 'busy-hour',
    fields: [],
    rows: [0, 1, 2],
  });

  await goto(admin, leader, '#/build');
  await admin.getByRole('link', { name: 'orders, a busy hour', exact: true }).click();
  const records = admin.getByRole('group', { name: 'Records' });
  // Where each record was read from is a column per field, typed as the capture recorded it.
  await expect(records.getByRole('columnheader', { name: /^__source\.offset/ })).toContainText(
    'i64',
  );
  await expect(records.getByRole('row', { name: /coupon.*SPRING.*orders 0 100/ })).toBeVisible();
  await expect(admin.getByText('Lock again after saving: orders parse')).toBeVisible();

  // An expression filters the records as saved.
  const find = records.getByRole('combobox', { name: 'Search records' });
  const ticks = records.getByRole('checkbox', { name: /^Select record \d/ });
  await find.fill('__source.offset > 100');
  await expect(records.getByRole('button', { name: 'ƒ expression' })).toBeVisible();
  await expect(ticks).toHaveCount(2);
  await find.fill('');
  await expect(ticks).toHaveCount(3);

  // Keep the first and last, fix the last, and paste one more.
  await records.getByRole('checkbox', { name: 'Select record 1' }).check();
  await records.getByRole('checkbox', { name: 'Select record 3' }).check();
  await expect(records.getByText('2 of 3 selected')).toBeVisible();
  // A tick chooses a record without opening it.
  await expect(records.getByRole('textbox')).toHaveCount(0);
  await records.getByRole('button', { name: 'Keep only selected' }).click();
  await expect(records.getByRole('checkbox', { name: 'Select record 2' })).toHaveCount(0);
  // Once the draft differs from what is saved, an expression waits on the save and keeps every record.
  await find.fill('__source.offset > 100');
  await expect(
    records.getByText(
      'Not applied: an expression filters the saved sample, and you have unsaved changes.',
    ),
  ).toBeVisible();
  await expect(ticks).toHaveCount(2);
  await find.fill('');
  await records.getByRole('cell', { name: /"id":3/ }).click();
  await records.getByRole('textbox', { name: '_raw, record 3' }).fill('{"id":3,"total":13}');
  // Enter settles the cell; it does not save the sample.
  await records.getByRole('textbox', { name: '_raw, record 3' }).press('Enter');
  await expect(records).toBeVisible();
  await admin.getByLabel('Add records').fill('{"id":4,"total":1}');
  await admin.screenshot({ path: 'results/sample-edit-kafka.png', fullPage: true });
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  // The page stays open on what was saved, with what was pasted as a record of its own.
  await expect(admin.getByRole('button', { name: 'Discard' })).toBeHidden();
  await expect(admin.getByLabel('Add records')).toHaveValue('');
  await expect(records.getByRole('row', { name: /"id":4/ })).toBeVisible();
  await admin.getByRole('link', { name: 'Close' }).click();
  await expect(admin.locator('[id^="sample-"]', { hasText: 'orders, a busy hour' })).toContainText(
    '3',
  );

  const saved = (await api.get(`/api/areas/shared/samples/busy-hour${ON}`)).sample;
  // Each with the instant the sample was first saved at, which a preview's now() reads.
  const at = { __capture: { timestamp: expect.any(String) } };
  expect(recordsOf(saved)).toEqual([
    { _raw: ORDERS[0], __source: read(0, 100, ORDERS[0]), ...at },
    // The bytes a byte record is read from are the edited text.
    { _raw: '{"id":3,"total":13}', __source: read(2, 102, '{"id":3,"total":13}'), ...at },
    { _raw: '{"id":4,"total":1}', ...at },
  ]);
});

// A1, an unsaved edit of a sample is the tab's: it is there again after another page, and is never lost unsaid.
test('A1: an unsaved sample edit is kept from page to page, and asked about before it is lost', async ({
  admin,
  leader,
  api,
}) => {
  const put = (id: string, name: string) =>
    api.put(`/api/areas/shared/samples/${id}${ON}`, { id, name, ...pasted([{ _raw: 'one' }]) });
  await put('s1', 'first');
  await put('s2', 'second');
  const added = admin.getByLabel('Add records');
  const open = (name: string) => admin.getByRole('link', { name, exact: true }).click();
  const close = () => admin.getByRole('link', { name: 'Close' }).click();

  await goto(admin, leader, '#/build');
  await open('first');
  await expect(admin.getByRole('navigation', { name: 'Where you are' })).toContainText('first');
  await added.fill('two');
  await close();
  await open('second');
  await expect(added).toHaveValue('');
  await close();

  // The shell lists the edit, and its row leads back to it.
  await admin.getByRole('button', { name: /Unsaved/ }).click();
  await admin.getByRole('button', { name: /^first/ }).click();
  await expect(added).toHaveValue('two');
  await close();

  // A sample moved to another area would leave its edit behind.
  await openRowMenu(admin, 'More actions for first');
  await admin.getByRole('button', { name: /^Move to/ }).click();
  const move = admin.getByRole('dialog').getByRole('button', { name: 'Move', exact: true });
  await expect(move).toHaveAccessibleDescription('Save or discard your changes first.');
  await admin.keyboard.press('Escape');

  // Someone else saves the sample, so the page asks which to keep.
  await put('s1', 'theirs');
  await goto(admin, leader, '#/build/samples/s1');
  await expect(admin.getByText('this sample changed while your edits were waiting')).toBeVisible();
  await expect(admin.getByText('renamed from "theirs" to "first"')).toBeVisible();
  await expect(added).toHaveValue('');
  await admin.getByRole('button', { name: 'Bring my edits back' }).click();
  await expect(added).toHaveValue('two');

  // Another branch would lose the edit, so the switch asks first.
  await admin.getByRole('button', { name: /^Branch: / }).click();
  await admin.getByRole('button', { name: /^main / }).click();
  const leave = admin.getByRole('dialog', { name: 'Unsaved edits' });
  await expect(leave).toContainText('not been saved yet: first.');
  await leave.getByRole('button', { name: 'Cancel' }).click();
  await expect(added).toHaveValue('two');

  // Deleting the sample takes its edit along.
  await close();
  await openRowMenu(admin, 'More actions for theirs');
  await admin.getByRole('button', { name: 'Delete', exact: true }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Delete' }).click();
  await expect(admin.getByRole('link', { name: 'theirs', exact: true })).toBeHidden();
  await expect(admin.getByRole('button', { name: /Unsaved/ })).toBeHidden();
});

test('a sample of more than 100 records shows the first 100 until Show all', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/samples/many${ON}`, {
    id: 'many',
    name: 'many records',
    ...pasted(Array.from({ length: 150 }, (_, i) => ({ _raw: `record ${i}` }))),
  });
  await goto(admin, leader, '#/build');
  await admin.getByRole('link', { name: 'many records', exact: true }).click();
  const records = admin.getByRole('group', { name: 'Records' });
  const ticks = records.getByRole('checkbox', { name: /^Select record \d/ });
  await expect(ticks).toHaveCount(100);
  await expect(records.getByText('Showing 100 of 150', { exact: true })).toBeVisible();
  await records.getByRole('button', { name: 'Show all' }).click();
  await expect(ticks).toHaveCount(150);
  await expect(records.getByRole('button', { name: 'Show all' })).toBeHidden();
});

// A1, a captured value that failed its type is shown failing, and fixed in place.
test('A1: a SQL sample is edited a column at a time, and a value fixed to its type stops failing', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/samples/invoices${ON}`, {
    id: 'invoices',
    name: 'invoices',
    source: 'billing-db',
    columns: [
      { name: 'invoice_id', type: 'i64' },
      { name: 'amount', type: 'f64' },
      { name: '__source.database', type: 'str' },
    ],
    rows: [{ values: [1, 'n/a', 'billing'], failed: [1] }, { values: [2, 3.5, 'billing'] }],
  });

  await goto(admin, leader, '#/build');
  await admin.getByRole('link', { name: 'invoices', exact: true }).click();
  const records = admin.getByRole('group', { name: 'Records' });
  await expect(records.getByRole('columnheader', { name: /^amount/ })).toContainText('f64');
  await expect(records.getByRole('columnheader', { name: /^__source\.database/ })).toContainText(
    'str',
  );
  await records.getByRole('cell', { name: 'n/a' }).click();
  const amount = records.getByRole('textbox', { name: 'amount, record 1' });
  await expect(amount).toHaveAttribute('aria-invalid', 'true');
  await admin.screenshot({ path: 'results/sample-edit-sql.png', fullPage: true });
  await amount.fill('20');
  await amount.press('Tab');
  await expect(amount).toHaveAttribute('aria-invalid', 'false');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByRole('button', { name: 'Discard' })).toBeHidden();

  const saved = (await api.get(`/api/areas/shared/samples/invoices${ON}`)).sample;
  expect(saved.rows[0]).toEqual({ values: [1, 20] });
  expect(saved.columns[2]).toMatchObject({ name: '__source.database', value: 'billing' });
});

// A2, schema from a sample.
test('A2: the parser proposes its declared fields from a sample, and the analyst accepts them', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [], { id: 'orders-sample', name: 'orders', records: ORDERS });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  // The sample in the URL is chosen once the samples have loaded; Suggest fields before then has none to read.
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('button', { name: 'Suggest fields' }).click();

  // Suggested in the step's own card: the sample stays where it was.
  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(suggested).toContainText('Suggested from orders, 3 rows');
  await expect(admin.getByRole('button', { name: 'Choose a sample' })).toContainText('orders');
  await expect(suggested.getByRole('group', { name: 'id' }).getByRole('combobox')).toHaveValue(
    'i64',
  );
  await expect(suggested.getByRole('group', { name: 'coupon' }).getByRole('combobox')).toHaveValue(
    'str',
  );
  await admin.screenshot({ path: 'results/suggest-fields.png', fullPage: true });

  // A suggestion renamed before it is added is declared under its new name, and leaves the list.
  const coupon = suggested.getByRole('group', { name: 'coupon' });
  await coupon.getByRole('textbox', { name: 'suggested field name' }).fill('discount');
  await coupon.getByRole('button', { name: 'Add' }).click();
  await expect(suggested.getByRole('group')).toHaveCount(2);

  await suggested.getByRole('button', { name: 'Add all' }).click();
  await expect(suggested.getByRole('group')).toHaveCount(0);
  await suggested.getByRole('button', { name: 'Done' }).click();
  await expect(
    admin.getByRole('button', { name: /^Parser _raw as JSON \(3 declared\)/ }),
  ).toBeVisible();

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const saved = await api.get(`/api/areas/shared/pipelines/orders${ON}`);
  const names = saved.pipeline.steps[0].declared.map((f: { name: string }) => f.name);
  expect(names.sort()).toEqual(['discount', 'id', 'total']);
});

// A2, a CEF sample: chosen as the Parser's format, its header fields and extension keys are suggested like any other.
test('A2: a CEF parser proposes its header fields and extension keys, and saves as CEF', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'firewall', [], {
    id: 'firewall-sample',
    name: 'firewall',
    records: [
      'CEF:0|Acme|Firewall|5.2|100|Connection denied|7|src=10.0.0.5 dpt=443 act=deny',
      'CEF:0|Acme|Firewall|5.2|101|Connection allowed|3|src=10.0.0.6 dpt=80 act=allow',
    ],
  });

  await goto(admin, leader, '#/build/pipelines/firewall/for/firewall-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('combobox', { name: 'format' }).selectOption('CEF');
  await admin.getByRole('button', { name: 'Suggest fields' }).click();
  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(
    suggested.getByRole('group', { name: 'severity' }).getByRole('combobox'),
  ).toHaveValue('i64');
  await expect(suggested.getByRole('group', { name: 'deviceVendor' })).toBeVisible();
  await expect(suggested.getByRole('group', { name: 'dpt' }).getByRole('combobox')).toHaveValue(
    'i64',
  );
  await suggested.getByRole('button', { name: 'Add all' }).click();
  await suggested.getByRole('button', { name: 'Done' }).click();

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const step = (await api.get(`/api/areas/shared/pipelines/firewall${ON}`)).pipeline.steps[0];
  expect(step.kind).toEqual({ type: 'cef' });
  expect(step.declared.map((f: { name: string }) => f.name)).toContain('act');
  await admin.screenshot({ path: 'results/cef-parser.png', fullPage: true });
});

// A2, an XML sample: chosen as the Parser's format, its elements are suggested by their paths, an element that has
// attributes in one record as an object.
test('A2: an XML parser proposes its elements, and saves as XML', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'winlog', [], {
    id: 'winlog-sample',
    name: 'winlog',
    records: [
      '<Event><System><EventID>4624</EventID><Computer>dc1</Computer></System></Event>',
      '<Event><System><EventID Qualifiers="0">4625</EventID><Computer>dc2</Computer></System></Event>',
    ],
  });

  await goto(admin, leader, '#/build/pipelines/winlog/for/winlog-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('combobox', { name: 'format' }).selectOption('XML');
  await admin.getByRole('button', { name: 'Suggest fields' }).click();
  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(suggested).toContainText('Suggested from winlog, 2 rows');
  await expect(
    suggested.getByRole('group', { name: 'Event.System.EventID.#text' }).getByRole('combobox'),
  ).toHaveValue('i64');
  await expect(
    suggested.getByRole('group', { name: 'Event.System.EventID.@Qualifiers' }),
  ).toBeVisible();
  await expect(
    suggested.getByRole('group', { name: 'Event.System.Computer' }).getByRole('combobox'),
  ).toHaveValue('str');
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await admin.screenshot({ path: 'results/xml-suggest-fields.png' });
  await suggested.getByRole('button', { name: 'Add all' }).click();
  await suggested.getByRole('button', { name: 'Done' }).click();

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const step = (await api.get(`/api/areas/shared/pipelines/winlog${ON}`)).pipeline.steps[0];
  expect(step.kind).toEqual({ type: 'xml' });
  expect(step.declared.map((f: { name: string }) => f.name).sort()).toEqual([
    'Event.System.Computer',
    'Event.System.EventID.#text',
    'Event.System.EventID.@Qualifiers',
  ]);
});

// A1, a new pipeline on XML records is proposed an XML parser.
test('A1: a new pipeline on XML records is proposed an XML parser', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      {
        id: 'winlog',
        type: 'socketReceiver',
        framing: 'syslog',
        port: 6514,
        allowFrom: ['10.0.0.0/8'],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/new?source=winlog');
  // The dialog grows when its targets arrive, which would move Cancel from under the click.
  await expect(admin.getByRole('dialog').getByLabel('Capture target')).toBeVisible();
  await admin.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click();
  await admin.getByRole('button', { name: 'Choose a sample' }).click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const form = admin.getByRole('dialog');
  await form.getByRole('button', { name: 'Paste' }).click();
  await form
    .getByLabel(/^Records/)
    .fill(
      '<Event><System><EventID>4624</EventID><Computer>dc1</Computer></System></Event>\n' +
        '<Event><System><EventID Qualifiers="0">4625</EventID><Computer>dc2</Computer></System></Event>\n',
    );
  await form.getByRole('button', { name: 'Use these records' }).click();
  await expect(form).toHaveCount(0);
  await expect(admin.getByText('2 of 2 records read as XML')).toBeVisible({ timeout: 30_000 });
  await expect(admin.getByRole('button', { name: /^Parser _raw as XML/ })).toBeVisible();
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await admin.screenshot({ path: 'results/xml-proposed.png' });
});

// A2, where the parsed fields go: under one object the analyst names, declared and suggested by their own names.
test('A2: a parser writes into the object it names, and its fields are suggested and declared under it', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  const into = admin.getByRole('textbox', { name: 'write into' });
  await expect(into).toHaveValue('$');
  await into.fill('order');
  await expect(
    admin.getByRole('button', { name: /^Parser _raw as JSON into order \(1 declared\)/ }),
  ).toBeVisible();

  // The parse's own keys, not where they land: `id` is declared already, and `total` lands at `order.total`.
  await admin.getByRole('button', { name: 'Suggest fields' }).click();
  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(suggested.getByRole('group', { name: 'total' })).toBeVisible();
  await expect(suggested.getByRole('group', { name: 'id' })).toHaveCount(0);
  await suggested
    .getByRole('group', { name: 'coupon' })
    .getByRole('button', { name: 'Add' })
    .click();
  await suggested.getByRole('button', { name: 'Done' }).click();

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const step = (await api.get(`/api/areas/shared/pipelines/orders${ON}`)).pipeline.steps[0];
  expect(step.into).toBe('order');
  expect(step.declared.map((f: { name: string }) => f.name).sort()).toEqual(['coupon', 'id']);
  // What arrives: the parsed keys under `order`, declared or not.
  await expect(admin.getByRole('table').first()).toContainText('order.total');
  await admin.screenshot({ path: 'results/write-into.png', fullPage: true });
});

// A2, a declared type nested to any depth: CloudTrail's array of events, each with objects of its own.
test('A2: a parser declares objects and arrays inside each other, to any depth', async ({
  admin,
  leader,
  api,
}) => {
  const str = (name: string) => ({ name, type: 'str' });
  const records = {
    type: 'array',
    of: {
      type: 'struct',
      fields: [
        str('eventName'),
        { name: 'userIdentity', type: { type: 'struct', fields: [str('type'), str('arn')] } },
        {
          name: 'resources',
          type: { type: 'array', of: { type: 'struct', fields: [str('ARN')], open: true } },
        },
        { name: 'grid', type: { type: 'array', of: { type: 'array', of: 'str' } } },
      ],
    },
  };
  await jsonPipeline(api, 'trail', [{ name: 'Records', type: records }], {
    id: 'trail-sample',
    name: 'trail',
    records: [
      '{"Records":[{"eventName":"ConsoleLogin","userIdentity":{"type":"IAMUser","arn":"arn:aws:iam::1:user/ana"},"resources":[{"ARN":"arn:aws:s3:::logs","type":"AWS::S3::Bucket"}],"grid":[["a"]]}]}',
    ],
  });

  await goto(admin, leader, '#/build/pipelines/trail/for/trail-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await expect(admin.getByRole('combobox', { name: 'Records type' })).toHaveValue(
    'array of objects',
  );
  await expect(admin.getByRole('combobox', { name: 'userIdentity type' })).toHaveValue('object');
  await expect(admin.getByRole('combobox', { name: 'arn type', exact: true })).toHaveValue('str');
  await expect(admin.getByRole('combobox', { name: 'resources type' })).toHaveValue(
    'array of objects',
  );
  await expect(admin.getByRole('combobox', { name: 'grid type' })).toHaveValue('array of arrays');
  await expect(admin.getByRole('combobox', { name: 'element type' })).toHaveValue('array of str');
  // Records, userIdentity and resources each have an open switch, and only resources' is on.
  await expect(admin.getByRole('switch', { name: 'open', exact: true })).toHaveCount(3);
  await expect(admin.getByRole('switch', { name: 'open', exact: true, checked: true })).toHaveCount(
    1,
  );
  await admin.screenshot({ path: 'results/nested-types.png', fullPage: true });

  // One more level of array, and an object inside the object inside the array.
  await admin.getByRole('combobox', { name: 'element type' }).selectOption('array of arrays');
  await admin.getByRole('combobox', { name: 'element type' }).nth(1).selectOption('array of i64');
  await admin.getByRole('combobox', { name: 'arn type', exact: true }).selectOption('object');
  await expect(admin.getByRole('switch', { name: 'open', exact: true })).toHaveCount(4);
  await admin.screenshot({ path: 'results/nested-types-edited.png', fullPage: true });

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const saved = (await api.get(`/api/areas/shared/pipelines/trail${ON}`)).pipeline.steps[0];
  const fields = saved.declared[0].type.of.fields;
  expect(fields[1].type.fields[1]).toEqual({ name: 'arn', type: { type: 'struct', fields: [] } });
  expect(fields[2]).toEqual(records.of.fields[2]);
  expect(fields[3].type).toEqual({
    type: 'array',
    of: { type: 'array', of: { type: 'array', of: 'i64' } },
  });
});

// A2, with times: a datetime inside an object or array reads in its format, or automatically.
test('A2: a parser declares a datetime inside an object or array, in its format or automatically', async ({
  admin,
  leader,
  api,
}) => {
  const records = {
    type: 'array',
    of: {
      type: 'struct',
      fields: [
        { name: 'eventName', type: 'str' },
        { name: 'eventTime', type: 'str' },
        { name: 'seen', type: { type: 'array', of: 'str' } },
      ],
    },
  };
  await jsonPipeline(api, 'trail', [{ name: 'Records', type: records }], {
    id: 'trail-sample',
    name: 'trail',
    records: [
      '{"Records":[{"eventName":"ConsoleLogin","eventTime":"15/03/2024 07:30","seen":["2024-03-15T07:30:00Z",1710487800]}]}',
    ],
  });

  await goto(admin, leader, '#/build/pipelines/trail/for/trail-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('combobox', { name: 'eventTime type' }).selectOption('datetime');
  await admin.getByRole('button', { name: /^auto/ }).click();
  await admin.getByRole('textbox', { name: 'format' }).fill('%d/%m/%Y %H:%M');
  await admin.getByRole('combobox', { name: 'seen type' }).selectOption('array of datetime');
  await expect(admin.getByRole('button', { name: /^auto/ })).toHaveCount(1);
  // The preview runs the draft: each time reads, the formatted one included.
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toContainText(
    '2024-03-15T07:30:00.000000Z',
  );
  await expect(admin.getByText(/failing/)).toHaveCount(0);
  await admin.screenshot({ path: 'results/nested-datetimes.png', fullPage: true });

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();
  const saved = (await api.get(`/api/areas/shared/pipelines/trail${ON}`)).pipeline.steps[0];
  expect(saved.declared[0].type.of.fields.slice(1)).toEqual([
    { name: 'eventTime', type: { type: 'datetime', format: '%d/%m/%Y %H:%M' } },
    { name: 'seen', type: { type: 'array', of: 'datetime' } },
  ]);
  const t = '2024-03-15T07:30:00.000000Z';
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toContainText(t);
  await admin.screenshot({ path: 'results/nested-datetimes-saved.png', fullPage: true });
});

// A3, where the sample is thin.
test('A3: the proposal says which fields some rows lack and where rows disagree about a type', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [], { id: 'orders-sample', name: 'orders', records: ORDERS });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('button', { name: 'Suggest fields' }).click();

  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(suggested.getByRole('group', { name: 'coupon' })).toContainText(
    'absent from 1 of 3 rows',
  );
  await expect(suggested.getByRole('group', { name: 'total' })).toContainText('rows disagree');
  await expect(suggested.getByRole('group', { name: 'id' })).not.toContainText('absent');
});

// A3, beside the sample: what production read, over the range the clock picks. The leader's counts are stood in
// for here, since no worker runs; the leader's own tests read them over a range.
test('A3: the proposal counts production over the range the clock picks', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [], { id: 'orders-sample', name: 'orders', records: ORDERS });
  const asked: (string | null)[] = [];
  await admin.route('**/api/streams*', (route) => {
    const minutes = new URL(route.request().url()).searchParams.get('windowMinutes');
    asked.push(minutes);
    const rows = minutes === '1440' ? 900 : 48_210;
    const field = {
      declared: false,
      suggested: 'str',
      bools: 0,
      ints: 0,
      floats: 0,
      arrays: 0,
      objects: 0,
    };
    return route.fulfill({
      json: {
        ok: true,
        errors: [],
        unmatched: [],
        parsers: [
          {
            groupId: 'default',
            source: 'shop',
            route: 'r1',
            pipeline: 'orders',
            step: 'body',
            rows,
            fieldsDropped: 0,
            firstSeenMs: Date.now() - 86_400_000,
            lastSeenMs: Date.now() - 60_000,
            fields: [
              {
                ...field,
                name: 'coupon',
                present: 30,
                strings: 30,
                failed: 0,
                times: 0,
                firstSeenMs: 0,
                lastSeenMs: 0,
              },
            ],
          },
        ],
      },
    });
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin.getByRole('button', { name: /^Parser _raw as JSON/ }).click();
  await admin.getByRole('button', { name: 'Suggest fields' }).click();

  const suggested = admin.getByRole('group', { name: 'Suggested fields' });
  await expect(suggested).toContainText('from production, 48,210 rows over the last hour');
  expect(asked.at(-1)).toBe('60');
  await suggested.getByRole('button', { name: 'Chart range' }).click();
  await admin.getByRole('button', { name: '24 hours' }).click();
  await expect(suggested).toContainText('from production, 900 rows over the last 24 hours');
  await expect(suggested.getByRole('group', { name: 'coupon' })).toContainText(
    'In production: absent from 870 of 900 rows',
  );
  expect(asked.at(-1)).toBe('1440');
  // A pick is remembered: every picker opens on it next.
  await goto(admin, leader, '#/status');
  await expect(admin.getByText('Over the last 24 hours')).toHaveCount(2);
  const shots = process.env.SMELTR_SHOTS;
  if (shots) {
    await admin.setViewportSize({ width: 1920, height: 1080 });
    await admin.screenshot({ path: path.join(shots, 'production-range.png') });
  }
});

// A2, choosing what to run over. The editor opens on no sample, still compiling the steps, and the Sample menu lists
// the pipeline's tests above its samples. The output is searched by keyword, or filtered by an expression.
test('A2: a sample is picked from the Sample menu, its output searched by keyword or expression', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'total', type: 'f64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });
  await api.put(`/api/areas/shared/samples/other${ON}`, {
    id: 'other',
    name: 'other',
    ...pasted([{ _raw: '{}' }]),
  });
  await api.put(`/api/areas/shared/tests/orders-parse${ON}`, {
    name: 'orders parse',
    pipeline: 'orders',
    sample: 'orders-sample',
    fields: [],
    rows: [0, 1, 2],
  });

  await goto(admin, leader, '#/build/pipelines/orders');
  const sampleMenu = admin.getByRole('button', { name: 'Choose a sample' });
  // No sample, but the steps compiled: the Fields menu lists what they declare.
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  const fields = admin.getByRole('group', { name: 'Fields' });
  await expect(fields.getByText('total', { exact: true })).toBeVisible();
  await admin.keyboard.press('Escape');

  // The pipeline's tests are listed above its samples.
  await sampleMenu.click();
  await expect(
    admin.getByRole('listbox', { name: 'Tests' }).getByRole('option', { name: /^orders parse/ }),
  ).toBeVisible();
  const saved = admin.getByRole('listbox', { name: 'Samples' });
  // A saved paste names the instant it was saved at.
  await saved.getByRole('option', { name: /\borders 3 records · / }).click();
  await expect(sampleMenu).toContainText('3 records');
  const search = admin.getByRole('combobox', { name: 'Search the output' });
  await search.fill('SPRING');
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();
  await expect(admin.getByText('keyword', { exact: true })).toBeVisible();
  await search.fill('total > 15');
  await expect(admin.getByText('ƒ expression')).toBeVisible();
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();
  // One that parses but is refused is searched for as text, and says why.
  await search.fill('nope > 1');
  await expect(admin.getByText('keyword', { exact: true })).toBeVisible();
  await expect(admin.getByRole('alert')).toContainText('Searched as text.');
  // One that does not parse is a keyword, and nothing more.
  await search.fill('total +');
  await expect(admin.getByText('keyword', { exact: true })).toBeVisible();
  await expect(admin.getByRole('alert')).toBeHidden();
  // Read as an expression on asking, it keeps no rows and says why, until it is fixed.
  await admin.getByRole('button', { name: 'keyword', exact: true }).click();
  await expect(admin.getByRole('alert')).toBeVisible();
  await expect(admin.getByText('0 of 3 rows')).toBeVisible();
  await search.fill('total > 15');
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();
  await expect(admin.getByRole('alert')).toBeHidden();
  // And an expression is searched for as text on asking.
  await admin.getByRole('button', { name: 'ƒ expression' }).click();
  await expect(admin.getByText('keyword', { exact: true })).toBeVisible();
  await expect(admin.getByText('0 of 3 rows')).toBeVisible();
  await search.fill('');
  // Left with an expression in it, the box offers it again, under the kinds of row a chip keeps.
  await search.fill('total > 15');
  await expect(admin.getByText('ƒ expression')).toBeVisible();
  await search.blur();
  await search.fill('');
  const offered = admin.getByRole('listbox', { name: 'Suggestions' });
  await expect(offered.getByRole('option', { name: 'total > 15' })).toBeVisible();
  await offered.getByRole('option', { name: /Changed by a step/ }).click();
  await expect(admin.getByRole('button', { name: 'remove changed' })).toBeVisible();
  await expect(admin.getByText('3 of 3 rows')).toBeVisible();
  await admin.screenshot({ path: 'results/sample-pane-search.png', fullPage: true });

  // Another sample, from the menu: the locked one first, and the search starts over.
  await sampleMenu.click();
  await saved.getByRole('option', { name: /^other/ }).click();
  await expect(sampleMenu).toContainText('1 record');
  await expect(search).toHaveValue('');
});

// A2, records the workspace has no sample for yet: pasted, or captured from a source the pipeline is fed by, from the
// Sample menu. Either is saved and is what the workspace runs over.
test('A2: a sample pasted or captured from the Sample menu is saved and run', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'total', type: 'f64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'r1',
        source: 'own-metrics',
        condition: null,
        pipeline: 'orders',
        deliver: [{ to: ['es-a'] }],
      },
    ],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build/pipelines/orders');
  const sampleMenu = admin.getByRole('button', { name: 'Choose a sample' });
  await sampleMenu.click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Paste' }).click();
  await dialog.getByLabel('Name').fill('two orders');
  await dialog.getByLabel(/^Records/).fill('{"id":7,"total":1}\n{"id":8,"total":2}\n');
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toBeHidden();
  await expect(sampleMenu).toContainText('two orders');
  await expect(sampleMenu).toContainText('2 records');

  await sampleMenu.click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  await dialog.getByRole('button', { name: 'Capture' }).click();
  await captureThree(admin, 'metrics now');
  await expect(sampleMenu).toContainText('metrics now');
  await expect(sampleMenu).toContainText('3 records');
});

/** A source, destinations and a `web` pipeline routed from one to them: every record to `es-web`, a server error
 * to `kafka-alerts` too. `es-dlq` is there for an exception answer to name. */
async function webRoutes(api: Api, sampleRecords: string[]) {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'storefront', type: 'logs' }],
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-web', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'web' },
    { id: 'kafka-alerts', type: 'kafka', brokers: '127.0.0.1:9', defaultTopic: 'alerts' },
    { id: 'es-dlq', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'dlq' },
  ]);
  await jsonPipeline(api, 'web', [{ name: 'status', type: 'i64' }], {
    id: 'web-sample',
    name: 'storefront hour',
    source: 'storefront',
    records: sampleRecords,
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      {
        id: 'web',
        source: 'storefront',
        condition: null,
        pipeline: 'web',
        deliver: [{ to: ['es-web'] }, { when: 'status >= 500', to: ['kafka-alerts'] }],
      },
    ],
  });
}

// A4, the whole trip.
// The default shows the fields most records hold, so it moves with the sample. A field the reader
// chose stays as they chose it.
test('A2: a field shown from the Fields menu stays shown on a sample that would have hidden it', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/wide${ON}`, {
    id: 'wide',
    name: 'wide',
    steps: [{ type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' } }],
  });
  // 55 fields. In `few`, f50 to f54 are in one record of three, so the 50 shown by default leave
  // them out; in `many`, f0 to f4 are, so f52 is in the default there.
  const record = (rare: (i: number) => boolean, i: number) =>
    Object.fromEntries(
      Array.from({ length: 55 }, (_, f) => [`f${f}`, f]).filter(
        ([, f]) => !rare(f as number) || i === 0,
      ),
    );
  for (const [id, rare] of [
    ['few', (f: number) => f >= 50],
    ['many', (f: number) => f < 5],
  ] as const)
    await api.put(`/api/areas/shared/samples/${encodeURIComponent(id)}${ON}`, {
      id,
      name: id,
      ...pasted([0, 1, 2].map((i) => ({ _raw: JSON.stringify(record(rare, i)) }))),
    });

  const grid = admin.getByRole('table');
  const head = grid.getByRole('button', { name: /^f52\b/ });
  await goto(admin, leader, '#/build/pipelines/wide/for/few');
  await expect(grid.getByRole('row', { name: /^row 0 / })).toBeVisible();
  await expect(head).toHaveCount(0);
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  await admin.getByRole('searchbox', { name: 'Find a field' }).fill('f52');
  await admin.getByRole('group', { name: 'Fields' }).getByRole('checkbox').check();
  await admin.keyboard.press('Escape');
  await expect(head).toHaveCount(1);

  const sampleMenu = admin.getByRole('button', { name: 'Choose a sample' });
  await sampleMenu.click();
  await admin
    .getByRole('listbox', { name: 'Samples' })
    .getByRole('option', { name: /^many/ })
    .click();
  await expect(sampleMenu).toContainText('many');
  await expect(grid.getByRole('row', { name: /^row 0 / })).toBeVisible();
  await expect(head).toHaveCount(1);
});

// A route preview runs the sources on screen, so a source renamed and not yet saved is still read by its routes.
test('A4: a route preview runs a source renamed on the Routes page and not yet saved', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}']);
  await goto(admin, leader, '#/build/routes');
  await openSettings(admin, 'storefront');
  const id = admin.getByRole('textbox', { name: 'id', exact: true });
  await id.fill('shop');
  await id.press('Tab');
  await expect(admin.locator('.save-bar').getByText('Unsaved', { exact: true })).toBeVisible();
  const sent = admin.waitForRequest((r) => r.url().includes('/preview/routes'));
  await goto(admin, leader, '#/build/routes/sample');
  const config = JSON.parse(
    JSON.parse(gunzipSync((await sent).postDataBuffer()!).toString()).config,
  );
  expect(config.sources.map((s: { id: string }) => s.id)).toEqual(['shop']);
  expect(config.routes.map((r: { source: string }) => r.source)).toEqual(['shop']);
});

// Edit JSON saves with the rest of the page, so an unsaved source rename is saved in the same commit as the routes that
// use it.
test('A1: Edit JSON after an unsaved source rename saves the rename and its routes in one commit', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}']);
  await goto(admin, leader, '#/build/routes');
  await openSettings(admin, 'storefront');
  const id = admin.getByRole('textbox', { name: 'id', exact: true });
  await id.fill('shop');
  await id.press('Tab');
  await admin.getByRole('button', { name: 'Edit sources JSON\u2026' }).click();
  const puts: string[] = [];
  admin.on('request', (r) => {
    if (r.method() === 'PUT') puts.push(new URL(r.url()).pathname);
  });
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(async () =>
      (await api.get(`/api/areas/shared${ON}`)).config.sources.map((s: { id: string }) => s.id),
    )
    .toEqual(['shop']);
  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.errors).toEqual([]);
  expect(saved.config.routes.map((r: { source: string }) => r.source)).toEqual(['shop']);
  expect(puts).toEqual(['/api/areas/shared/sources-and-routes']);
});

// A save the leader refuses leaves the page as it was, so the page never draws what the leader refused.
test('A1: sources the leader refuses from Edit JSON leave the Routes page as it was', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}']);
  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: 'Edit sources JSON\u2026' }).click();
  await admin
    .locator('textarea.json-editor')
    .fill('[{ "id": "storefront", "type": "kafka", "brokers": "b:9092", "topics": "t" }]');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.locator('.error-bar')).toBeVisible();
  await goto(admin, leader, '#/build/routes');
  await openSettings(admin, 'storefront');
  await expect(admin.locator('.save-bar').getByText('Unsaved', { exact: true })).toHaveCount(0);
  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([{ id: 'storefront', type: 'logs' }]);
});

// A new pipeline is made from a capture of its route's source as the Routes page holds it, so a source renamed and
// not yet saved is captured under its new id, and nothing is saved on the way.
test('A1: a new route on a source renamed and not yet saved makes its pipeline from a capture of it', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${ON}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: null, pipeline: 'p', deliver: [{ to: ['es-a'] }] },
    ],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');
  await goto(admin, leader, '#/build/routes');
  await openSettings(admin, 'm1');
  const id = admin.getByRole('textbox', { name: 'id', exact: true });
  await id.fill('m9');
  await id.press('Tab');
  await routeFrom(admin, 'm9');
  await pick(admin.getByRole('combobox', { name: 'pipeline' }).last(), {
    label: '+ New pipeline\u2026',
  });
  const dialog = admin.getByRole('dialog');
  await expect(dialog.getByRole('combobox', { name: /^Capture target/ })).toHaveValue('m9');
  await expect(admin.getByRole('alert')).toHaveCount(0);
  const { config } = await api.get(`/api/areas/shared${ON}`);
  expect(config.sources.map((s: { id: string }) => s.id)).toEqual(['m1']);
  expect(config.routes.map((r: { source: string }) => r.source)).toEqual(['m1']);
  await expect(dialog.getByRole('combobox', { name: /^Worker group/ })).toHaveValue('default');
  await captureThree(admin, 'm9 metrics');
  await expect(admin.getByText('3 of 3 records read as JSON')).toBeVisible();
});

test('A4: a route preview shows each output row, the route it matched and the destinations it reaches', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}', '{"status":503}']);

  await goto(admin, leader, '#/build/routes/sample');
  await expect(admin.getByRole('button', { name: 'Choose a sample' })).toContainText(
    'storefront hour',
  );

  // The tab runs on arrival; each tile counts what one destination would be sent, and the diagram draws the trip.
  await expect(admin.getByRole('button', { name: '2 es-web' })).toBeVisible();
  await expect(admin.getByRole('button', { name: '1 kafka-alerts' })).toBeVisible();
  await expect(admin.locator('.diagram')).toContainText('kafka-alerts');
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeEnabled();

  const table = admin.getByRole('table');
  const ok = table.getByRole('row', { name: /^row 0 / });
  await expect(ok).toContainText('es-web');
  await expect(ok).not.toContainText('kafka-alerts');
  await expect(ok).toContainText('"status":200');
  const failed = table.getByRole('row', { name: /^row 1 / });
  await expect(failed).toContainText('es-web, kafka-alerts');
  await expect(failed).toContainText('"status":503');

  // A document opens on its fields, as a pipeline's preview opens on its record.
  const record = table.getByRole('row', { name: 'record 1' });
  await expect(record).toHaveCount(0);
  await table.getByRole('button', { name: 'row 1', exact: true }).click();
  await expect(record.locator('.fields')).toContainText('503');

  // A destination's tile keeps the documents it gets, and again shows them all.
  const alerts = admin.getByRole('button', { name: '1 kafka-alerts' });
  await alerts.click();
  await expect(table.getByRole('row', { name: /^row 0 / })).toHaveCount(0);
  await expect(table.getByRole('row', { name: /^row 1 / })).toBeVisible();
  await alerts.click();
  await expect(table.getByRole('row', { name: /^row 0 / })).toBeVisible();

  // Records that name no source route from the one chosen for them, but lock no test.
  await api.put(`/api/areas/shared/samples/pasted${ON}`, {
    id: 'pasted',
    name: 'pasted errors',
    ...pasted([{ _raw: '{"status":503}' }]),
  });
  await admin.reload();
  await admin.getByRole('button', { name: 'Choose a sample' }).click();
  await admin.getByRole('option', { name: /^pasted errors/ }).click();
  await expect(admin.getByRole('button', { name: 'Run' })).toBeDisabled();
  await pick(admin.getByLabel('Source it stands for'), 'storefront');
  await admin.getByRole('button', { name: 'Run' }).click();
  await expect(admin.getByRole('button', { name: '1 kafka-alerts' })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeDisabled();
});

test('A4: an end-to-end test opened from Tests shows its fields the documents still hold, and its records', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}', '{"status":503}']);
  await api.put(`/api/areas/shared/tests/alerts${ON}`, {
    name: 'alerts',
    sample: 'web-sample',
    fields: ['status', 'gone', 'a', 'b', 'c'],
    rows: [1],
  });

  await goto(admin, leader, '#/build/tests');
  await admin
    .getByRole('row', { name: /alerts/ })
    .getByRole('link', { name: 'Open' })
    .click({ timeout: 30_000 });
  await expect(admin.getByText('Checked by alerts')).toBeVisible({ timeout: 30_000 });
  await expect(admin.getByRole('button', { name: 'Choose a sample' })).toHaveAccessibleName(
    /test alerts/,
  );
  // A long list of fields gone names the first few, and the rest on asking.
  const gone = admin.getByText(/^Fields no longer in the rows:/);
  await expect(gone).toHaveText(/^Fields no longer in the rows: gone, a, b,\s*1 more$/);
  await gone.getByRole('button', { name: '1 more' }).click();
  await expect(gone).toHaveText('Fields no longer in the rows: gone, a, b, c');
  await expect(admin.getByRole('button', { name: 'Choose fields' })).toHaveText(/Fields 1 of/);
  const table = admin.getByRole('table');
  await expect(table.getByRole('row', { name: /^row 0 / })).toHaveCount(0);
  await expect(table.getByRole('row', { name: /^row 1 / }).first()).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Lock this test again' })).toBeEnabled();

  // A test on another sample, chosen in the menu, runs at once, and the address follows it.
  await api.put(`/api/areas/shared/samples/quiet-sample${ON}`, {
    id: 'quiet-sample',
    name: 'quiet hour',
    source: 'storefront',
    ...pasted([{ _raw: '{"status":204}' }]),
  });
  await api.put(`/api/areas/shared/tests/quiet${ON}`, {
    name: 'quiet',
    sample: 'quiet-sample',
    fields: ['status'],
    rows: [0],
  });
  await goto(admin, leader, '#/build/tests');
  await admin
    .getByRole('row', { name: /alerts/ })
    .getByRole('link', { name: 'Open' })
    .click({ timeout: 30_000 });
  await expect(admin.getByText('Checked by alerts')).toBeVisible({ timeout: 30_000 });
  const menu = admin.getByRole('button', { name: 'Choose a sample' });
  await menu.click();
  await admin
    .getByRole('listbox', { name: 'Tests' })
    .getByRole('option', { name: /^quiet/ })
    .click();
  await expect(menu).toHaveAccessibleName(/test quiet/, { timeout: 30_000 });
  await expect(menu).toHaveText(/quiet\s*1 record/);
  await expect(admin.getByRole('table').getByText('204').first()).toBeVisible();
  await expect(admin).toHaveURL(/sample=quiet-sample.*test=quiet/);
});

// A4, an end-to-end test that no longer matches: the documents that differ are marked where they show.
test('A4: an end-to-end test opened in Route a sample marks the documents that differ from it', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}', '{"status":503}']);
  await api.put(`/api/areas/shared/tests/alerts${ON}`, {
    name: 'alerts',
    sample: 'web-sample',
    fields: ['status'],
    rows: [0, 1],
  });
  await api.put(`/api/areas/shared/pipelines/web${ON}`, {
    id: 'web',
    name: 'web',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'status', type: 'i64' }],
      },
      {
        type: 'code',
        id: 'code-1',
        filter: 'true',
        disabled: false,
        body: 'if (status == 503) { status = 504; }',
      },
    ],
  });

  await goto(admin, leader, '#/build/tests');
  await admin
    .getByRole('row', { name: /alerts/ })
    .getByRole('link', { name: 'Open' })
    .click({ timeout: 30_000 });
  const table = admin.getByRole('table');
  const second = table.getByRole('row', { name: /^row 1 / });
  await expect(second.first()).toHaveClass(/differs/, { timeout: 30_000 });
  await expect(table.locator('tr.grid-row.differs')).toHaveCount(await second.count());
  await expect(table.getByRole('row', { name: /^row 0 / }).first()).not.toHaveClass(/differs/);
});

// A1 and A4: records pasted are held as a capture is, route from the source chosen for them, and save with none.
test('A4: pasted records are held unsaved and route from the source chosen for them', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}']);
  await goto(admin, leader, '#/build/pipelines/web');
  const chip = admin.getByRole('button', { name: 'Choose a sample' });
  await chip.click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Paste' }).click();
  await dialog.getByLabel(/^Records/).fill('{"status":503}\n');
  await dialog.getByRole('button', { name: 'Use these records' }).click();
  await expect(dialog).toHaveCount(0);
  await expect(chip).toContainText('Your records');
  await expect(chip).toContainText('1 record');
  expect((await api.get(`/api/areas/shared/samples${ON}`)).samples).toHaveLength(1);

  await goto(admin, leader, '#/build/routes/sample');
  await expect(admin.getByRole('button', { name: 'Choose a sample' })).toContainText(
    'Your records',
  );
  await expect(admin.getByRole('button', { name: 'Run' })).toBeDisabled();
  await pick(admin.getByLabel('Source it stands for'), 'storefront');
  await admin.getByRole('button', { name: 'Run' }).click();
  await expect(admin.getByRole('button', { name: '1 kafka-alerts' })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeDisabled();

  // Opened again, the editor starts on the records held, as Route a sample does.
  await goto(admin, leader, '#/build/pipelines/web');
  await expect(chip).toContainText('Your records');
  await admin.getByRole('button', { name: 'Save or download', exact: true }).click();
  await admin.getByRole('button', { name: /^Save input as sample/ }).click();
  const saving = admin.getByRole('dialog');
  await saving.getByLabel('Name').fill('pasted errors');
  // Records that name no source are saved standing for the one chosen here.
  await pick(saving.getByLabel(/^Source it stands for/), 'storefront');
  await saving.getByRole('button', { name: 'Save sample' }).click();
  await expect(saving).toHaveCount(0);
  await expect(chip).toContainText('pasted errors');
  const saved = (await api.get(`/api/areas/shared/samples${ON}`)).samples;
  expect(saved.find((s: { name: string }) => s.name === 'pasted errors')).toMatchObject({
    source: 'storefront',
    records: 1,
  });
  expect((await api.get('/api/captures/mine')).capture).toBeUndefined();
});

// A4, the whole trip. A step that does not compile says why once, on the step; the error chip above the records
// lists it and takes the author there, and the records stand after the last step that compiles.
test('A4: a compile error is written once, on its step, and the error chip jumps to it', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [
      { type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' }, declared: [] },
      { type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' },
    ],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(ORDERS.map((raw) => ({ _raw: raw }))),
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin
    .locator('.card-head')
    .getByRole('button', { name: /line\(s\) of code/ })
    .click();
  const body = admin.locator('textarea').last();
  await body.fill('x = ipVersion();');

  const message = 'ipVersion takes 1 argument, found 0';
  const failed = admin.getByRole('button', { name: /Compile failed · 1/ });
  await expect(failed).toBeVisible();
  // Focus is where the field's popup used to repeat it.
  await body.focus();
  await expect(admin.getByText(message, { exact: true })).toHaveCount(1);
  // The records stand where the pipeline still compiles: after the parser.
  await expect(admin.getByLabel('Paused')).toHaveText('◉ After step 1 · PARSER');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();

  await failed.click();
  await admin.getByRole('button', { name: /takes 1 argument, found 0 Jump/ }).click();
  await expect(body).toBeInViewport();
});

// ◎ pauses the records after a step: the steps after it are dimmed, a record a later step drops is back, and ✕
// shows the whole pipeline again.
test('◎ pauses the records after a step', async ({ admin, leader, api }) => {
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [
      { type: 'parser', id: 'body', input: '_raw', kind: { type: 'json' }, declared: [] },
      {
        type: 'drop',
        id: 'no-coupon',
        filter: 'true',
        disabled: false,
        condition: 'coupon == null',
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(ORDERS.map((raw) => ({ _raw: raw }))),
  });
  await api.put(`/api/areas/shared/samples/refunds-sample${ON}`, {
    id: 'refunds-sample',
    name: 'refunds',
    ...pasted([{ _raw: '{"coupon":"A"}' }]),
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const grid = admin.getByRole('table');
  await expect(grid.getByRole('row', { name: /^row 0 / })).toBeVisible();
  const dropped = grid.getByRole('row', { name: /^row 1 / });
  await expect(dropped).toHaveClass(/dropped/);

  // A closed step's controls arrive on its head's hover, as a pointer brings them.
  const pause = admin.getByRole('button', { name: 'Pause the records after this step' }).first();
  await pause
    .locator('xpath=ancestor::div[contains(@class, "card-head")][1]')
    .hover({ position: { x: 4, y: 4 } });
  await pause.click();
  const paused = admin.getByLabel('Paused');
  await expect(paused).toHaveText(/◉ After step 1 · PARSER/);
  await expect(dropped).not.toHaveClass(/dropped/);
  await expect(admin.locator('#step-no-coupon')).toHaveClass(/not-run/);
  // A test checks the whole pipeline's output, so a pause locks none.
  const lock = admin.getByRole('button', { name: 'Lock this as a test' });
  await expect(lock).toBeDisabled();
  await expect(lock).toHaveAccessibleDescription(
    'Resume to lock: a test checks the pipeline’s output.',
  );

  // Paused records follow an edit to a step that has run.
  const drop = admin.locator('#step-no-coupon');
  await drop.getByRole('button', { name: /^Drop/ }).click();
  await drop.getByRole('button', { name: 'Pause the records after this step' }).click();
  await expect(paused).toHaveText(/◉ After step 2 · DROP/);
  await expect(dropped).toHaveClass(/dropped/);
  const condition = drop.getByRole('textbox', { name: 'drop when this is true' });
  await condition.fill('coupon != null');
  await expect(dropped).not.toHaveClass(/dropped/);
  await condition.fill('coupon == null');
  await expect(dropped).toHaveClass(/dropped/);
  // Choosing another sample puts the old one's records away before the new one runs.
  const recompute = admin.getByRole('switch', { name: 'recompute as I type' });
  const choose = async (sample: string) => {
    await admin.getByRole('button', { name: 'Choose a sample' }).click();
    await admin
      .getByRole('listbox', { name: 'Samples' })
      .getByRole('option', { name: new RegExp(`^${sample}\\b`) })
      .click();
  };
  await recompute.click();
  await choose('refunds');
  await expect(dropped).toBeHidden();
  await recompute.click();
  await choose('orders');
  await expect(dropped).toHaveClass(/dropped/);

  await paused.getByRole('button', { name: 'Show the whole pipeline' }).click();
  await expect(paused).toBeHidden();
  await expect(dropped).toHaveClass(/dropped/);
  await expect(lock).toBeEnabled();

  // The lock page runs the saved pipeline, so an unsaved edit holds the lock back.
  await admin.locator('#pipeline-name').fill('renamed');
  await expect(lock).toBeDisabled();
  await expect(lock).toHaveAccessibleDescription('Save or discard your changes first.');
  await admin.getByRole('button', { name: 'Discard' }).click();
  await expect(lock).toBeEnabled();
});

// The steps up to a point are previewed for a Remove step's fields and for a pause. A field the bloom filters name can
// come from a step after that point.
test('a Remove step lists its fields, and ◎ pauses, before a step that makes a field the bloom filters name', async ({
  admin,
  leader,
  api,
}) => {
  const set = (id: string, target: string, expr: string) => ({
    type: 'eval',
    id,
    assignments: [{ target, expr }],
  });
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [
      set('filters', '__destination.bloomFilters', '["client"]'),
      { type: 'remove', id: 'trim', fields: [] },
      set('client', 'client', '"10.0.0.1"'),
    ],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(ORDERS.map((raw) => ({ _raw: raw }))),
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const row = admin.getByRole('table').getByRole('row', { name: /^row 0 / });
  await expect(row).toContainText('10.0.0.1');
  const trim = admin.locator('#step-trim');
  await trim.getByRole('button', { name: /^Remove/ }).click();
  await expect(trim.getByRole('checkbox', { name: '_raw', exact: true })).toBeVisible();

  await trim.getByRole('button', { name: 'Pause the records after this step' }).click();
  await expect(admin.getByLabel('Paused')).toHaveText(/◉ After step 2 · REMOVE/);
  await expect(row).toBeVisible();
  await expect(row).not.toContainText('10.0.0.1');
});

// A3, which step did it. Once typing settles, a field carries the sign of the step that last touched it, held it
// lists every step that did and jumps to one, an exception names its step, and a step's dropped and failed counts
// filter the records to those it dropped or failed.
test('A3: a field names the steps that touched it, a step card counts what it dropped, a column its type', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/web${ON}`, {
    id: 'web',
    name: 'web',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [
          { name: 'status', type: 'i64' },
          { name: 'path', type: 'str' },
        ],
      },
      { type: 'drop', id: 'health', condition: 'path == "/health"' },
      { type: 'code', id: 'calc', body: 'path = "web" + path;' },
      {
        type: 'eval',
        id: 'note',
        assignments: [{ target: 'note', expr: `"${'long '.repeat(80)}"` }],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/web${ON}`, {
    id: 'web',
    name: 'web hour',
    ...pasted([
      { _raw: '{"status": 200, "path": "/a"}' },
      { _raw: '{"status": "oops", "path": "/b"}' },
      { _raw: '{"status": 200, "path": "/health"}' },
    ]),
  });

  await goto(admin, leader, '#/build/pipelines/web/for/web');
  const grid = admin.getByRole('table');
  await expect(grid.getByRole('row', { name: /^row 0 / })).toBeVisible();
  // The failing row opens first, and its exception names the parser.
  await admin.getByRole('button', { name: 'Step 1 · Parser · _raw as JSON (2 declared)' }).click();
  await expect(admin.locator('#step-body')).toBeInViewport();

  // `path` was set by the parser and then by the code step: the sign is the last's, and the list has both.
  const record = grid.getByRole('row', { name: /^record 1/ });
  const last = record.getByRole('button', { name: /^Step 3 · Code/ });
  await expect(last).toBeVisible();
  await last.hover();
  const list = last.locator('xpath=following-sibling::span[1]');
  await expect(list.getByRole('button', { name: /^Step 1 · Parser/ })).toBeVisible();
  await expect(list.getByRole('button', { name: /^Step 3 · Code/ })).toBeVisible();
  // The sign takes you to its step, open.
  await record.locator('button.by-glyph[aria-label^="Step 3 · Code"]').click();
  await expect(admin.locator('#step-calc .card-head [aria-expanded]').first()).toHaveAttribute(
    'aria-expanded',
    'true',
  );
  await expect(admin.locator('#step-calc')).toBeInViewport();

  // A step whose name is longer than the window is cut short in the list, which stays inside the window.
  const noteSign = record.getByRole('button', { name: /^Step 4 · Eval/ });
  await noteSign.hover();
  const name = noteSign.locator('xpath=following-sibling::span[1]').getByRole('button');
  await expect(name).toBeInViewport({ ratio: 1 });
  expect(await name.evaluate((b) => b.scrollWidth > b.clientWidth)).toBe(true);

  await admin.locator('#step-health').getByRole('button', { name: '−1 dropped' }).click();
  await expect(admin.getByRole('button', { name: 'remove dropped by health' })).toBeVisible();
  await expect(admin.getByText('1 of 3 rows')).toBeVisible();
  await expect(grid.getByRole('row', { name: /^row 2 / })).toBeVisible();

  // A column's head names its type, until types are hidden.
  const head = grid.getByRole('button', { name: /^status\b/ });
  await expect(head).toHaveText(/^status: i64/);
  await admin.getByRole('button', { name: 'View', exact: true }).click();
  await admin.getByRole('switch', { name: 'Types' }).uncheck();
  await expect(head).not.toContainText('i64');
});

// A4, the whole trip. A refused save's errors stay on the steps until the next save; a preview error after it is
// still written somewhere, in the error chip above the records.
test('A4: after a refused save, a new compile error is still shown', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'in', type: 'logs' }],
    routes: [{ id: 'r', source: 'in', pipeline: 'orders', deliver: [] }],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(ORDERS.map((raw) => ({ _raw: raw }))),
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin
    .locator('.card-head')
    .getByRole('button', { name: /line\(s\) of code/ })
    .click();
  const body = admin.locator('textarea').last();
  await body.fill('x = ipVersion();');
  await expect(admin.getByRole('button', { name: /Compile failed · 1/ })).toBeVisible();
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(
    admin.locator('.error-bar').getByRole('link', { name: /line\(s\) of code/ }),
  ).toBeVisible();

  await body.fill('x = ipVersion(1, 2);');
  await admin.getByRole('button', { name: /Compile failed · 1/ }).click();
  await expect(
    admin.getByText('ipVersion takes 1 argument, found 2', { exact: true }),
  ).toBeVisible();
});

// A4. Leaving a code field lays its code out, and what compiles but is likely a mistake is said on its step.
test('A4: a code field is laid out when it is left, and a warning is written on its step', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(ORDERS.map((raw) => ({ _raw: raw }))),
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toBeVisible();
  await admin
    .locator('.card-head')
    .getByRole('button', { name: /line\(s\) of code/ })
    .click();
  const body = admin.locator('textarea').last();
  await body.fill('let n=1\nif(_raw!=""){x=1}else{x=2}');
  await body.blur();

  await expect(body).toHaveValue('let n = 1;\nif (_raw != "") {\n  x = 1;\n} else {\n  x = 2;\n}');
  await expect(admin.getByText('the local n is never read', { exact: true })).toBeVisible();
});

// A4, the whole trip. Save pressed straight from a code field saves the field as it is laid out, however slowly the
// layout comes back.
test('A4: a save pressed from a code field saves its layout', async ({ admin, leader, api }) => {
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });

  await goto(admin, leader, '#/build/pipelines/orders');
  await admin
    .locator('.card-head')
    .getByRole('button', { name: /line\(s\) of code/ })
    .click();
  const body = admin.locator('textarea').last();
  await body.fill('x=2');
  await admin.route('**/api/preview/format', async (route) => {
    await new Promise((resolve) => setTimeout(resolve, 1000));
    await route.continue();
  });
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  await expect(admin.getByText('Saved.')).toBeVisible();
  await expect(body).toHaveValue('x = 2;');
  await expect(admin.getByText('Unsaved', { exact: true })).toHaveCount(0);
  const saved = (await api.get(`/api/areas/shared/pipelines/orders${ON}`)).pipeline;
  expect(saved.steps[0].body).toBe('x = 2;');
});

// A6, a failing test opened in the editor: its rows that differ are marked, found, and say what the test locks.
test('A6: a test opened in the editor marks the rows that differ from what it locks', async ({
  admin,
  leader,
  api,
}) => {
  const pipeline = (body: string) =>
    api.put(`/api/areas/shared/pipelines/orders${ON}`, {
      id: 'orders',
      name: 'orders',
      steps: [
        {
          type: 'parser',
          id: 'body',
          input: '_raw',
          kind: { type: 'json' },
          declared: [
            { name: 'id', type: 'i64' },
            { name: 'total', type: 'f64' },
          ],
        },
        { type: 'code', id: 'code-1', filter: 'true', disabled: false, body },
      ],
    });
  await pipeline('tax = total * 0.1;');
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted(
      ['{"id":1,"total":20}', '{"id":2,"total":0}', '{"id":3,"total":12}'].map((_raw) => ({
        _raw,
      })),
    ),
  });
  await api.put(`/api/areas/shared/tests/orders-tax${ON}`, {
    name: 'orders are taxed at 10%',
    pipeline: 'orders',
    sample: 'orders-sample',
    fields: ['id', 'tax', 'total'],
    rows: [0, 1, 2],
  });
  // Twice the tax: the rows with a total differ, the one without does not.
  await pipeline('tax = total * 0.2;');

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample?test=orders-tax');
  await expect(admin.locator('tr.grid-row.differs')).toHaveCount(2, { timeout: 30_000 });
  await expect(admin.locator('tr.grid-row.differs .index-cell')).toHaveText(['0', '2']);

  // Open, the row says what the test locks beside what this run made.
  const record = admin.getByRole('row', { name: 'record 0' });
  await expect(record).toBeVisible();
  await expect(record.getByText('the test locks: 2')).toBeVisible();

  // The find box narrows to them.
  const search = admin.getByRole('combobox', { name: 'Search the output' });
  await search.click();
  await admin
    .getByRole('listbox', { name: 'Suggestions' })
    .getByRole('option', { name: /Differs from the test\s*2/ })
    .click();
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();

  // Fixed, nothing differs.
  await pipeline('tax = total * 0.1;');
  await admin.reload();
  await expect(admin.getByRole('button', { name: 'Lock this test again' })).toBeEnabled({
    timeout: 30_000,
  });
  await expect(admin.locator('tr.grid-row.differs')).toHaveCount(0);
});

// A6, a long array that differs from the test: its line names the elements that differ and jumps to each.
test('A6: an array that differs from the test names its elements and jumps to each', async ({
  admin,
  leader,
  api,
}) => {
  const pipeline = (body: string) =>
    api.put(`/api/areas/shared/pipelines/orders${ON}`, {
      id: 'orders',
      name: 'orders',
      steps: [
        {
          type: 'parser',
          id: 'body',
          input: '_raw',
          kind: { type: 'json' },
          declared: [
            { name: 'id', type: 'i64' },
            { name: 'scores', type: { type: 'array', of: 'i64' } },
          ],
        },
        ...(body ? [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body }] : []),
      ],
    });
  await pipeline('');
  const scores = Array.from({ length: 1000 }, (_, i) => i * 3);
  await api.put(`/api/areas/shared/samples/orders-sample${ON}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: JSON.stringify({ id: 1, scores }) }]),
  });
  await api.put(`/api/areas/shared/tests/orders-scores${ON}`, {
    name: 'orders keep their scores',
    pipeline: 'orders',
    sample: 'orders-sample',
    fields: ['id', 'scores'],
    rows: [0],
  });
  await pipeline('scores[4] = 13; scores[17] = 52; scores[912] = 2737;');

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample?test=orders-scores');
  const record = admin.getByRole('row', { name: 'record 0' });
  const row = record.locator('.group-row');
  await expect(row).toContainText('3 differ:', { timeout: 30_000 });
  const scoresGroup = row.getByRole('button', { name: /scores/ });
  if ((await scoresGroup.getAttribute('aria-expanded')) !== 'true') await scoresGroup.click();
  await expect(record.locator('[data-path="scores[4]"]')).toContainText('the test locks: 12');
  await expect(record.getByRole('button', { name: 'next difference: [912]' })).toBeVisible();

  await row.getByRole('button', { name: '[912]' }).click();
  const far = record.locator('[data-path="scores[912]"]');
  await expect(far).toContainText('the test locks: 2736');
  await expect(far).toBeInViewport();
  // Only the page that holds the element is drawn, with a line before and a line after for the others.
  await expect(record.getByText('[0] to [879] not shown')).toBeVisible();
  await expect(record.getByText('[920] to [999] not shown')).toBeVisible();
  await expect(record.locator('[data-path="scores[4]"]')).toHaveCount(0);
  await record.getByRole('button', { name: 'show earlier' }).click();
  await expect(record.getByText('[0] to [839] not shown')).toBeVisible();
});

// A6, samples become tests.
test('A6: a sample locked as a test passes, and a save that breaks it is allowed and shows it failing', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const lock = admin.getByRole('button', { name: 'Lock this as a test' });
  await expect(lock).toBeEnabled({ timeout: 15_000 });
  await lock.click();

  const dialog = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await expect(dialog.getByText('4 fields on 3 rows')).toBeVisible();
  await dialog.getByRole('textbox', { name: 'Name' }).fill('orders keep every order');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  // Locked, the test is open where it was locked.
  await expect(admin.getByRole('button', { name: 'Lock this test again' })).toBeEnabled();

  await goto(admin, leader, '#/build/tests');
  const testRow = admin.getByRole('row', { name: /orders keep every order/ });
  await expect(testRow).toContainText('_raw, coupon, id, total on 3 rows');
  await expect(testRow).toContainText('Passing', { timeout: 15_000 });

  // Break it: a step that drops the second order.
  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await admin.getByRole('button', { name: 'Add step' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Drop', exact: true }).click();
  await admin.getByLabel(/^drop when this is true/).fill('id == 2');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('Saved.')).toBeVisible();

  // The save runs the pipeline's tests again: the sample menu counts the failing one and marks it.
  const menu = admin.getByRole('button', { name: 'Choose a sample' });
  await expect(menu).toContainText('1 failing', { timeout: 15_000 });
  await menu.click();
  await expect(
    admin
      .getByRole('listbox', { name: 'Tests' })
      .getByRole('option', { name: /orders keep every order/ }),
  ).toContainText('Failing');
  // Opened, the test keeps the count on the chip.
  await admin
    .getByRole('listbox', { name: 'Tests' })
    .getByRole('option', { name: /orders keep every order/ })
    .click();
  await expect(menu).toHaveAccessibleName(/test orders keep every order, 1 test failing/);
  await expect(menu).toContainText('1 failing');

  // The Pipelines list counts it too, and its count opens the Tests tab narrowed to the pipeline's tests.
  await goto(admin, leader, '#/build/pipelines');
  await admin
    .locator('.row', { hasText: 'orders' })
    .getByRole('link', { name: /1 test/ })
    .click();
  await expect(admin).toHaveURL(/#\/build\/tests\?only=/);
  await expect(admin.getByText('Showing 1 of 1')).toBeVisible();

  // The Tests tab lists it under its pipeline, says why it fails, and offers to open or delete it.
  await expect(admin.getByRole('row', { name: 'orders', exact: true })).toBeVisible();
  await expect(testRow).toContainText('Failing', { timeout: 15_000 });
  await expect(admin.getByText('1 failing')).toBeVisible();
  await expect(admin.getByText('Row 1 differs from what the test locks.')).toBeVisible();
  await expect(testRow.getByRole('link', { name: 'Open' })).toBeVisible();
  await testRow.getByRole('button', { name: /^More actions for/ }).click();
  await admin.getByRole('button', { name: 'Delete', exact: true }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Delete' }).click();
  await expect(admin.getByText('No tests locked yet.', { exact: false })).toBeVisible();
});

// A11, a test checks the fields and rows on screen, and nothing else.
test('A11: a test locks the fields and rows on screen, and a change to anything else leaves it passing', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(
    api,
    'orders',
    [
      { name: 'id', type: 'i64' },
      { name: 'coupon', type: 'str' },
    ],
    { id: 'orders-sample', name: 'orders', records: ORDERS },
  );
  const code = (body: string) =>
    api.put(`/api/areas/shared/pipelines/orders${ON}`, {
      id: 'orders',
      name: 'orders',
      steps: [
        {
          type: 'parser',
          id: 'body',
          input: '_raw',
          kind: { type: 'json' },
          declared: [
            { name: 'id', type: 'i64' },
            { name: 'coupon', type: 'str' },
          ],
        },
        { type: 'code', id: 'code-1', filter: 'true', disabled: false, body },
      ],
    });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  for (const field of ['_raw', 'coupon', 'total']) {
    await admin.getByRole('searchbox', { name: 'Find a field' }).fill(field);
    await admin.getByRole('group', { name: 'Fields' }).getByRole('checkbox').uncheck();
  }
  await admin.keyboard.press('Escape');
  await admin.getByRole('combobox', { name: 'Search the output' }).fill('coupon == "SPRING"');
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();
  await expect(admin.getByText('The 1 field on 2 rows on screen')).toBeVisible();
  await admin.getByRole('button', { name: 'Lock this as a test' }).click();

  const dialog = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await expect(dialog.getByText('1 field on 2 rows', { exact: true })).toBeVisible();
  await dialog.getByRole('textbox', { name: 'Name' }).fill('spring orders keep their id');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await expect(dialog).toHaveCount(0);
  await goto(admin, leader, '#/build/tests');
  const testRow = admin.getByRole('row', { name: /spring orders keep their id/ });
  await expect(testRow).toContainText('id on 2 rows');
  await expect(testRow).toContainText('Passing', { timeout: 15_000 });
  const locked = (
    await api.get(
      `/api/areas/shared/tests/${encodeURIComponent('spring orders keep their id')}${ON}`,
    )
  ).test;
  expect([locked.table, locked.shown]).toEqual([
    { columns: [{ name: 'id', type: 'i64' }], rows: [{ values: [1] }, { values: [3] }] },
    [{ row: 0 }, { row: 2 }],
  ]);

  // A field it does not check, and a row it does not check, change: it still passes.
  await code('coupon = "FALL"; if (id == 2) { id = 20; }');
  await admin.reload();
  await expect(testRow).toContainText('Passing', { timeout: 15_000 });
  await code('id = id + 1;');
  await admin.reload();
  await expect(testRow).toContainText('Failing', { timeout: 15_000 });
});

// A11, a lock refused because the branch moved says so in the dialog, as any save does.
test('A11: a lock the branch moved under says so in its dialog, and locks once reloaded', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });
  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const lock = admin.getByRole('button', { name: 'Lock this as a test' });
  await expect(lock).toBeEnabled({ timeout: 15_000 });
  // Someone else saves the branch.
  await api.put(`/api/areas/shared/samples/other${ON}`, {
    id: 'other',
    name: 'other',
    ...pasted([{ _raw: '{"id":9}' }]),
  });
  await lock.click();
  const dialog = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await dialog.getByRole('textbox', { name: 'Name' }).fill('orders keep their id');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await expect(dialog.getByText('This branch moved while you were editing.')).toBeVisible();
  await expect(dialog.getByRole('button', { name: 'Lock' })).toHaveCount(0);
  // Reloaded past their save, the lock goes through.
  await dialog.getByRole('button', { name: /^Discard mine, reload/ }).click();
  await expect(lock).toBeEnabled({ timeout: 15_000 });
  await lock.click();
  await dialog.getByRole('textbox', { name: 'Name' }).fill('orders keep their id');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await expect(dialog).toHaveCount(0);
  const { tests } = await api.get(`/api/areas/shared/tests${ON}`);
  expect(tests.map((t: { name: string }) => t.name)).toEqual(['orders keep their id']);
});

// A11, when a lock is refused because the branch moved, the dialog can save it on a new branch.
test('A11: a lock the branch moved under is put on a new branch', async ({
  admin,
  leader,
  api,
}) => {
  const sample = { id: 'orders-sample', name: 'orders', records: ORDERS };
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], sample);
  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const lock = admin.getByRole('button', { name: 'Lock this as a test' });
  await expect(lock).toBeEnabled({ timeout: 15_000 });
  await api.put(`/api/areas/shared/samples/other${ON}`, {
    id: 'other',
    name: 'other',
    ...pasted([{ _raw: '{"id":9}' }]),
  });
  await lock.click();
  const dialog = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await dialog.getByRole('textbox', { name: 'Name' }).fill('orders keep their id');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await dialog.getByRole('button', { name: 'Put my edit on a new branch' }).click();
  await dialog.getByPlaceholder('a name for the branch').fill('fork');
  await admin.keyboard.press('Enter');
  await expect(dialog).toHaveCount(0);
  const { tests } = await api.get('/api/areas/shared/tests?branch=fork');
  expect(tests.map((t: { name: string }) => t.name)).toEqual(['orders keep their id']);
});

// A11, what a test locks is what the leader made: a float with no fraction stays a float, and a long integer keeps
// every digit, so the test passes the moment it is locked.
test('A11: a test locking a whole float and a long integer passes at once', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ORDERS,
  });
  await api.put(`/api/areas/shared/pipelines/orders${ON}`, {
    id: 'orders',
    name: 'orders',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'id', type: 'i64' }],
      },
      {
        type: 'code',
        id: 'code-1',
        filter: 'true',
        disabled: false,
        body: 'whole = 10.0; big = 9007199254740993;',
      },
    ],
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const lock = admin.getByRole('button', { name: 'Lock this as a test' });
  await expect(lock).toBeEnabled({ timeout: 15_000 });
  await lock.click();
  const dialog = admin.getByRole('dialog', { name: 'Lock this as a test' });
  await dialog.getByRole('textbox', { name: 'Name' }).fill('orders keep their numbers');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await expect(dialog).toHaveCount(0);
  await goto(admin, leader, '#/build/tests');

  const testRow = admin.getByRole('row', { name: /orders keep their numbers/ });
  await expect(testRow).toContainText('big');
  await expect(testRow).toContainText('Passing', { timeout: 15_000 });
  // Read as text: JSON.parse would round the long integer and turn 10.0 into 10.
  const stored = await (
    await api.ctx.fetch(
      `/api/areas/shared/tests/${encodeURIComponent('orders keep their numbers')}${ON}`,
    )
  ).text();
  expect(stored).toContain('{"name":"big","type":"i64","value":9007199254740993}');
  expect(stored).toContain('{"name":"whole","type":"f64","value":10.0}');
});

// A6, a pipeline's output as a sample, for another pipeline, such as an enrichment, to run over and lock a test on.
test('A6: the output fields and rows on screen are saved as a sample that another pipeline runs over', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(
    api,
    'orders',
    [
      { name: 'id', type: 'i64' },
      { name: 'total', type: 'f64' },
    ],
    { id: 'orders-sample', name: 'orders', records: ORDERS },
  );
  await api.put(`/api/areas/shared/pipelines/enrich${ON}`, {
    id: 'enrich',
    name: 'enrich',
    steps: [
      { type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'enriched = true;' },
    ],
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  await admin.getByRole('combobox', { name: 'Search the output' }).fill('SPRING');
  await expect(admin.getByText('2 of 3 rows')).toBeVisible();
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  await admin.getByRole('searchbox', { name: 'Find a field' }).fill('coupon');
  await admin.getByRole('group', { name: 'Fields' }).getByRole('checkbox').uncheck();
  await admin.keyboard.press('Escape');
  const dialog = admin.getByRole('dialog');

  // Loading the rows saves nothing, so Cancel is live while they load, and their late answer is dropped.
  let answer = () => {};
  const held = new Promise<void>((resolve) => (answer = resolve));
  await admin.route('**/preview/pipeline*', async (route) => {
    if (route.request().postDataJSON()?.as_sample) await held;
    await route.continue();
  });
  await admin.getByRole('button', { name: 'Save or download', exact: true }).click();
  await admin.getByRole('button', { name: /^Save output as sample/ }).click();
  await expect(dialog.getByRole('button', { name: 'Loading…' })).toBeDisabled();
  await dialog.getByRole('button', { name: 'Cancel' }).click();
  await expect(dialog).toHaveCount(0);
  answer();
  await admin.unrouteAll({ behavior: 'wait' });

  await admin.getByRole('button', { name: 'Save or download', exact: true }).click();
  await admin.getByRole('button', { name: /^Save output as sample/ }).click();
  await expect(dialog.getByText('2 records')).toBeVisible();
  await dialog.getByLabel('Name').fill('orders, parsed');
  await admin.screenshot({ path: test.info().outputPath('save-output.png'), fullPage: true });
  await dialog.getByRole('button', { name: 'Save sample' }).click();
  await expect(dialog).toHaveCount(0);

  const listed = (await api.get(`/api/areas/shared/samples${ON}`)).samples;
  const made = listed.find((s: { name: string }) => s.name === 'orders, parsed');
  expect(made.records).toBe(2);
  expect(made.source).toBeUndefined();
  const saved = (await api.get(`/api/areas/shared/samples/${made.id}${ON}`)).sample;
  expect(saved.columns).toContainEqual({ name: 'total', type: 'f64' });
  // The fields on screen, and no others.
  expect(saved.columns.map((c: { name: string }) => c.name)).not.toContain('coupon');
  const rows = recordsOf(saved);
  expect(rows.map((r) => r.id)).toEqual([1, 3]);
  // The fields say how the pipeline made these records from the sample: the leader writes them in place of a
  // capture's.
  const how = rows[0].__capture;
  expect(how).toMatchObject({ pipeline: 'orders', sample: 'orders-sample' });

  // Typed as the first pipeline wrote it, so `total` compares as a number.
  await goto(admin, leader, `#/build/pipelines/enrich/for/${made.id}`);
  await expect(admin.getByRole('button', { name: 'Choose a sample' })).toContainText('2 records');
  await admin.getByRole('combobox', { name: 'Search the output' }).fill('total > 15');
  await expect(admin.getByText('ƒ expression')).toBeVisible();
  await expect(admin.getByText('1 of 2 rows')).toBeVisible();
});

// A8, bad rows go somewhere.
test('A8: while authoring, a row that fails to parse is shown failing, with why', async ({
  admin,
  leader,
  api,
}) => {
  await jsonPipeline(api, 'orders', [{ name: 'id', type: 'i64' }], {
    id: 'orders-sample',
    name: 'orders',
    records: ['{"id":1}', '{"id":"two"}', 'not json'],
  });

  await goto(admin, leader, '#/build/pipelines/orders/for/orders-sample');
  const grid = admin.getByRole('table').filter({ hasText: '#' }).last();
  // Three rows, and the first that failed opened.
  await expect(grid.getByRole('row')).toHaveCount(5, { timeout: 15_000 });
  await expect(admin.getByRole('button', { name: 'row 1', exact: true })).toHaveAttribute(
    'aria-expanded',
    'true',
  );

  // The grid carries each exception in the row itself, and an opened row unfolds it.
  await expect(grid.getByRole('cell', { name: /"kind":"UnparsableField"/ })).toBeVisible();
  await expect(grid.getByRole('cell', { name: /"kind":"Unparsable"/ })).toBeVisible();
  // Under the row's head, after the step that raised it, and as the unfolded exception's message.
  const why = (message: string) => async () => {
    await expect(admin.getByText(message, { exact: true })).toHaveCount(1);
    await expect(grid.locator('.exception', { hasText: message })).toHaveText(
      /^\s*Step \d+ · Parser · .*: /,
    );
  };
  await why('_raw.id is "two", which could not parse as i64 in id')();
  await admin.getByRole('button', { name: 'row 2', exact: true }).click();
  await why('_raw is "not json", which json could not parse')();
});

// A8, bad rows go somewhere.
test('A8: a route sends its unparseable rows where the analyst says, and the preview shows it', async ({
  admin,
  leader,
  api,
}) => {
  await webRoutes(api, ['{"status":200}', 'not json']);

  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /^storefront/ }).click();
  // A route that answers nothing itself shows its own Exceptions once asked, open.
  await showExceptions(admin, admin.locator('.box.pipe'));
  await admin.getByRole('radio', { name: 'parse: deliver' }).click();
  await pick(admin.getByRole('combobox', { name: 'parse: add destination' }), 'es-dlq');
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.routes[0].exceptions).toEqual({
    categories: { parse: { deliver: ['es-dlq'] } },
  });

  await admin.getByRole('link', { name: 'Route a sample' }).click();
  const bad = admin.getByRole('table').getByRole('row', { name: /^row 1 / });
  await expect(bad).toContainText('Unparsable');
  await expect(bad).toContainText('deliver');
  await expect(bad).toContainText('es-dlq');
  await expect(bad).not.toContainText('es-web');
  // The failing record is the one open.
  await expect(admin.getByRole('table').getByRole('row', { name: 'record 1' })).toContainText(
    'Unparsable',
  );
  await expect(admin.getByRole('table').getByRole('row', { name: /^row 0 / })).toContainText(
    'es-web',
  );
});

/** A pipeline that parses `store` and looks it up in `table` by `keyColumn`, writing `valueColumn` under `region`,
 * and a sample of three stores. */
async function storesPipeline(api: Api, table: string, keyColumn: string, valueColumn: string) {
  await api.put(`/api/areas/shared/pipelines/stores${ON}`, {
    id: 'stores',
    name: 'stores',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'store', type: 'str' }],
      },
      {
        type: 'lookup',
        id: 'region',
        input: 'store',
        table,
        matchKind: 'exact',
        multiplicity: 'first',
        keyColumn,
        into: 'region',
        outputs: [valueColumn],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/stores-sample${ON}`, {
    id: 'stores-sample',
    name: 'sales',
    ...pasted(['{"store":"s1"}', '{"store":"s2"}', '{"store":"s9"}'].map((raw) => ({ _raw: raw }))),
  });
}

/** Opens the `stores` pipeline over its sample and expects each store's region, `—` where none matched. */
async function expectRegions(page: Page, leader: Leader) {
  await goto(page, leader, '#/build/pipelines/stores/for/stores-sample');
  const grid = page.getByRole('table').filter({ hasText: 'region' }).last();
  await expect(grid.getByRole('row', { name: /^row 0 / })).toContainText('west', {
    timeout: 15_000,
  });
  await expect(grid.getByRole('row', { name: /^row 1 / })).toContainText('east');
  await expect(grid.getByRole('row', { name: /^row 2 / })).not.toContainText(/west|east/);
}

// A9, reference data.
test('A9: a lookup table typed in by hand enriches the records of a pipeline that names it', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/lookups');
  await expect(admin.getByRole('heading', { name: 'Lookup Tables' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add table' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Built by hand' }).click();
  await dialog.getByLabel('id').fill('regions');
  await dialog.getByRole('button', { name: 'Add' }).click();
  await expect(dialog).toBeHidden();

  await admin.getByRole('button', { name: '+ row' }).click();
  await admin.getByRole('button', { name: '+ row' }).click();
  await admin.getByLabel('row 1 key').fill('s1');
  await admin.getByLabel('row 1 value').fill('west');
  await admin.getByLabel('row 2 key').fill('s2');
  await admin.getByLabel('row 2 value').fill('east');
  // A column keeps its type through a rename.
  await admin.getByRole('combobox', { name: 'value type' }).selectOption('str');
  const name = admin.getByLabel('column name').nth(1);
  await name.fill('region');
  await expect(admin.getByRole('combobox', { name: 'region type' })).toHaveValue('str');
  await name.fill('value');
  // Renaming `key` through `value` and `valuex` neither changes `value`'s type nor gives `key` its type.
  const key = admin.getByLabel('column name').nth(0);
  await key.fill('');
  await key.pressSequentially('valuex');
  await key.fill('key');
  await expect(admin.getByRole('combobox', { name: 'value type' })).toHaveValue('str');
  await expect(admin.getByRole('combobox', { name: 'key type' })).toHaveValue('variant');
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.lookupTables).toEqual([
    {
      id: 'regions',
      type: 'inline',
      headers: ['key', 'value'],
      rows: [
        ['s1', 'west'],
        ['s2', 'east'],
      ],
      fields: [{ name: 'value', type: 'str' }],
    },
  ]);

  await storesPipeline(api, 'regions', 'key', 'value');
  await expectRegions(admin, leader);
});

// A grok pattern declared once on the Grok patterns page is named by a pipeline's grok step, whose preview reads
// the field the shared pattern captures.
test('a grok pattern added on its page is named by a grok step in a pipeline', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/grok');
  await expect(admin.getByRole('heading', { name: 'Grok patterns' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add pattern' }).click();
  await admin.getByRole('textbox', { name: 'name', exact: true }).fill('WORD');
  await expect(admin.getByText('WORD is a built-in pattern')).toBeVisible();
  await admin.getByRole('textbox', { name: 'name', exact: true }).fill('STORE');
  await admin.getByRole('textbox', { name: 'STORE pattern' }).fill('store-%{INT:store}');
  // A row the search shows stays while its name is typed away from the search.
  const search = admin.getByRole('searchbox', { name: 'Search patterns' });
  await search.fill('STOR');
  await expect(admin.getByRole('cell', { name: 'WORD', exact: true })).toBeHidden();
  await admin.getByRole('textbox', { name: 'name', exact: true }).fill('SHOP');
  await expect(admin.getByRole('textbox', { name: 'SHOP pattern' })).toBeVisible();
  await admin.getByRole('textbox', { name: 'name', exact: true }).fill('STORE');
  await search.fill('');
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.grokPatterns).toEqual([{ id: 'STORE', pattern: 'store-%{INT:store}' }]);

  await api.put(`/api/areas/shared/pipelines/stores${ON}`, {
    id: 'stores',
    name: 'stores',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'grok', patterns: ['%{STORE}'] },
        declared: [{ name: 'store', type: 'i64' }],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/stores-sample${ON}`, {
    id: 'stores-sample',
    name: 'sales',
    ...pasted([{ _raw: 'store-7' }]),
  });
  await goto(admin, leader, '#/build/pipelines/stores/for/stores-sample');
  const grid = admin.getByRole('table').filter({ hasText: 'store' }).last();
  await expect(grid.getByRole('row', { name: /^row 0 / })).toContainText('7', { timeout: 15_000 });
});

// A9, reference data. Choosing the file commits it; the Save after it must not read that commit as somebody
// else's. Each column is saved with the type its cells are guessed to have.
test('A9: an uploaded CSV lookup table enriches the records of a pipeline that names it', async ({
  admin,
  leader,
  api,
}, testInfo) => {
  const file = testInfo.outputPath('stores.csv');
  fs.writeFileSync(file, 'store,region,floor\ns1,west,1\ns2,east,2\n');

  await goto(admin, leader, '#/build/lookups');
  await admin.getByRole('button', { name: '+ Add table' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'CSV file' }).click();
  await dialog.getByLabel('id').fill('store-regions');
  await dialog.getByRole('button', { name: 'Add' }).click();
  await expect(dialog).toBeHidden();

  await admin.getByRole('tab', { name: 'File' }).click();
  await admin.getByLabel(/^CSV file/).setInputFiles(file);
  await expect(admin.getByText('already committed to the branch')).toBeVisible();
  await admin.getByRole('tab', { name: 'Rows' }).click();
  await expect(admin.getByLabel('row 2 region')).toHaveValue('east');
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.lookupTables).toMatchObject([{ id: 'store-regions', type: 'csv' }]);
  expect(saved.config.lookupTables[0].fields).toEqual([
    { name: 'store', type: 'str' },
    { name: 'region', type: 'str' },
    { name: 'floor', type: 'i64' },
  ]);

  await storesPipeline(api, 'store-regions', 'store', 'region');
  await expectRegions(admin, leader);
  // The table saves no copy of the file's columns: the step reads them from the file.
  await openLookupStep(admin);
  const key = admin.getByRole('combobox', { name: 'key / match column' });
  await expect(key).toHaveValue('store');
  expect(await choicesOf(key)).toEqual(['store', 'region', 'floor']);

  // A group's pipeline may name the shared table, whose file is read from `shared/`.
  await api.post(`/api/worker-groups${ON}`, { id: 'west', name: 'west', hue: null });
  await api.put(`/api/areas/west/pipelines/west-stores${ON}`, {
    id: 'west-stores',
    name: 'west-stores',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'store', type: 'str' }],
      },
      {
        type: 'lookup',
        id: 'west-region',
        input: 'store',
        table: 'store-regions',
        matchKind: 'exact',
        multiplicity: 'first',
        keyColumn: 'store',
        into: 'region',
        outputs: ['region'],
      },
    ],
  });
  await admin.evaluate(() => localStorage.setItem('smeltr-scope', 'west'));
  await goto(admin, leader, '#/build/pipelines/west-stores');
  await admin.reload();
  await openLookupStep(admin);
  await expect(key).toHaveValue('store');
  expect(await choicesOf(key)).toEqual(['store', 'region', 'floor']);
});

/** Opens the pipeline's lookup step, on the page the pipeline is open on. */
async function openLookupStep(page: Page) {
  const card = page.locator('.card', {
    has: page.locator('.card-head', { hasText: /^\s*lookup/i }),
  });
  await card.locator(':scope > .card-head > .expander').click({ position: { x: 8, y: 8 } });
}

// A9, reference data. A long column name and a long destination each shrink, so neither covers the other and the
// destination stays inside the list.
test('A9: a lookup output with a long name and destination keeps both on its row', async ({
  admin,
  leader,
  api,
}) => {
  const long = 'a_column_name_long_enough_to_run_past_the_edge_of_the_step_card_on_its_own';
  await api.put(`/api/areas/shared/lookups${ON}`, [
    { id: 'users', type: 'inline', headers: ['user', long], rows: [['alice', 'x']] },
  ]);
  await api.put(`/api/areas/shared/pipelines/owners${ON}`, {
    id: 'owners',
    name: 'owners',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'user', type: 'str' }],
      },
      {
        type: 'lookup',
        id: 'owner',
        input: 'user',
        table: 'users',
        matchKind: 'exact',
        multiplicity: 'best',
        keyColumn: 'user',
        into: 'enrichment.from_the_user_directory.owner_details',
        outputs: [long],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/owners');
  await openLookupStep(admin);
  const name = (await admin
    .getByRole('checkbox', { name: long, exact: true })
    .locator('..')
    .boundingBox())!;
  const to = (await admin.getByText(/^→ enrichment\./).boundingBox())!;
  const list = (await admin.getByRole('group', { name: 'Fields' }).boundingBox())!;
  expect(name.x + name.width).toBeLessThanOrEqual(to.x);
  expect(to.x + to.width).toBeLessThanOrEqual(list.x + list.width);
  // Each carries its full text as a title, so hovering shows it whole.
  await expect(admin.getByTitle(long, { exact: true })).toBeVisible();
  await expect(
    admin.getByTitle(`enrichment.from_the_user_directory.owner_details.${long}`, { exact: true }),
  ).toBeVisible();
});

// A9, reference data. An MMDB lookup's outputs are ticked in a tree of the paths the file's records hold, and one
// the file does not hold says so.
test('A9: an MMDB lookup ticks its outputs in the paths the file holds', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/lookups');
  await admin.getByRole('button', { name: '+ Add table' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'MaxMind DB (MMDB) file' }).click();
  await dialog.getByLabel('id').fill('geo');
  await dialog.getByRole('button', { name: 'Add' }).click();
  await expect(dialog).toBeHidden();
  await admin.getByRole('tab', { name: 'File' }).click();
  await admin.getByLabel(/^MMDB file/).setInputFiles(MMDB_FIXTURE);
  await expect(admin.getByText('already committed to the branch')).toBeVisible();
  // Each path its records hold is guessed the type of its values, and a guess can be changed.
  await admin.getByRole('tab', { name: 'Fields' }).click();
  await expect(admin.getByRole('combobox', { name: 'country.iso_code type' })).toHaveValue('str');
  await admin.getByRole('combobox', { name: 'city.names.en type' }).selectOption('variant');
  await saveAndWait(admin);
  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.lookupTables[0].fields).toEqual([
    { name: 'country.iso_code', type: 'str' },
    { name: 'country.names.en', type: 'str' },
  ]);

  await api.put(`/api/areas/shared/pipelines/geoip${ON}`, {
    id: 'geoip',
    name: 'geoip',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'ip', type: 'str' }],
      },
      {
        type: 'lookup',
        id: 'geo',
        input: 'ip',
        table: 'geo',
        matchKind: 'cidr',
        multiplicity: 'best',
        keyColumn: '',
        into: 'geo',
        outputs: ['country.iso_code', 'country.nosuch'],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/geo-sample${ON}`, {
    id: 'geo-sample',
    name: 'addresses',
    ...pasted([{ _raw: '{"ip":"10.1.5.5"}' }]),
  });
  await goto(admin, leader, '#/build/pipelines/geoip/for/geo-sample');
  await openLookupStep(admin);
  // Every path the fixture's records give a value at, and the one the file does not hold.
  for (const path of ['city.names.en', 'country.iso_code', 'country.names.en', 'country.nosuch'])
    await expect(admin.getByRole('checkbox', { name: path, exact: true })).toBeVisible();
  await expect(
    admin.getByRole('checkbox', { name: 'country.iso_code', exact: true }),
  ).toBeChecked();
  await expect(admin.getByRole('checkbox', { name: 'country', exact: true })).not.toBeChecked();
  await expect(admin.getByText('(not in this table)')).toBeVisible();
  await expect(admin.getByText('→ geo.country.iso_code', { exact: true })).toBeVisible();
  // Each destination starts where the others do, whatever its length.
  const left = async (text: string) =>
    (await admin.getByText(text, { exact: true }).boundingBox())?.x;
  expect(await left('→ geo.country.nosuch')).toBeCloseTo(
    (await left('→ geo.country.iso_code'))!,
    0,
  );

  const row = admin
    .getByRole('table')
    .filter({ hasText: 'geo' })
    .last()
    .getByRole('row', { name: /^row 0 / });
  await expect(row).toContainText('US', { timeout: 15_000 });
  await expect(row).not.toContainText('United States');
  // Ticking the country ticks each value under it.
  await admin.getByRole('checkbox', { name: 'country', exact: true }).check();
  await expect(
    admin.getByRole('checkbox', { name: 'country.names.en', exact: true }),
  ).toBeChecked();
  await expect(row).toContainText('United States', { timeout: 15_000 });
});

// A10, sources and destinations from a form.
test('A10: adding a source asks first how the group reads it, then shows that kind with the others a chip away', async ({
  admin,
  leader,
}) => {
  for (const scheme of ['light', 'dark'] as const) {
    await admin.emulateMedia({ colorScheme: scheme });
    await goto(admin, leader, '#/build/sources');
    await admin.getByRole('button', { name: '+ Add source' }).click();
    const dialog = admin.getByRole('dialog');
    await expect(dialog.getByRole('button', { name: /^Pull, all workers/ })).toBeVisible();
    await expect(dialog.getByRole('button', { name: /^Local, each worker/ })).toBeVisible();
    await dialog.screenshot({ path: test.info().outputPath(`source-kinds-${scheme}.png`) });

    await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
    const kinds = dialog.getByRole('group', { name: 'Kinds' });
    await expect(
      kinds.getByRole('button', { name: 'Pull, one worker', exact: true }),
    ).toHaveAttribute('aria-pressed', 'true');
    await expect(dialog.getByRole('button', { name: 'S3 listing', exact: true })).toBeVisible();
    await expect(dialog.getByRole('button', { name: 'Kafka', exact: true })).toBeHidden();

    // The chip's own `?` explains it without changing the filter.
    await kinds.getByRole('button', { name: 'About Pull, one worker' }).click();
    await expect(admin.getByText('More workers do not read it faster.')).toBeVisible();
    await expect(
      kinds.getByRole('button', { name: 'Pull, one worker', exact: true }),
    ).toHaveAttribute('aria-pressed', 'true');
    await dialog.screenshot({ path: test.info().outputPath(`source-kind-catalog-${scheme}.png`) });
    await kinds.getByRole('button', { name: 'About Pull, one worker' }).click();

    await kinds.getByRole('button', { name: 'All', exact: true }).click();
    await expect(dialog.getByRole('button', { name: 'Kafka', exact: true })).toBeVisible();

    // Back from a type's form returns to the kind chosen last, and back again to the question.
    await kinds.getByRole('button', { name: 'Pull, all workers', exact: true }).click();
    await dialog.getByRole('button', { name: 'Kafka', exact: true }).click();
    await dialog.getByRole('button', { name: 'Back', exact: true }).click();
    await expect(
      kinds.getByRole('button', { name: 'Pull, all workers', exact: true }),
    ).toHaveAttribute('aria-pressed', 'true');
    await dialog.getByRole('button', { name: 'Back', exact: true }).click();
    await expect(dialog.getByRole('button', { name: /^Pull, all workers/ })).toBeVisible();
    await dialog.getByRole('button', { name: 'Cancel' }).click();
  }
});

test("A10: a Kafka source's group id is blank under Advanced, reading as its worker group's", async ({
  admin,
  leader,
}) => {
  const groupId = async (scope: string) => {
    await admin.evaluate((s) => localStorage.setItem('smeltr-scope', s), scope);
    await goto(admin, leader, '#/build/sources');
    await admin.reload();
    await admin.getByRole('button', { name: '+ Add source' }).click();
    const dialog = admin.getByRole('dialog');
    await dialog.getByRole('button', { name: /^Pull, all workers/ }).click();
    await dialog.getByRole('button', { name: 'Kafka', exact: true }).click();
    const field = dialog.getByRole('textbox', { name: 'group id' });
    await expect(field).toBeHidden();
    await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await expect(field).toHaveValue('');
    await dialog.getByRole('button', { name: 'About group id' }).click();
    await admin.screenshot({ path: test.info().outputPath(`kafka-group-id-${scope}.png`) });
    return field.getAttribute('placeholder');
  };
  expect(await groupId('shared')).toBe('smeltr.<worker group>');
  expect(await groupId('default')).toBe('smeltr.default');
});

// E8, read again from a point. Nothing reads the source here, so this checks what is saved, not the move.
test('E8: a Kafka source is moved to now by changing its start, and the page says saving moves it', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'orders', type: 'kafka', brokers: '127.0.0.1:9', topics: ['orders'] }],
  });
  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  await openSettings(admin, 'orders');
  await expect(
    admin.getByText(
      'Deploying this moves the source to the new position, so records are skipped or read again.',
    ),
  ).toHaveCount(0);
  const asked = Date.now();
  await admin.getByRole('combobox', { name: /^start at/ }).selectOption('timestamp');
  await expect(
    admin.getByText(
      'Deploying this moves the source to the new position, so records are skipped or read again.',
    ),
  ).toBeVisible();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  const [source] = saved.config.sources;
  expect(source.start.type).toBe('timestamp');
  expect(source.start.millis).toBeGreaterThanOrEqual(asked);
  await expect(
    admin.getByText(
      'Deploying this moves the source to the new position, so records are skipped or read again.',
    ),
  ).toHaveCount(0);
});

test.describe('in New York', () => {
  test.use({ timezoneId: 'America/New_York' });

  // E8, read again a range of time. The picker is in the browser's zone, and says so.
  test('E8: a Kafka source is given a start and a stop typed in local time, shown in UTC beside each', async ({
    admin,
    leader,
    api,
  }) => {
    await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
      sources: [{ id: 'orders', type: 'kafka', brokers: '127.0.0.1:9', topics: ['orders'] }],
    });
    await goto(admin, leader, '#/build/sources');
    await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
    await openSettings(admin, 'orders');
    await admin.getByRole('combobox', { name: /^start at/ }).selectOption('timestamp');
    const from = admin.getByLabel(/^from/);
    // Typed a key at a time, as a person does: the year passes through 0002 on its way to 2026.
    await from.press('Home');
    await from.pressSequentially('12012026');
    await from.press('Tab');
    await from.pressSequentially('0900AM');
    await expect(from).toHaveValue('2026-12-01T09:00');
    await expect(from).toHaveAccessibleDescription('UTC-5 · 14:00 UTC');
    await admin.getByRole('combobox', { name: /^stop at/ }).selectOption('timestamp');
    const until = admin.getByLabel(/^until/);
    await until.fill('2026-12-01T21:00');
    await expect(until).toHaveAccessibleDescription('UTC-5 · Dec 2, 02:00 UTC');
    // Left cleared, it goes back to the time it holds.
    await until.fill('');
    await until.blur();
    await expect(until).toHaveValue('2026-12-01T21:00');
    await saveAndWait(admin);

    const [source] = (await api.get(`/api/areas/shared${ON}`)).config.sources;
    expect(source.start).toEqual({ type: 'timestamp', millis: Date.UTC(2026, 11, 1, 14) });
    expect(source.stop).toEqual({ type: 'timestamp', millis: Date.UTC(2026, 11, 2, 2) });
  });
});

test('A10: an S3 source that lists its bucket is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'S3 listing', exact: true }).click();
  await expect(dialog.getByRole('heading', { name: 'new S3 listing source' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('landing');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('landing-zone');
  await dialog.getByRole('textbox', { name: /^prefix/ }).fill('incoming/');
  await dialog.getByRole('combobox', { name: /^after commit/ }).selectOption('move');
  await dialog.getByRole('textbox', { name: /^move prefix/ }).fill('done/');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await expect(dialog.getByRole('combobox', { name: /^read when/ })).toHaveValue('immediately');
  await dialog.getByRole('combobox', { name: /^read when/ }).selectOption('settled');
  await dialog.getByRole('spinbutton', { name: /^list connections/ }).fill('16');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'landing',
      type: 's3List',
      bucket: 'landing-zone',
      prefix: 'incoming/',
      afterCommit: 'move',
      movePrefix: 'done/',
      readWhen: 'settled',
      listConnections: 16,
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^landing\b/ })).toContainText(
    'landing-zone/incoming/',
  );
});

// A10, sources and destinations from a form. Signing in as a service app is the form's default; a token is the
// other choice, and switching keeps nothing of the other way.
test('A10: an Okta source is added from its form as a service app and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'okta-key',
    custody: 'leader-stored',
    description: 'the Okta service app key',
    value: '-----BEGIN PRIVATE KEY-----\nMIIB\n-----END PRIVATE KEY-----\n',
  });

  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'Okta System Log', exact: true }).click();
  await expect(dialog.getByRole('heading', { name: 'new Okta System Log source' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('okta-audit');
  await dialog.getByRole('textbox', { name: /^org/ }).fill('https://acme.okta.com');
  await dialog.getByRole('combobox', { name: /^sign in/ }).selectOption('token');
  await expect(dialog.getByRole('textbox', { name: /^client id/ })).toBeHidden();
  await dialog.getByRole('combobox', { name: /^sign in/ }).selectOption('serviceApp');
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('0oa1b2c3d4e5f6g7h8i9');
  await pick(dialog.getByRole('combobox', { name: 'private key source' }), 'okta-key');
  await dialog.screenshot({ path: test.info().outputPath('okta-source-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'okta-audit',
      type: 'oktaLogs',
      org: 'https://acme.okta.com',
      clientId: '0oa1b2c3d4e5f6g7h8i9',
      privateKey: { secret: 'okta-key', version: 1 },
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^okta-audit\b/ })).toContainText('System Log');
});

// A10, sources and destinations from a form. Nothing answers at the database: the statement is the leader's to
// build, and Run comes back from a worker with why it could not read.
test('A10: a PostgreSQL source shows the statement it runs, and a Run that cannot connect says why', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build/sources');
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'PostgreSQL', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('auth-events');
  await dialog.getByRole('textbox', { name: /^host/ }).fill('127.0.0.1');
  await dialog.getByRole('spinbutton', { name: /^port/ }).fill('1');
  await dialog.getByRole('textbox', { name: /^database/ }).fill('auth');
  await dialog.getByRole('textbox', { name: /^user/ }).fill('reader');
  await dialog.getByRole('combobox', { name: /^TLS/ }).selectOption('disable');
  await dialog
    .getByRole('textbox', { name: /^query/ })
    .fill('SELECT event_id, occurred_at FROM auth.events');

  // Before Run it shows what Run runs: the query, unchanged, a few rows. What follows from Run is not shown yet,
  // and with no columns there is no record to add.
  const statement = dialog.locator('pre.statement');
  await expect(statement).toContainText('SELECT event_id, occurred_at FROM auth.events');
  await expect(statement).toContainText('LIMIT 20');
  await expect(dialog.getByRole('radiogroup')).toBeHidden();
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();

  await dialog.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(dialog.getByRole('alert')).toContainText(/connect|refused/i, { timeout: 90_000 });
  await expect(dialog.getByText(/failed after/)).toBeVisible();
  await expect(dialog.getByRole('radiogroup')).toBeHidden();
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();
});

// A10, sources and destinations from a form. MySQL and MariaDB have the PostgreSQL form, on their own port and with
// MySQL's placeholders.
test('A10: a MySQL source takes its own port, and a Run that cannot connect says why', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build/sources');
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'MySQL / MariaDB', exact: true }).click();
  await expect(dialog.getByRole('heading', { name: 'new MySQL / MariaDB source' })).toBeVisible();
  await expect(dialog.getByRole('spinbutton', { name: /^port/ })).toHaveAttribute(
    'placeholder',
    '3306',
  );
  await dialog.getByRole('textbox', { name: /^id/ }).fill('orders');
  await dialog.getByRole('textbox', { name: /^host/ }).fill('127.0.0.1');
  await dialog.getByRole('spinbutton', { name: /^port/ }).fill('1');
  await dialog.getByRole('textbox', { name: /^database/ }).fill('shop');
  await dialog.getByRole('textbox', { name: /^user/ }).fill('reader');
  await dialog.getByRole('combobox', { name: /^TLS/ }).selectOption('disable');
  await dialog.getByRole('textbox', { name: /^query/ }).fill('SELECT id, placed_at FROM orders');

  const statement = dialog.locator('pre.statement');
  await expect(statement).toContainText('SELECT id, placed_at FROM orders');
  await expect(statement).toContainText('LIMIT 20');
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();
  await dialog.screenshot({ path: test.info().outputPath('mysql-source-form.png') });

  await dialog.getByRole('button', { name: 'Run', exact: true }).click();
  await expect(dialog.getByRole('alert')).toContainText(/connect|refused/i, { timeout: 90_000 });
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();
});

// A10, sources and destinations from a form. A Delta source's columns come from its table, which a worker reads.
test('A10: a Delta source fills its columns from the table and is saved as the leader accepts it', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  const store = await FakeS3.start(new Map([DELTA_BUCKET]));
  try {
    await fleet.startWorker(leader, api, 'default', 'w1');

    await goto(admin, leader, '#/build/sources');
    await admin.getByRole('button', { name: '+ Add source' }).click();
    const dialog = admin.getByRole('dialog');
    await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
    await dialog.getByRole('button', { name: 'Delta', exact: true }).click();
    await expect(dialog.getByRole('heading', { name: 'new Delta source' })).toBeVisible();
    await dialog.getByRole('textbox', { name: /^id/ }).fill('lake-orders');
    await dialog.getByRole('textbox', { name: /^location/ }).fill('s3://lake/nothing');
    await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await dialog.getByRole('textbox', { name: /^endpoint/ }).fill(store.url);
    await dialog.getByRole('textbox', { name: /^region/ }).fill('us-east-1');
    const add = dialog.getByRole('button', { name: 'Add', exact: true });
    await expect(add).toBeDisabled();

    // A location that holds no table says so, and leaves the source with no columns to add.
    const read = dialog.getByRole('button', { name: 'Read columns' });
    await read.click();
    const failed = dialog.getByRole('alert');
    await expect(failed).toContainText('Read columns failed.', { timeout: 90_000 });
    await admin.screenshot({ path: test.info().outputPath('delta-source-failed.png') });
    await expect(add).toBeDisabled();

    await dialog.getByRole('textbox', { name: /^location/ }).fill(DELTA_LOCATION);
    await read.click();
    await expect(dialog.getByText(/^3 rows from w1 in /)).toBeVisible({ timeout: 90_000 });
    await expect(failed).toBeHidden();
    await expect(dialog.getByRole('cell', { name: 'c1@example.com' })).toBeVisible();
    await admin.screenshot({ path: test.info().outputPath('delta-source-columns.png') });
    const rewritten = dialog.getByRole('button', { name: 'About rewritten files', exact: true });
    await rewritten.click();
    await expect(admin.getByText(/the commit has no\s+change data files/)).toBeVisible();
    await admin.screenshot({ path: test.info().outputPath('delta-rewritten-files-help.png') });
    await rewritten.click();
    await dialog.getByRole('combobox', { name: /^start at/ }).selectOption('latest');
    await dialog.getByRole('combobox', { name: /^rewritten files/ }).selectOption('skip');
    await add.click();
    await expect(dialog).toBeHidden();
    await saveAndWait(admin);

    const saved = await api.get(`/api/areas/shared${ON}`);
    expect(saved.config.sources).toEqual([
      {
        id: 'lake-orders',
        type: 'delta',
        location: DELTA_LOCATION,
        endpoint: store.url,
        region: 'us-east-1',
        fields: ORDERS_FIELDS,
        start: { type: 'latest' },
        rewrittenFiles: 'skip',
      },
    ]);
    await admin.reload();
    await expect(admin.getByRole('button', { name: /^lake-orders\b/ })).toContainText(
      DELTA_LOCATION,
    );
  } finally {
    await store.stop();
  }
});

// A10, sources and destinations from a form. An Iceberg source finds its table in a REST catalog, and a worker reads
// its columns.
test('A10: an Iceberg source fills its columns from the table and is saved as the leader accepts it', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  const store = await FakeS3.start(new Map(ICEBERG_BUCKETS));
  try {
    await fleet.startWorker(leader, api, 'default', 'w1');

    await goto(admin, leader, '#/build/sources');
    await admin.getByRole('button', { name: '+ Add source' }).click();
    const dialog = admin.getByRole('dialog');
    await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
    await dialog.getByRole('button', { name: 'Iceberg', exact: true }).click();
    await expect(dialog.getByRole('heading', { name: 'new Iceberg source' })).toBeVisible();
    await dialog.getByRole('textbox', { name: /^id/ }).fill('lake-orders');
    await dialog.getByRole('textbox', { name: /^catalog/ }).fill(`${store.url}/catalog`);
    await dialog.getByRole('textbox', { name: /^namespace/ }).fill('shop');
    await dialog.getByRole('textbox', { name: /^table/ }).fill('nothing');
    await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
    await dialog.getByRole('textbox', { name: /^storage endpoint/ }).fill(store.url);
    await dialog.getByRole('textbox', { name: /^storage region/ }).fill('us-east-1');

    const read = dialog.getByRole('button', { name: 'Read columns' });
    await read.click();
    const failed = dialog.getByRole('alert');
    await expect(failed).toContainText('there is no Iceberg table shop.nothing', {
      timeout: 90_000,
    });

    await dialog.getByRole('textbox', { name: /^table/ }).fill('orders');
    await read.click();
    await expect(dialog.getByText(/^3 rows from w1 in /)).toBeVisible({ timeout: 90_000 });
    await expect(failed).toBeHidden();
    await expect(dialog.getByRole('cell', { name: 'c1@example.com' })).toBeVisible();
    await admin.screenshot({ path: test.info().outputPath('iceberg-source-columns.png') });
    await dialog.getByRole('combobox', { name: /^rewritten files/ }).selectOption('skip');
    await dialog.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(dialog).toBeHidden();
    await saveAndWait(admin);

    const saved = await api.get(`/api/areas/shared${ON}`);
    expect(saved.config.sources).toEqual([
      {
        id: 'lake-orders',
        type: 'iceberg',
        catalog: `${store.url}/catalog`,
        namespace: 'shop',
        table: 'orders',
        endpoint: store.url,
        region: 'us-east-1',
        fields: ORDERS_FIELDS,
        rewrittenFiles: 'skip',
      },
    ]);
  } finally {
    await store.stop();
  }
});

// A10, sources and destinations from a form. Receivers share one form: a port and tokens. HTTP adds its path and
// framing; a HEC token its acknowledgement.
test('A10: HTTP, HEC, OTLP, Prometheus and Elasticsearch receivers are added from their forms and saved as the leader accepts them', async ({
  admin,
  leader,
  api,
}) => {
  for (const name of ['otel-token', 'hec-token', 'hook-token', 'prom-token', 'es-token'])
    await api.post('/api/secrets', {
      name,
      custody: 'leader-stored',
      description: name,
      value: `${name}-value`,
    });

  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  const dialog = admin.getByRole('dialog');
  const shot = (name: string) => dialog.screenshot({ path: test.info().outputPath(`${name}.png`) });
  /** Opens the add dialog on `label`'s form, under the push group. */
  async function adding(label: string, id: string) {
    await admin.getByRole('button', { name: '+ Add source' }).click();
    await dialog.getByRole('button', { name: /^Push, all workers/ }).click();
    if (label === 'OTLP receiver') await shot('receiver-catalog');
    await dialog.getByRole('button', { name: label, exact: true }).click();
    await expect(dialog.getByRole('heading', { name: `new ${label} source` })).toBeVisible();
    await dialog.getByRole('textbox', { name: /^id/ }).fill(id);
  }
  async function token(name: string, secret: string) {
    await dialog.getByRole('button', { name: '+ token' }).click();
    await dialog.getByRole('textbox', { name: 'token name' }).last().fill(name);
    await pick(dialog.getByRole('combobox', { name: 'token source' }).last(), secret);
  }
  async function add() {
    await dialog.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(dialog).toBeHidden();
  }

  await adding('OTLP receiver', 'otel-logs');
  await expect(dialog.getByRole('spinbutton', { name: /^port/ })).toHaveValue('4318');
  await token('collectors', 'otel-token');
  await shot('otlp-receiver-form');
  await add();

  await adding('Prometheus receiver', 'prom');
  await expect(dialog.getByRole('spinbutton', { name: /^port/ })).toHaveValue('9090');
  await token('prometheus', 'prom-token');
  await shot('prometheus-receiver-form');
  await add();

  await adding('Elasticsearch receiver', 'beats');
  await expect(dialog.getByRole('spinbutton', { name: /^port/ })).toHaveValue('9200');
  await token('beats', 'es-token');
  await shot('elastic-receiver-form');
  await add();

  await adding('HEC receiver', 'hec');
  await expect(dialog.getByRole('spinbutton', { name: /^port/ })).toHaveValue('8088');
  await token('vector', 'hec-token');
  await dialog.getByRole('checkbox', { name: 'acknowledgement' }).check();
  await shot('hec-receiver-form');
  await add();

  await adding('HTTP receiver', 'ci-hooks');
  await dialog.getByRole('spinbutton', { name: /^port/ }).fill('8090');
  await dialog.getByRole('textbox', { name: /^path/ }).fill('/hooks/ci');
  await dialog.getByRole('combobox', { name: /^framing/ }).selectOption('lines');
  await token('ci', 'hook-token');
  await shot('http-receiver-form');
  await add();

  await admin.screenshot({ path: test.info().outputPath('receiver-rows.png') });
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'otel-logs',
      type: 'otlpReceiver',
      port: 4318,
      tokens: { collectors: { secret: 'otel-token', version: 1 } },
    },
    {
      id: 'prom',
      type: 'prometheusReceiver',
      port: 9090,
      tokens: { prometheus: { secret: 'prom-token', version: 1 } },
    },
    {
      id: 'beats',
      type: 'elasticReceiver',
      port: 9200,
      tokens: { beats: { secret: 'es-token', version: 1 } },
    },
    {
      id: 'hec',
      type: 'hecReceiver',
      port: 8088,
      tokens: { vector: { token: { secret: 'hec-token', version: 1 }, acknowledgement: true } },
    },
    {
      id: 'ci-hooks',
      type: 'httpReceiver',
      port: 8090,
      path: '/hooks/ci',
      tokens: { ci: { secret: 'hook-token', version: 1 } },
      framing: 'lines',
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^otel-logs\b/ })).toContainText(':4318/v1/logs');
  await expect(admin.getByRole('button', { name: /^prom\b/ })).toContainText(':9090/api/v1/write');
});

// A10, sources and destinations from a form. S2S and syslog receivers are not reached over HTTP: their rows say a
// port alone. A syslog sender carries no token, so its form edits the networks it admits. Over UDP it serves no TLS,
// so the form offers no certificate.
test('A10: S2S and syslog receivers show as receivers, and a syslog receiver edits the networks it admits and its transport', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'forwarder-token',
    custody: 'leader-stored',
    description: 'forwarder-token',
    value: 'forwarder-token-value',
  });
  const s2s = {
    id: 'forwarders',
    type: 's2sReceiver',
    port: 9997,
    tokens: { uf: { secret: 'forwarder-token', version: 1 } },
    sourcetypes: { java_app: { lineBreaker: '([\\r\\n]+)\\d{4}-' } },
  };
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      s2s,
      {
        id: 'firewalls',
        type: 'socketReceiver',
        framing: 'syslog',
        port: 6514,
        allowFrom: ['10.0.0.0/8'],
      },
    ],
  });

  await goto(admin, leader, '#/build/sources');
  const forwarders = admin.getByRole('button', { name: /^forwarders\b/ });
  await expect(forwarders).toContainText('S2S receiver');
  await expect(forwarders).toContainText(':9997');
  const firewalls = admin.getByRole('button', { name: /^firewalls\b/ });
  await expect(firewalls).toContainText('Syslog receiver');
  await expect(firewalls).toContainText(':6514');

  await openSettings(admin, 'forwarders');
  await expect(admin.getByRole('textbox', { name: 'sourcetype', exact: true })).toHaveValue(
    'java_app',
  );
  await expect(admin.getByRole('textbox', { name: 'line breaker' })).toHaveValue(
    '([\\r\\n]+)\\d{4}-',
  );
  await admin.getByRole('button', { name: 'About sourcetypes' }).click();
  await expect(admin.getByText("Where each sourcetype's records end.")).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('s2s-sourcetypes.png'), fullPage: true });
  await admin.keyboard.press('Escape');
  await forwarders.click();

  await openSettings(admin, 'firewalls');
  await expect(admin.getByRole('button', { name: 'rename 10.0.0.0/8' })).toBeVisible();
  await expect(admin.getByRole('combobox', { name: /^min level/ })).toBeHidden();
  const draft = admin.locator('.chip-draft');
  await draft.fill('192.168.0.0/16');
  await draft.press('Enter');
  await admin.getByRole('button', { name: /^TLS\b/ }).click();
  const certificate = admin.getByRole('combobox', { name: /^server certificate/ });
  await expect(certificate).toBeVisible();
  const lineBreaker = admin.getByRole('textbox', { name: 'line breaker' });
  await lineBreaker.fill('(\\x00)');
  await admin.getByRole('button', { name: 'About line breaker' }).click();
  await expect(admin.getByText('Where a record ends.')).toBeVisible();
  await admin.screenshot({
    path: test.info().outputPath('syslog-line-breaker.png'),
    fullPage: true,
  });
  await admin.keyboard.press('Escape');
  // Over UDP a datagram is a message, so choosing UDP drops the line breaker along with the certificate.
  await admin.getByRole('combobox', { name: /^transport/ }).selectOption('udp');
  await expect(certificate).toBeHidden();
  await expect(lineBreaker).toBeHidden();
  await admin.getByRole('button', { name: /^Limits\b/ }).click();
  await expect(admin.getByRole('textbox', { name: /^message size/ })).toBeVisible();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    s2s,
    {
      id: 'firewalls',
      type: 'socketReceiver',
      framing: 'syslog',
      port: 6514,
      allowFrom: ['10.0.0.0/8', '192.168.0.0/16'],
      transport: 'udp',
    },
  ]);
  await admin.reload();
  await expect(admin.getByRole('button', { name: /^firewalls\b/ })).toContainText(':6514/udp');
});

// A10, sources and destinations from a form.
test('A10: a socket receiver is cut by the framing its form chooses, and over UDP by none', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      {
        id: 'meters',
        type: 'socketReceiver',
        port: 9000,
        allowFrom: ['10.0.0.0/8'],
        framing: 'lengthPrefix',
        lengthPrefix: { offset: 2, bytes: 2 },
      },
    ],
  });

  await goto(admin, leader, '#/build/sources');
  const meters = admin.getByRole('button', { name: /^meters\b/ });
  await expect(meters).toContainText(':9000');
  await openSettings(admin, 'meters');
  const framing = admin.getByRole('combobox', { name: /^framing/ });
  await expect(framing).toHaveValue('lengthPrefix');
  await expect(admin.getByRole('combobox', { name: /^length size/ })).toHaveValue('2');
  await expect(admin.getByRole('spinbutton', { name: /^length offset/ })).toHaveValue('2');
  await admin.getByRole('combobox', { name: /^byte order/ }).selectOption('little');
  await admin.getByRole('combobox', { name: /^length counts/ }).selectOption('message');
  await admin.screenshot({ path: test.info().outputPath('socket-length-prefix.png') });
  await admin.getByRole('button', { name: 'About framing' }).click();
  await expect(
    admin.getByText('one record per message, each carrying its own length.'),
  ).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('socket-framing-help.png') });
  await admin.keyboard.press('Escape');
  await admin.getByRole('button', { name: 'About transport' }).click();
  await expect(admin.getByText(/each datagram is one record, without TLS/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('socket-transport-help.png') });
  await admin.keyboard.press('Escape');
  // Under Limits, the connections it holds: as many as the worker allows unless tightened, with no cap per sender
  // and no idle timeout.
  await admin.getByRole('button', { name: /^Limits\b/ }).click();
  const maxConnections = admin.getByRole('spinbutton', { name: /^max connections(?! per)/ });
  await expect(maxConnections).toHaveValue('');
  await expect(maxConnections).toHaveAttribute('placeholder', 'as the worker allows');
  await maxConnections.fill('500');
  await admin.getByRole('spinbutton', { name: /^max connections per sender/ }).fill('20');
  const idle = admin.getByRole('spinbutton', { name: /^idle timeout seconds/ });
  await idle.fill('600');
  await idle.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('socket-connection-limits.png') });
  for (const field of ['max connections', 'max connections per sender', 'idle timeout seconds']) {
    await admin.getByRole('button', { name: `About ${field}`, exact: true }).click();
    await admin.screenshot({
      path: test.info().outputPath(`socket-${field.replaceAll(' ', '-')}-help.png`),
    });
    await admin.keyboard.press('Escape');
  }
  await saveAndWait(admin);
  let saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'meters',
      type: 'socketReceiver',
      port: 9000,
      allowFrom: ['10.0.0.0/8'],
      framing: 'lengthPrefix',
      lengthPrefix: { offset: 2, bytes: 2, order: 'little', counts: 'message' },
      maxConnections: 500,
      maxConnectionsPerSender: 20,
      idleTimeoutSecs: 600,
    },
  ]);

  // A fixed size drops the length prefix, and UDP drops any framing with the certificate and the connection limits.
  await framing.selectOption('fixed');
  await expect(admin.getByRole('combobox', { name: /^length size/ })).toBeHidden();
  await admin.getByRole('spinbutton', { name: /^record size/ }).fill('16');
  await admin.screenshot({ path: test.info().outputPath('socket-fixed.png') });
  await admin.getByRole('combobox', { name: /^transport/ }).selectOption('udp');
  await expect(framing).toBeHidden();
  await saveAndWait(admin);
  saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'meters',
      type: 'socketReceiver',
      port: 9000,
      allowFrom: ['10.0.0.0/8'],
      transport: 'udp',
    },
  ]);
  await admin.reload();
  await expect(admin.getByRole('button', { name: /^meters\b/ })).toContainText(':9000/udp');
});

// A10, sources and destinations from a form.
test('A10: an HTTP API source is added from its form, reading an array and asking since its last poll', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'events-token',
    custody: 'leader-stored',
    description: 'the events API bearer token',
    value: 'Bearer abc',
  });

  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'HTTP API', exact: true }).click();
  await expect(dialog.getByRole('heading', { name: 'new HTTP API source' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('events');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://api.example.com/v1/events');
  await dialog.getByRole('button', { name: '+ credential' }).click();
  await dialog.getByRole('textbox', { name: 'header name' }).fill('Authorization');
  await pick(dialog.getByRole('combobox', { name: /source$/ }), 'events-token');
  await dialog.getByRole('combobox', { name: /^framing/ }).selectOption('lines');
  await dialog.getByRole('combobox', { name: /^pages/ }).selectOption('follow');
  await dialog.getByRole('textbox', { name: /^since parameter/ }).fill('since');
  await dialog.screenshot({ path: test.info().outputPath('http-api-source-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'events',
      type: 'httpApi',
      url: 'https://api.example.com/v1/events',
      credentials: { Authorization: { secret: 'events-token', version: 1 } },
      framing: 'lines',
      followLinks: true,
      sinceParam: 'since',
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^events\b/ })).toContainText(
    'api.example.com/v1/events',
  );
});

// A10, sources and destinations from a form. Signing in as an app shows only the fields its proof and its token's
// origin take, and switching keeps nothing the other way takes.
test('A10: an HTTP API source signs in as an app through its issuer and is saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'events-client',
    custody: 'leader-stored',
    description: 'the events API client secret',
    value: 's3cr3t',
  });

  await goto(admin, leader, '#/build/sources');
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'HTTP API', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('events');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://api.example.com/v1/events');
  await expect(dialog.getByRole('textbox', { name: /^client id/ })).toBeHidden();
  await dialog.getByRole('combobox', { name: /^sign in/ }).selectOption('key');
  await expect(dialog.getByRole('combobox', { name: 'private key source' })).toBeVisible();
  await dialog.getByRole('combobox', { name: /^sign in/ }).selectOption('secret');
  await expect(dialog.getByRole('combobox', { name: 'private key source' })).toBeHidden();
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('smeltr');
  await pick(dialog.getByRole('combobox', { name: 'client secret source' }), 'events-client');
  await expect(dialog.getByRole('textbox', { name: /^token URL/ })).toBeVisible();
  await dialog.getByRole('combobox', { name: /^token from/ }).selectOption('issuer');
  await expect(dialog.getByRole('textbox', { name: /^token URL/ })).toBeHidden();
  await dialog
    .getByRole('textbox', { name: /^issuer/ })
    .fill('https://login.example.com/realms/acme');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await dialog.getByRole('textbox', { name: /^scope/ }).fill('read:events');
  await dialog.screenshot({ path: test.info().outputPath('http-api-sign-in-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'events',
      type: 'httpApi',
      url: 'https://api.example.com/v1/events',
      clientId: 'smeltr',
      clientSecret: { secret: 'events-client', version: 1 },
      issuer: 'https://login.example.com/realms/acme',
      scope: 'read:events',
    },
  ]);
});

// A10, sources and destinations from a form. A POST's body is JSON: text that is not shows why and is not kept.
test('A10: an HTTP API source POSTs a JSON body and is saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/sources');
  await admin.getByRole('button', { name: '+ Add source' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'HTTP API', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('telemetry');
  await dialog
    .getByRole('textbox', { name: /^url/ })
    .fill('https://telemetry.example.com/api/v2/stream');
  await expect(dialog.getByRole('textbox', { name: /^body/ })).toBeHidden();
  await dialog.getByRole('combobox', { name: /^method/ }).selectOption('POST');
  const body = dialog.getByRole('textbox', { name: /^body/ });
  await body.fill('{"batchSize": 1000,');
  await expect(dialog.getByText(/This is not JSON/)).toBeVisible();
  await body.fill('{"batchSize": 1000, "maxLingerMs": 15000}');
  await expect(dialog.getByText(/This is not JSON/)).toBeHidden();
  await dialog.screenshot({ path: test.info().outputPath('http-api-post-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.sources).toEqual([
    {
      id: 'telemetry',
      type: 'httpApi',
      url: 'https://telemetry.example.com/api/v2/stream',
      method: 'POST',
      body: { batchSize: 1000, maxLingerMs: 15000 },
    },
  ]);
});

// A10, sources and destinations from a form.
test('A10: an SFTP destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'drop-password',
    custody: 'leader-stored',
    description: 'the drop box user',
    value: 'drop-box-password',
  });
  const hostKey =
    'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAID3o82ivVxzYDbjz/HQTXSvCvoEb7fBpGzXPVbqK+q63';

  const dialog = await newDestination(admin, leader, 'SFTP');
  await expect(dialog.getByRole('heading', { name: 'new SFTP destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('drop-box');
  await dialog.getByRole('textbox', { name: /^host(?! key)/ }).fill('sftp.example.com');
  await dialog.getByRole('textbox', { name: /^username/ }).fill('ingest');
  await expect(dialog.getByRole('combobox', { name: /^credential/ })).toHaveValue('password');
  await pick(dialog.getByRole('combobox', { name: 'password source' }), 'drop-password');
  await dialog.getByRole('textbox', { name: /^host key/ }).fill(hostKey);
  await dialog.getByRole('textbox', { name: /^directory/ }).fill('/upload');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'drop-box',
      type: 'sftp',
      host: 'sftp.example.com',
      username: 'ingest',
      password: { secret: 'drop-password', version: 1 },
      hostKey,
      directory: '/upload',
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^drop-box\b/ })).toContainText(
    'sftp.example.com',
  );
});

// A10, sources and destinations from a form. An SFTP server's host key is read by a worker, which needs only the
// server's address: no user and no password.
test('A10: an SFTP host key is asked of the server, and a server that cannot be reached says why', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  await fleet.startWorker(leader, api, 'default', 'w1');
  const dialog = await newDestination(admin, leader, 'SFTP');
  const get = dialog.getByRole('button', { name: 'Get key', exact: true });
  await expect(get).toBeDisabled();
  await dialog.getByRole('textbox', { name: /^host(?! key)/ }).fill('127.0.0.1');
  await dialog.getByRole('spinbutton', { name: /^port/ }).fill('1');
  await get.click();
  await expect(dialog.getByRole('alert')).toContainText('127.0.0.1:1: ', { timeout: 90_000 });
  await expect(dialog.getByRole('textbox', { name: /^host key/ })).toHaveValue('');
});

// A10, a secret a form needs is made from its picker, and each picker offers only the secrets that fit it: a
// password is not offered a private key, nor a private key a password.
test('A10: an SFTP password is added from its picker, which offers no private key', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'drop-key',
    custody: 'leader-stored',
    description: '',
    value:
      '-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjE=\n-----END OPENSSH PRIVATE KEY-----\n',
  });
  const dialog = (await newDestination(admin, leader, 'SFTP')).first();
  await expect(dialog.getByRole('heading', { name: 'new SFTP destination' })).toBeVisible();
  const password = dialog.getByRole('combobox', { name: 'password source' });
  await expect.poll(() => choicesOf(password)).toEqual(['none', '+ New secret\u2026']);

  await pick(password, { label: '+ New secret\u2026' });
  const add = admin.getByRole('dialog', { name: 'new secret' });
  await add.getByRole('textbox', { name: /^Name\b/ }).fill('drop-password');
  await add.getByLabel('value', { exact: true }).fill('drop-box-password');
  await add.getByRole('button', { name: 'Add' }).click();
  await expect(add).toBeHidden();
  await expect(dialog.getByRole('heading', { name: 'new SFTP destination' })).toBeVisible();
  await expect(password).toHaveValue('drop-password');

  await dialog.getByRole('combobox', { name: /^credential/ }).selectOption('privateKey');
  await expect
    .poll(() => choicesOf(dialog.getByRole('combobox', { name: 'private key source' })))
    .toEqual(['none', 'drop-key', '+ New secret\u2026']);
  const secrets = (await api.get('/api/secrets')).secrets;
  expect(secrets.find((s: { name: string }) => s.name === 'drop-password').versions[0].format).toBe(
    'text',
  );
});

// A10, sources and destinations from a form. An Elasticsearch destination signs in with a username and password in
// place of an API key, and choosing it clears the other.
test('A10: an Elasticsearch destination signs in with a username and password', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'es-password',
    custody: 'leader-stored',
    description: 'the writer',
    value: 'changeme',
  });

  const dialog = await newDestination(admin, leader, 'Elasticsearch');
  await dialog.getByRole('textbox', { name: 'id', exact: true }).fill('search');
  await dialog.getByRole('textbox', { name: 'url' }).fill('https://es.example.com:9200');
  await dialog.getByRole('textbox', { name: 'default index' }).fill('logs');
  const credential = dialog.getByRole('combobox', { name: /^credential/ });
  await expect(credential).toHaveValue('none');
  await credential.selectOption('apiKey');
  await expect(dialog.getByRole('combobox', { name: 'API key source' })).toBeVisible();
  await credential.selectOption('basic');
  await expect(dialog.getByRole('combobox', { name: 'API key source' })).toBeHidden();
  await dialog.getByRole('textbox', { name: /^username/ }).fill('smeltr_writer');
  await pick(dialog.getByRole('combobox', { name: 'password source' }), 'es-password');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'search',
      type: 'elasticsearch',
      url: 'https://es.example.com:9200',
      defaultIndex: 'logs',
      username: 'smeltr_writer',
      password: { secret: 'es-password', version: 1 },
    },
  ]);
});

// A10, sources and destinations from a form. An Elasticsearch destination's ID field starts empty, with
// `__destination.id` as its hint, and is saved as no ID field at all; another field name is saved as it is, and so is
// the bulk action `index`.
test('A10: an Elasticsearch ID field starts empty, with __destination.id as its hint', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/destinations');
  const add = async (id: string) => {
    await admin.getByRole('button', { name: '+ Add destination' }).click();
    const dialog = admin.getByRole('dialog');
    await dialog.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
    await dialog.getByRole('textbox', { name: /^id$/ }).fill(id);
    await dialog.getByRole('textbox', { name: 'url' }).fill('https://es.example.com:9200');
    await dialog.getByRole('textbox', { name: 'default index' }).fill('logs');
    return dialog;
  };
  let dialog = await add('computed');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  const idField = dialog.getByRole('textbox', { name: 'ID field' });
  await expect(idField).toHaveValue('');
  await expect(idField).toHaveAttribute('placeholder', '__destination.id');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  dialog = await add('keyed');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await dialog.getByRole('textbox', { name: 'ID field' }).fill('event.id');
  await dialog.getByRole('combobox', { name: 'bulk action' }).selectOption('index');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  const common = {
    type: 'elasticsearch',
    url: 'https://es.example.com:9200',
    defaultIndex: 'logs',
  };
  expect(saved.config.destinations).toEqual([
    { id: 'computed', ...common },
    { id: 'keyed', ...common, idField: 'event.id', action: 'index' },
  ]);
});

// A10, sources and destinations from a form. Elasticsearch and Splunk HEC compress each request as an HTTP destination
// does: gzip under Advanced, at a level.
test('A10: Elasticsearch and Splunk HEC send each request gzipped', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'hec-token',
    custody: 'leader-stored',
    description: 'the main index',
    value: '00000000-0000-0000-0000-000000000001',
  });

  let dialog = await newDestination(admin, leader, 'Elasticsearch');
  await dialog.getByRole('textbox', { name: /^id$/ }).fill('search');
  await dialog.getByRole('textbox', { name: 'url' }).fill('https://es.example.com:9200');
  await dialog.getByRole('textbox', { name: 'default index' }).fill('logs');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  const esCompression = dialog.getByRole('combobox', { name: /^compression/ });
  await expect(esCompression.locator('option')).toHaveText(['none', 'gzip']);
  await expect(esCompression).toHaveValue('gzip');
  await expect(dialog.getByRole('slider', { name: 'compression level: 1' })).toBeVisible();
  await dialog.getByRole('slider', { name: /^compression level/ }).fill('3');
  await expect(dialog.getByRole('slider', { name: 'compression level: 3' })).toBeVisible();
  await dialog.screenshot({ path: test.info().outputPath('elasticsearch-compression.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();

  await admin.getByRole('button', { name: '+ Add destination' }).click();
  dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Splunk HEC', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id$/ }).fill('splunk');
  await dialog.getByRole('textbox', { name: 'url' }).fill('https://splunk.example.com:8088');
  await pick(dialog.getByRole('combobox', { name: 'token source' }), 'hec-token');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await expect(dialog.getByRole('combobox', { name: /^compression/ })).toHaveValue('gzip');
  await expect(dialog.getByRole('slider', { name: 'compression level: 1' })).toBeVisible();
  await dialog.screenshot({ path: test.info().outputPath('splunk-hec-compression.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'search',
      type: 'elasticsearch',
      url: 'https://es.example.com:9200',
      defaultIndex: 'logs',
      compressionLevel: 3,
    },
    {
      id: 'splunk',
      type: 'splunkHec',
      url: 'https://splunk.example.com:8088',
      token: { secret: 'hec-token', version: 1 },
    },
  ]);
});

// A10, sources and destinations from a form. A Delta table's root is checked as it is typed; its partition columns
// are chips.
test('A10: a Delta destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'Delta');
  await expect(dialog.getByRole('heading', { name: 'new Delta destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake-web');
  const location = dialog.getByRole('textbox', { name: /^location/ });
  const refusal = dialog.getByText("Give the table's location as s3://bucket/path,");
  await location.fill('lake/web');
  await expect(refusal).toBeVisible();
  // A table in any object store is taken: S3, Google Cloud Storage or Azure Blob Storage.
  await location.fill('gs://lake/tables/web');
  await expect(refusal).toBeHidden();
  await location.fill('abfss://lake@acct.dfs.core.windows.net/tables/web');
  await expect(refusal).toBeHidden();
  await admin.screenshot({ path: test.info().outputPath('delta-location-form.png') });
  await location.fill('s3://lake/tables/web');
  await expect(refusal).toBeHidden();
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  const partitions = dialog.getByRole('group', { name: /^partition by/ }).getByRole('textbox');
  await partitions.fill('host');
  await partitions.press('Enter');
  const sortOrder = dialog.getByRole('group', { name: /^sort order/ }).getByRole('textbox');
  await sortOrder.fill('host');
  await sortOrder.press('Enter');
  await expect(dialog.getByText('Sort by host only if this destination')).toBeVisible();
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await admin.screenshot({ path: test.info().outputPath('delta-sort-order.png') });
  const aboutSortOrder = dialog.getByRole('button', { name: 'About sort order', exact: true });
  await aboutSortOrder.click();
  await expect(admin.getByText(/Name only text, number and time columns/)).toBeVisible();
  await expect(admin.getByText(/check every other tool that writes to the table/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('delta-sort-order-help.png') });
  await aboutSortOrder.click();
  await expect(dialog.getByRole('switch', { name: 'auto-create' })).toBeChecked();
  const evolve = dialog.getByRole('switch', { name: 'evolve schema' });
  await expect(evolve).toBeChecked();
  await evolve.click();
  // A Delta table has no counts to keep, so its form has no switch for them.
  await expect(dialog.getByRole('switch', { name: 'count distinct values' })).toHaveCount(0);
  const maintain = dialog.getByRole('switch', { name: 'maintain table' });
  await expect(maintain).toBeChecked();
  const cluster = dialog.getByRole('textbox', { name: /^sorted file cluster size/ });
  await cluster.fill('8 GiB');
  await maintain.click();
  await expect(cluster).toHaveCount(0);
  const about = dialog.getByRole('button', { name: 'About maintain table', exact: true });
  await about.click();
  await expect(admin.getByText(/another tool\s+maintains the table/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('delta-maintain-table-help.png') });
  await about.click();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  // A switch left on stays out of the file; one turned off is named.
  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'lake-web',
      type: 'delta',
      location: 's3://lake/tables/web',
      partitionBy: ['host'],
      sortOrder: ['host'],
      evolveSchema: false,
      maintainTable: false,
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^lake-web\b/ })).toContainText(
    's3://lake/tables/web',
  );
});

// A10, sources and destinations from a form. A PostgreSQL destination asks where it connects, as the PostgreSQL
// source does, and for the table it writes, which must exist.
test('A10: a PostgreSQL destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'PostgreSQL');
  await expect(dialog.getByRole('heading', { name: 'new PostgreSQL destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('warehouse');
  await dialog.getByRole('textbox', { name: /^host/ }).fill('db.internal');
  await dialog.getByRole('textbox', { name: /^database/ }).fill('logs');
  await dialog.getByRole('textbox', { name: /^user/ }).fill('smeltr_writer');
  await dialog.getByRole('textbox', { name: /^table/ }).fill('web.access_log');
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await admin.screenshot({ path: test.info().outputPath('postgres-destination-form.png') });
  await dialog.getByRole('button', { name: 'About table', exact: true }).click();
  await expect(admin.getByText(/Create the table first/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('postgres-destination-table-help.png') });
  await dialog.getByRole('button', { name: 'About table', exact: true }).click();
  await dialog.getByRole('button', { name: 'About user', exact: true }).click();
  await expect(admin.getByText(/INSERT on the table and USAGE on its schema/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('postgres-destination-user-help.png') });
  await dialog.getByRole('button', { name: 'About user', exact: true }).click();
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await admin.screenshot({ path: test.info().outputPath('postgres-destination-advanced.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'warehouse',
      type: 'postgres',
      host: 'db.internal',
      database: 'logs',
      user: 'smeltr_writer',
      table: 'web.access_log',
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^warehouse\b/ })).toContainText('web.access_log');
});

// A10, sources and destinations from a form. A Delta table named in Unity Catalog takes its root and storage
// credentials from the catalog, so the form asks for the catalog's sign-in instead. Its region is optional.
test('A10: a Unity Catalog Delta destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'databricks-secret',
    custody: 'leader-stored',
    description: 'the smeltr-writer service principal secret',
    value: 'dose0123456789',
  });

  const dialog = await newDestination(admin, leader, 'Delta');
  await expect(dialog.getByRole('heading', { name: 'new Delta destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake-uc');
  await dialog.getByRole('textbox', { name: /^location/ }).fill('s3://lake/tables/web');
  await dialog.getByRole('combobox', { name: /^table named by/ }).selectOption('unityCatalog');
  await expect(dialog.getByRole('textbox', { name: /^location/ })).toBeHidden();
  await expect(dialog.getByRole('combobox', { name: /^credential/ })).toBeHidden();

  const workspace = dialog.getByRole('textbox', { name: /^workspace/ });
  await workspace.fill('https://dbc-1234.cloud.databricks.com/browse?o=1234');
  await expect(
    dialog.getByText("Give the workspace's https:// URL and nothing after its host"),
  ).toBeVisible();
  await workspace.fill('https://dbc-1234.cloud.databricks.com');
  await expect(
    dialog.getByText("Give the workspace's https:// URL and nothing after its host"),
  ).toBeHidden();
  const table = dialog.getByRole('textbox', { name: /^default table/ });
  await table.fill('access_log');
  await expect(dialog.getByText('Name the Unity Catalog table by its three parts')).toBeVisible();
  await table.fill('main.web.access_log');
  await expect(dialog.getByText('Name the Unity Catalog table by its three parts')).toBeHidden();
  await dialog.getByRole('textbox', { name: /^region/ }).fill('us-west-2');
  // A Unity Catalog table's log at its location may be missing, which auto-create makes.
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await expect(dialog.getByRole('switch', { name: 'auto-create' })).toBeChecked();
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('smeltr-writer');
  await pick(dialog.getByRole('combobox', { name: 'client secret source' }), 'databricks-secret');
  await dialog.screenshot({ path: test.info().outputPath('delta-unity-catalog-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'lake-uc',
      type: 'delta',
      unityCatalog: {
        workspace: 'https://dbc-1234.cloud.databricks.com',
        table: 'main.web.access_log',
        clientId: 'smeltr-writer',
        clientSecret: { secret: 'databricks-secret', version: 1 },
      },
      region: 'us-west-2',
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^lake-uc\b/ })).toContainText(
    'main.web.access_log',
  );
});

// A10, sources and destinations from a form. An Iceberg destination asks for its catalog, then how it signs in to
// the catalog, with an OAuth client's token URL and scope beside its id and secret. How storage is signed in to and
// reached sits under Advanced, beside the table's settings and the delivery limits.
test('A10: an Iceberg destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'polaris-secret',
    custody: 'leader-stored',
    description: 'the smeltr client of the Polaris catalog',
    value: 'polaris0123456789',
  });

  const dialog = await newDestination(admin, leader, 'Iceberg');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake-ice');
  await dialog
    .getByRole('textbox', { name: /^catalog/ })
    .fill('https://polaris.example.com/api/catalog');
  await dialog.getByRole('textbox', { name: /^warehouse/ }).fill('analytics');
  await dialog.getByRole('textbox', { name: /^namespace/ }).fill('web');
  await dialog.getByRole('textbox', { name: /^default table/ }).fill('access_log');
  await dialog.getByRole('combobox', { name: /^catalog sign-in/ }).selectOption('client');
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('smeltr');
  await pick(dialog.getByRole('combobox', { name: 'client secret source' }), 'polaris-secret');
  await dialog
    .getByRole('textbox', { name: /^token URL/ })
    .fill('https://auth.example.com/oauth2/token');
  await dialog.getByRole('textbox', { name: /^scope/ }).fill('PRINCIPAL_ROLE:ALL');
  // Storage is closed away: a catalog that vends credentials needs none of it.
  await expect(dialog.getByRole('combobox', { name: /^storage credential/ })).toBeHidden();
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await expect(dialog.getByRole('combobox', { name: /^storage credential/ })).toHaveValue(
    'catalog',
  );
  await dialog.getByRole('textbox', { name: /^storage region/ }).fill('eu-west-1');
  const version = dialog.getByRole('combobox', { name: /^format version/ });
  await expect(version).toHaveValue('2');
  await version.selectOption('3');
  const sortOrder = dialog.getByRole('group', { name: /^sort order/ }).getByRole('textbox');
  const tooMany = dialog.getByText('Keep only the columns that most of your queries filter on.');
  for (const column of ['host', 'time', 'user']) {
    await expect(tooMany).toBeHidden();
    await sortOrder.fill(column);
    await sortOrder.press('Enter');
  }
  await expect(tooMany).toBeVisible();
  const aboutSortOrder = dialog.getByRole('button', { name: 'About sort order', exact: true });
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await admin.screenshot({ path: test.info().outputPath('iceberg-sort-order.png') });
  await aboutSortOrder.click();
  await expect(
    admin.getByText(/List the columns that most of your queries\s+filter on/),
  ).toBeVisible();
  await expect(admin.getByText(/Name only text, number and time columns/)).toHaveCount(0);
  await admin.screenshot({ path: test.info().outputPath('iceberg-sort-order-help.png') });
  await aboutSortOrder.click();
  // The counts are a switch of their own, on until the form turns it off.
  const counts = dialog.getByRole('switch', { name: 'count distinct values' });
  await expect(counts).toBeChecked();
  await counts.click();
  const aboutCounts = dialog.getByRole('button', {
    name: 'About count distinct values',
    exact: true,
  });
  await aboutCounts.click();
  await expect(admin.getByText(/help query engines run joins faster/)).toBeVisible();
  await admin.screenshot({
    path: test.info().outputPath('iceberg-count-distinct-values-help.png'),
  });
  await aboutCounts.click();
  const cluster = dialog.getByRole('textbox', { name: /^sorted file cluster size/ });
  await expect(cluster).toHaveValue('');
  await cluster.fill('256 MiB');
  await expect(dialog.getByText('At least 512 MiB.')).toBeVisible();
  await cluster.fill('8 GiB');
  await cluster.blur();
  await admin.setViewportSize({ width: 1920, height: 1080 });
  // Only table maintenance merges files, so the field goes with the switch, and its value with it.
  const maintain = dialog.getByRole('switch', { name: 'maintain table' });
  await maintain.click();
  await expect(cluster).toHaveCount(0);
  await maintain.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('iceberg-maintain-table-off.png') });
  await maintain.click();
  await expect(cluster).toHaveValue('');
  await cluster.fill('8 GiB');
  await cluster.blur();
  await cluster.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('iceberg-sorted-file-cluster-size.png') });
  const aboutCluster = dialog.getByRole('button', {
    name: 'About sorted file cluster size',
    exact: true,
  });
  await aboutCluster.click();
  await expect(admin.getByText('The default is 100 GiB.')).toBeVisible();
  await admin.screenshot({
    path: test.info().outputPath('iceberg-sorted-file-cluster-size-help.png'),
  });
  await aboutCluster.click();
  await dialog.screenshot({ path: test.info().outputPath('iceberg-form.png') });
  // Maintain table turns off once the form looks like S3 Tables, and the admin can turn it back on.
  await expect(maintain).toBeChecked();
  const warehouse = dialog.getByRole('textbox', { name: /^warehouse/ });
  await warehouse.fill('123456789012:s3tablescatalog/lake');
  await expect(maintain).not.toBeChecked();
  await expect(cluster).toHaveCount(0);
  const aboutMaintain = dialog.getByRole('button', { name: 'About maintain table', exact: true });
  await aboutMaintain.click();
  await expect(admin.getByRole('link', { name: /^Amazon S3 Tables/ })).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('iceberg-s3-tables.png') });
  await aboutMaintain.click();
  await maintain.click();
  await expect(maintain).toBeChecked();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'lake-ice',
      type: 'iceberg',
      catalog: 'https://polaris.example.com/api/catalog',
      warehouse: '123456789012:s3tablescatalog/lake',
      namespace: 'web',
      table: 'access_log',
      clientId: 'smeltr',
      clientSecret: { secret: 'polaris-secret', version: 1 },
      tokenUrl: 'https://auth.example.com/oauth2/token',
      scope: 'PRINCIPAL_ROLE:ALL',
      region: 'eu-west-1',
      formatVersion: 3,
      sortOrder: ['host', 'time', 'user'],
      maintainTable: true,
      countDistinctValues: false,
      sortedFileClusterBytes: '8 GiB',
    },
  ]);
});

// A10, sources and destinations from a form. An Event Hubs destination asks for its namespace, its default event hub
// and where its connection string lives, and offers only the codecs Event Hubs takes.
test('A10: an Event Hubs destination is added from its form and saved as the leader accepts it', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'event-hubs-send',
    custody: 'leader-stored',
    description: 'the acme-logs namespace, Send',
    value:
      'Endpoint=sb://acme-logs.servicebus.windows.net/;SharedAccessKeyName=send;SharedAccessKey=k',
  });

  const dialog = await newDestination(admin, leader, 'Azure Event Hubs');
  await expect(
    dialog.getByRole('heading', { name: 'new Azure Event Hubs destination' }),
  ).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('alerts-hub');
  await dialog.getByRole('textbox', { name: /^namespace/ }).fill('acme-logs');
  await dialog.getByRole('textbox', { name: /^default event hub/ }).fill('alerts');
  await pick(dialog.getByRole('combobox', { name: 'connection string source' }), 'event-hubs-send');
  await dialog.getByText('Delivery', { exact: true }).click();
  const compression = dialog.getByRole('combobox', { name: /^compression/ });
  await expect(compression.locator('option')).toHaveText(['none', 'gzip']);
  await compression.selectOption('gzip');
  await dialog.screenshot({ path: test.info().outputPath('event-hubs-destination-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'alerts-hub',
      type: 'eventHubs',
      namespace: 'acme-logs',
      defaultEventHub: 'alerts',
      connectionString: { secret: 'event-hubs-send', version: 1 },
      compression: 'gzip',
    },
  ]);

  await admin.reload();
  const row = admin.getByRole('button', { name: /^alerts-hub\b/ });
  await expect(row).toContainText('acme-logs');
  await expect(row).toContainText('alerts');
});

// A10, sources and destinations from a form. An Event Hubs destination signs in with a connection string, a service
// principal, a user-assigned managed identity or the host's own, one at a time; the principal's auth endpoint waits
// under Delivery.
test('A10: an Event Hubs destination signs in as a service principal or the host', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'event-hubs-principal',
    custody: 'leader-stored',
    description: 'the smeltr-writer app',
    value: 'secret',
  });

  const dialog = await newDestination(admin, leader, 'Azure Event Hubs');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('alerts-hub');
  await dialog.getByRole('textbox', { name: /^namespace/ }).fill('acme-logs');
  await dialog.getByRole('textbox', { name: /^default event hub/ }).fill('alerts');
  const credential = dialog.getByRole('combobox', { name: /^credential/ });
  await expect(credential).toHaveValue('connectionString');
  await expect(credential.locator('option')).toHaveText([
    "each worker's managed identity",
    'a user-assigned managed identity',
    'a connection string',
    'a service principal',
  ]);
  await dialog.screenshot({ path: test.info().outputPath('event-hubs-connection-string.png') });

  await credential.selectOption('servicePrincipal');
  await expect(dialog.getByRole('combobox', { name: 'connection string source' })).toBeHidden();
  await dialog.getByRole('textbox', { name: /^tenant id/ }).fill('acme.onmicrosoft.us');
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('smeltr-writer');
  await pick(
    dialog.getByRole('combobox', { name: 'client secret source' }),
    'event-hubs-principal',
  );
  await dialog.getByText('Delivery', { exact: true }).click();
  await dialog
    .getByRole('textbox', { name: /^auth endpoint/ })
    .fill('https://login.microsoftonline.us');
  await dialog.screenshot({ path: test.info().outputPath('event-hubs-service-principal.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  let saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'alerts-hub',
      type: 'eventHubs',
      namespace: 'acme-logs',
      defaultEventHub: 'alerts',
      tenantId: 'acme.onmicrosoft.us',
      clientId: 'smeltr-writer',
      clientSecret: { secret: 'event-hubs-principal', version: 1 },
      authEndpoint: 'https://login.microsoftonline.us',
    },
  ]);

  // A user-assigned identity is named by its client id alone, so the principal and the endpoint that served it go.
  await admin.reload();
  await admin.getByRole('button', { name: /^alerts-hub\b/ }).click();
  await expect(admin.getByRole('combobox', { name: /^credential/ })).toHaveValue(
    'servicePrincipal',
  );
  await admin.getByRole('combobox', { name: /^credential/ }).selectOption('managedIdentity');
  await expect(admin.getByRole('textbox', { name: /^tenant id/ })).toBeHidden();
  await admin
    .getByRole('textbox', { name: /^client id/ })
    .fill('72f988bf-86f1-41af-91ab-2d7cd011db47');
  await admin.screenshot({ path: test.info().outputPath('event-hubs-user-assigned-identity.png') });
  await saveAndWait(admin);
  saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'alerts-hub',
      type: 'eventHubs',
      namespace: 'acme-logs',
      defaultEventHub: 'alerts',
      managedIdentityClientId: '72f988bf-86f1-41af-91ab-2d7cd011db47',
    },
  ]);

  // The host's own identity names nothing.
  await admin.getByRole('combobox', { name: /^credential/ }).selectOption('host');
  await expect(admin.getByRole('textbox', { name: /^client id/ })).toBeHidden();
  await admin.screenshot({ path: test.info().outputPath('event-hubs-managed-identity.png') });
  await saveAndWait(admin);
  saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    { id: 'alerts-hub', type: 'eventHubs', namespace: 'acme-logs', defaultEventHub: 'alerts' },
  ]);
});

// A10, sources and destinations from a form. A header whose value is a secret is refused among the committed ones,
// in its own row, and taken as a credential.
test('A10: an HTTP destination is added from its form, its secret header as a credential', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'intake-token',
    custody: 'leader-stored',
    description: 'the intake bearer token',
    value: 'Bearer abc',
  });

  const dialog = await newDestination(admin, leader, 'HTTP');
  await expect(dialog.getByRole('heading', { name: 'new HTTP destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('intake');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://intake.example.com/v1/logs');
  await expect(dialog.getByRole('combobox', { name: /^requests/ })).toHaveValue('batched');
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('jsonArray');

  await dialog.getByRole('button', { name: '+ header' }).click();
  await dialog.getByRole('textbox', { name: 'header name' }).fill('X-Source');
  await dialog.getByRole('textbox', { name: 'header value' }).fill('smeltr');

  await dialog.getByRole('button', { name: '+ credential' }).click();
  await dialog.getByRole('textbox', { name: 'header name' }).last().fill('Authorization');
  await pick(dialog.getByRole('combobox', { name: /source$/ }).last(), 'intake-token');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'intake',
      type: 'http',
      url: 'https://intake.example.com/v1/logs',
      body: 'jsonArray',
      headers: { 'X-Source': 'smeltr' },
      credentials: { Authorization: { secret: 'intake-token', version: 1 } },
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^intake\b/ })).toContainText(
    'intake.example.com',
  );
});

// A10, sources and destinations from a form. Text and bytes in a batch go as a JSON array of strings, bytes as base64.
test('A10: an HTTP destination batches text or bytes as a JSON array of strings', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'HTTP');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('archive');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://archive.example.com/v1/raw');
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('textArray');
  await expect(dialog.getByRole('textbox', { name: /^text field/ })).toHaveAttribute(
    'placeholder',
    '_raw',
  );
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('bytesArray');
  await expect(dialog.getByRole('textbox', { name: /^bytes field/ })).toHaveAttribute(
    'placeholder',
    '__source.bytes',
  );
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'archive',
      type: 'http',
      url: 'https://archive.example.com/v1/raw',
      body: 'jsonArray',
      format: 'bytes',
    },
  ]);
});

// A10, sources and destinations from a form. Text as lines may refuse a line break; a JSON array of text holds it
// in its string, so the choice goes.
test('A10: an HTTP destination of text lines refuses line breaks, and a text array drops the choice', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'HTTP');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('intake');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://intake.example.com/v1/lines');
  await expect(dialog.getByRole('combobox', { name: /^newlines/ })).toHaveCount(0);
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('text');
  await dialog.getByRole('combobox', { name: /^newlines/ }).selectOption('refuse');
  await dialog.screenshot({ path: test.info().outputPath('http-text-newlines.png') });
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('textArray');
  await expect(dialog.getByRole('combobox', { name: /^newlines/ })).toHaveCount(0);
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('text');
  await expect(dialog.getByRole('combobox', { name: /^newlines/ })).toHaveValue('escape');
  await dialog.getByRole('combobox', { name: /^newlines/ }).selectOption('refuse');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'intake',
      type: 'http',
      url: 'https://intake.example.com/v1/lines',
      format: 'text',
      newlines: 'refuse',
    },
  ]);
});

// A10, sources and destinations from a form. A text object refuses line breaks as a bytes one does.
test('A10: an S3 destination of text refuses line breaks', async ({ admin, leader, api }) => {
  const dialog = await newDestination(admin, leader, 'S3');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('archive');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('archive-zone');
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('text');
  await dialog.getByRole('combobox', { name: /^newlines/ }).selectOption('refuse');
  await dialog.screenshot({ path: test.info().outputPath('s3-text-newlines.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toMatchObject([
    { id: 'archive', type: 's3', format: 'text', newlines: 'refuse' },
  ]);
});

// A10, sources and destinations from a form. Prometheus remote_write takes the HTTP form's URL, headers and
// credentials; remote_write fixes the body, so there is no format to pick.
test('A10: a Prometheus remote_write destination is added from its form, its Authorization as a credential', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'prom-write-token',
    custody: 'leader-stored',
    description: 'the remote_write bearer token',
    value: 'Bearer abc',
  });

  const dialog = await newDestination(admin, leader, 'Prometheus remote_write');
  await expect(
    dialog.getByRole('heading', { name: 'new Prometheus remote_write destination' }),
  ).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('prom-out');
  await dialog
    .getByRole('textbox', { name: /^url/ })
    .fill('https://prometheus.example.com/api/v1/write');
  await expect(dialog.getByRole('combobox', { name: /^format/ })).toHaveCount(0);
  await dialog.getByRole('combobox', { name: /^remote_write version/ }).selectOption('2.0');

  await dialog.getByRole('button', { name: '+ credential' }).click();
  await dialog.getByRole('textbox', { name: 'header name' }).last().fill('Authorization');
  await pick(dialog.getByRole('combobox', { name: /source$/ }).last(), 'prom-write-token');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  // Requests go side by side, as every request destination's do.
  await dialog.getByRole('spinbutton', { name: /^starting concurrency/ }).fill('8');
  await dialog.screenshot({ path: test.info().outputPath('prometheus-destination-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'prom-out',
      type: 'prometheus',
      url: 'https://prometheus.example.com/api/v1/write',
      version: '2.0',
      credentials: { Authorization: { secret: 'prom-write-token', version: 1 } },
      inFlight: 8,
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^prom-out\b/ })).toContainText(
    'prometheus.example.com',
  );
});

// A10, sources and destinations from a form. An OTLP destination takes the HTTP form's URL, headers and
// credentials, and sends one signal to that signal's path after the url.
test('A10: an OTLP destination is added from its form, sending spans gzipped, its Authorization as a credential', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'otlp-token',
    custody: 'leader-stored',
    description: "the collector's bearer token",
    value: 'Bearer abc',
  });

  const dialog = await newDestination(admin, leader, 'OTLP');
  await expect(dialog.getByRole('heading', { name: 'new OTLP destination' })).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('otel-out');
  await dialog
    .getByRole('textbox', { name: /^url/ })
    .fill('https://otel-collector.example.com:4318');
  await expect(dialog.getByRole('combobox', { name: /^format/ })).toHaveCount(0);
  await dialog.getByRole('combobox', { name: /^signal/ }).selectOption('traces');

  await dialog.getByRole('button', { name: '+ credential' }).click();
  await dialog.getByRole('textbox', { name: 'header name' }).last().fill('Authorization');
  await pick(dialog.getByRole('combobox', { name: /source$/ }).last(), 'otlp-token');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await dialog.getByRole('combobox', { name: /^compression/ }).selectOption('gzip');
  // gzip's level starts at its default, and the label shows the level the slider is at.
  await expect(dialog.getByRole('slider', { name: 'compression level: 1' })).toBeVisible();
  await dialog.getByRole('slider', { name: /^compression level/ }).fill('3');
  await expect(dialog.getByRole('slider', { name: 'compression level: 3' })).toBeVisible();
  await expect(dialog.getByRole('spinbutton', { name: /^starting concurrency/ })).toBeVisible();
  await dialog.screenshot({ path: test.info().outputPath('otlp-destination-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'otel-out',
      type: 'otlp',
      url: 'https://otel-collector.example.com:4318',
      signal: 'traces',
      compressionLevel: 3,
      credentials: { Authorization: { secret: 'otlp-token', version: 1 } },
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^otel-out\b/ })).toContainText(
    'otel-collector.example.com',
  );
});

// A10, sources and destinations from a form. A Log Analytics workspace takes rows through a data collection rule,
// signed in with Entra as Event Hubs is, less the connection string.
test('A10: a Log Analytics workspace destination is added from its form, signed in as a service principal', async ({
  admin,
  leader,
  api,
}) => {
  await api.post('/api/secrets', {
    name: 'law-principal',
    custody: 'leader-stored',
    description: "the data collection rule's service principal",
    value: 'principal-secret',
  });

  const dialog = await newDestination(admin, leader, 'Log Analytics workspace');
  await expect(
    dialog.getByRole('heading', { name: 'new Log Analytics workspace destination' }),
  ).toBeVisible();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('law');
  await dialog
    .getByRole('textbox', { name: /^endpoint/ })
    .fill('https://acme-dce.eastus-1.ingest.monitor.azure.com');
  await dialog
    .getByRole('textbox', { name: /^rule id/ })
    .fill('dcr-0123456789abcdef0123456789abcdef');
  await dialog.getByRole('textbox', { name: /^stream/ }).fill('Custom-Events_CL');
  const credential = dialog.getByRole('combobox', { name: /^credential/ });
  await expect(credential).toHaveValue('host');
  await expect(credential.locator('option')).toHaveText([
    "each worker's managed identity",
    'a user-assigned managed identity',
    'a service principal',
  ]);
  await credential.selectOption('servicePrincipal');
  await dialog.getByRole('textbox', { name: /^tenant id/ }).fill('acme.onmicrosoft.com');
  await dialog.getByRole('textbox', { name: /^client id/ }).fill('smeltr-writer');
  await pick(dialog.getByRole('combobox', { name: 'client secret source' }), 'law-principal');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await expect(dialog.getByRole('textbox', { name: /^auth endpoint/ })).toBeVisible();
  await dialog.screenshot({ path: test.info().outputPath('log-analytics-destination-form.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'law',
      type: 'logAnalytics',
      endpoint: 'https://acme-dce.eastus-1.ingest.monitor.azure.com',
      ruleId: 'dcr-0123456789abcdef0123456789abcdef',
      stream: 'Custom-Events_CL',
      tenantId: 'acme.onmicrosoft.com',
      clientId: 'smeltr-writer',
      clientSecret: { secret: 'law-principal', version: 1 },
    },
  ]);

  await admin.reload();
  await expect(admin.getByRole('button', { name: /^law\b/ })).toContainText(
    'acme-dce.eastus-1.ingest.monitor.azure.com',
  );
});

// A10, sources and destinations from a form.
test('A10: an Elasticsearch destination sends from each zone to its own address, and a zone row says what the save would refuse', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'Elasticsearch');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('logs');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://es.internal:9200');
  await dialog.getByRole('textbox', { name: /^default index/ }).fill('logs');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();

  const zones = dialog.getByRole('textbox', { name: 'zone', exact: true });
  const urls = dialog.getByRole('textbox', { name: 'zone URL', exact: true });
  await dialog.getByRole('button', { name: '+ zone' }).click();
  await zones.last().fill('us-east-1a');
  await expect(dialog.getByText('Give this zone a URL.')).toBeVisible();
  await urls.last().fill('https://es-a.internal:9200');
  await expect(dialog.getByText('Give this zone a URL.')).toBeHidden();
  await dialog.getByRole('button', { name: '+ zone' }).click();
  await urls.last().fill('https://es-b.internal:9200');
  await expect(dialog.getByText('Name the zone this URL is for.')).toBeVisible();
  await zones.last().fill('us-east-1a');
  await expect(
    dialog.getByText('Another zone above has this name, so this one is not saved.'),
  ).toBeVisible();
  await zones.last().fill('us-east-1b');
  await expect(
    dialog.getByText('Another zone above has this name, so this one is not saved.'),
  ).toBeHidden();
  await expect(dialog.getByRole('textbox', { name: /^zone attribute/ })).toHaveCount(0);
  await dialog.getByRole('switch', { name: 'sniff nodes' }).click();
  await dialog.getByRole('textbox', { name: /^zone attribute/ }).fill('rack');
  await dialog.getByRole('textbox', { name: /^zone attribute/ }).scrollIntoViewIfNeeded();
  await dialog.screenshot({ path: test.info().outputPath('elasticsearch-zone-urls.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'logs',
      type: 'elasticsearch',
      url: 'https://es.internal:9200',
      zoneUrls: {
        'us-east-1a': 'https://es-a.internal:9200',
        'us-east-1b': 'https://es-b.internal:9200',
      },
      defaultIndex: 'logs',
      sniff: true,
      zoneAttribute: 'rack',
    },
  ]);
});

test('an Elasticsearch destination that creates data streams names their templates', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'Elasticsearch');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('logs');
  await dialog.getByRole('textbox', { name: /^url/ }).fill('https://es.internal:9200');
  await dialog.getByRole('textbox', { name: /^default index/ }).fill('logs-app-prod');
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();

  const creates = dialog.getByRole('switch', { name: 'auto-create' });
  const components = dialog
    .getByRole('group', { name: /^component templates/ })
    .getByRole('textbox');
  const priority = dialog.getByRole('spinbutton', { name: /^template priority/ });
  await expect(creates).not.toBeChecked();
  await expect(components).toHaveCount(0);
  await expect(priority).toHaveCount(0);
  await creates.click();
  await components.fill('logs-ilm');
  await components.press('Enter');
  await components.fill('logs-settings');
  await components.press('Enter');
  await priority.fill('2000');
  await priority.blur();
  await dialog.screenshot({ path: test.info().outputPath('elasticsearch-auto-create.png') });

  // Data streams take no `index`, so choosing it takes the settings away, and they come back empty.
  const action = dialog.getByRole('combobox', { name: /^bulk action/ });
  await action.selectOption('index');
  await expect(creates).toHaveCount(0);
  await expect(priority).toHaveCount(0);
  await action.selectOption('create');
  await expect(creates).not.toBeChecked();
  await creates.click();
  await components.fill('logs-ilm');
  await components.press('Enter');
  await priority.fill('2000');
  await priority.blur();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toEqual([
    {
      id: 'logs',
      type: 'elasticsearch',
      url: 'https://es.internal:9200',
      defaultIndex: 'logs-app-prod',
      autoCreate: true,
      componentTemplates: ['logs-ilm'],
      templatePriority: 2000,
    },
  ]);
});

// A10, sources and destinations from a form.
for (const [kind, button, url, zoneA, zoneB] of [
  [
    'otlp',
    'OTLP',
    'https://otel-collector.internal:4318',
    'https://otel-collector-a.internal:4318',
    'https://otel-collector-b.internal:4318',
  ],
  [
    'prometheus',
    'Prometheus remote_write',
    'https://prometheus.internal/api/v1/write',
    'https://prometheus-a.internal/api/v1/write',
    'https://prometheus-b.internal/api/v1/write',
  ],
] as const) {
  test(`A10: ${button === 'OTLP' ? 'an' : 'a'} ${button} destination sends from each zone to its own address`, async ({
    admin,
    leader,
    api,
  }) => {
    const dialog = await newDestination(admin, leader, button);
    await dialog.getByRole('textbox', { name: /^id/ }).fill('metrics');
    await dialog.getByRole('textbox', { name: /^url/ }).fill(url);
    await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();

    const zones = dialog.getByRole('textbox', { name: 'zone', exact: true });
    const urls = dialog.getByRole('textbox', { name: 'zone URL', exact: true });
    await dialog.getByRole('button', { name: '+ zone' }).click();
    await expect(urls.last()).toHaveAttribute('placeholder', zoneA);
    await zones.last().fill('us-east-1a');
    await expect(dialog.getByText('Give this zone a URL.')).toBeVisible();
    await urls.last().fill(zoneA);
    await expect(dialog.getByText('Give this zone a URL.')).toBeHidden();
    await dialog.getByRole('button', { name: '+ zone' }).click();
    await zones.last().fill('us-east-1b');
    await urls.last().fill(zoneB);
    await urls.last().scrollIntoViewIfNeeded();
    await dialog.screenshot({ path: test.info().outputPath(`${kind}-zone-urls.png`) });
    await dialog.getByRole('button', { name: 'Add', exact: true }).click();
    await expect(dialog).toBeHidden();
    await saveAndWait(admin);

    const saved = await api.get(`/api/areas/shared${ON}`);
    expect(saved.config.destinations).toEqual([
      {
        id: 'metrics',
        type: kind,
        url,
        zoneUrls: { 'us-east-1a': zoneA, 'us-east-1b': zoneB },
      },
    ]);
  });
}

// A10, sources and destinations from a form.
test('A10: an S3 destination writes unmodified source bytes, which an S3 source reads back as escaped lines', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'S3');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('archive');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('archive-zone');
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('bytes');
  await expect(dialog.getByRole('textbox', { name: /^bytes field/ })).toHaveAttribute(
    'placeholder',
    '__source.bytes',
  );
  await dialog.getByRole('combobox', { name: /^newlines/ }).selectOption('refuse');
  await dialog.screenshot({ path: test.info().outputPath('destination-source-bytes.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('heading', { name: 'Routes' })).toBeVisible();
  await admin.getByRole('button', { name: '+ Add source' }).click();
  await dialog.getByRole('button', { name: /^Pull, one worker/ }).click();
  await dialog.getByRole('button', { name: 'S3 listing', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('replay');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('archive-zone');
  // An object's framing has a default that is nearly always right, so it waits under Advanced.
  await expect(dialog.getByRole('combobox', { name: /^framing/ })).toHaveCount(0);
  await dialog.getByRole('button', { name: /^Advanced(?! TLS)/ }).click();
  await dialog.getByRole('combobox', { name: /^framing/ }).selectOption('escapedLines');
  await dialog.screenshot({ path: test.info().outputPath('source-escaped-lines.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toMatchObject([
    { id: 'archive', type: 's3', format: 'bytes', newlines: 'refuse' },
  ]);
  expect(saved.config.sources).toMatchObject([
    { id: 'replay', type: 's3List', framing: 'escapedLines' },
  ]);
  // A framing set off its default opens the fold that holds it.
  await admin.reload();
  await openSettings(admin, 'replay');
  await expect(admin.getByRole('combobox', { name: /^framing/ })).toHaveValue('escapedLines');
});

// A10, sources and destinations from a form.
test('A10: a Parquet destination writes native variants, and another format drops the choice', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'S3');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('lake-zone');
  const format = dialog.getByRole('combobox', { name: /^format/ });
  const variant = dialog.getByRole('combobox', { name: /^variant/ });
  await expect(variant).toBeHidden();
  await format.selectOption('parquet');
  await expect(variant).toHaveValue('json');
  await variant.selectOption('native');
  await format.selectOption('csv');
  await expect(variant).toBeHidden();
  await format.selectOption('parquet');
  await expect(variant).toHaveValue('json');
  await variant.selectOption('native');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake');
  await dialog.screenshot({ path: test.info().outputPath('destination-native-variant.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toMatchObject([
    { id: 'lake', type: 's3', format: 'parquet', variant: 'native' },
  ]);
});

// A10, sources and destinations from a form.
test('A10: a destination that writes the record type writes its other keys in one column or a column each, or drops them, and a line format drops the choice', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'S3');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('lake-zone');
  const format = dialog.getByRole('combobox', { name: /^format/ });
  const keys = dialog.getByRole('combobox', { name: /^other keys/ });
  const column = dialog.getByRole('textbox', { name: /^column name/ });
  await expect(keys).toBeHidden();
  for (const f of ['parquet', 'avro', 'csv']) {
    await format.selectOption(f);
    await expect(keys).toHaveValue('column');
    await expect(column).toHaveAttribute('placeholder', 'rest');
  }
  await keys.selectOption('drop');
  await expect(column).toBeHidden();
  await keys.selectOption('each');
  await expect(keys).toHaveValue('each');
  await expect(column).toBeHidden();
  await format.selectOption('ndjson');
  await expect(keys).toBeHidden();
  await format.selectOption('parquet');
  await expect(keys).toHaveValue('column');
  await column.fill('extra');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake');
  await dialog.screenshot({ path: test.info().outputPath('destination-other-keys.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toMatchObject([
    { id: 'lake', type: 's3', format: 'parquet', otherKeysColumn: 'extra' },
  ]);
  expect(saved.config.destinations[0].otherKeys).toBeUndefined();
});

// A10, sources and destinations from a form. smeltr gzips a line file itself, at igzip's levels; the parquet writer
// gzips a parquet file, at its own.
test("A10: a parquet file takes the parquet writer's gzip levels, and changing format drops the level", async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await newDestination(admin, leader, 'S3');
  await dialog.getByRole('textbox', { name: /^bucket/ }).fill('lake-zone');
  await dialog.getByRole('textbox', { name: /^id/ }).fill('lake');
  await dialog.getByRole('button', { name: /^Endpoint and delivery/ }).click();
  const compression = dialog.getByRole('combobox', { name: /^compression/ });
  await expect(compression).toHaveValue('gzip');
  const level = dialog.getByRole('slider', { name: /^compression level/ });
  await expect(dialog.getByRole('slider', { name: 'compression level: 1' })).toBeVisible();
  await expect(level).toHaveAttribute('max', '3');
  await level.fill('3');
  await dialog.screenshot({ path: test.info().outputPath('destination-gzip-level-lines.png') });
  await dialog.getByRole('combobox', { name: /^format/ }).selectOption('parquet');
  await expect(compression).toHaveValue('zstd');
  await compression.selectOption('gzip');
  await expect(dialog.getByRole('slider', { name: 'compression level: 6' })).toBeVisible();
  await expect(level).toHaveAttribute('max', '9');
  await dialog.screenshot({ path: test.info().outputPath('destination-gzip-level-parquet.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await saveAndWait(admin);

  const saved = await api.get(`/api/areas/shared${ON}`);
  expect(saved.config.destinations).toMatchObject([
    { id: 'lake', type: 's3', format: 'parquet', compression: 'gzip' },
  ]);
  expect(saved.config.destinations[0].compressionLevel).toBeUndefined();
});

// A10, sources and destinations from a form. Nothing answers at the source's endpoint: the leader assigns a
// listing source to a worker whether or not its listing succeeds.
test('A10: the Routes page names the worker a listing source is assigned to', async ({
  admin,
  leader,
  api,
  fleet,
}) => {
  const branch = 'listing';
  await api.put(`/api/areas/shared/sources-and-routes?branch=${branch}`, {
    sources: [
      {
        id: 'landing',
        type: 's3List',
        bucket: 'landing-zone',
        region: 'us-east-1',
        endpoint: 'http://127.0.0.1:1',
        afterCommit: 'delete',
      },
    ],
  });
  await api.openChange(branch, 'Read the landing bucket');
  await api.deploy(branch);
  const w1 = await fleet.startWorker(leader, api, 'default', 'w1');

  await goto(admin, leader, '#/build/sources');
  const row = admin.getByRole('button', { name: /^landing\b/ });
  await expect(row).toContainText('assigned to w1', { timeout: 60_000 });
  await expect(row).not.toContainText('last heard');

  // An assigned worker gone quiet keeps the source, and the row says how long since it was heard.
  w1.child.kill('SIGSTOP');
  await expect(row).toContainText(/assigned to w1, last heard \d+s ago/, { timeout: 60_000 });
});

// A list shows each row's type, and the type chips, even when every row is of one type.
test('A10: the Sources page shows the type column and the type chips with one type of source', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'own-logs', type: 'logs', minLevel: 'info' },
      { id: 'more-logs', type: 'logs', minLevel: 'warn' },
    ],
  });
  await goto(admin, leader, '#/build/sources');
  await expect(admin.getByRole('button', { name: /^own-logs\b/ })).toContainText('smeltr logs');
  await expect(admin.getByRole('button', { name: 'type', exact: true })).toBeVisible();
  await expect(admin.getByRole('group', { name: 'Type' })).toBeVisible();
});

// A10, the Pipelines list: the same list as the Routes and Destinations pages, whose row opens the pipeline's editor.
test("A10: the Pipelines list finds a pipeline by name, marks shared/'s, and opens each from its name", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/common${ON}`, {
    id: 'common',
    name: 'Common',
    steps: [],
  });
  await api.post(`/api/worker-groups${ON}`, { id: 'west', name: 'west', hue: null });
  for (const [id, name] of [
    ['fw', 'Firewall'],
    ['dns', 'DNS'],
  ])
    await api.put(`/api/areas/west/pipelines/${id}${ON}`, { id, name, steps: [] });
  await goto(admin, leader, '#/build/pipelines');
  await admin.evaluate(() => localStorage.setItem('smeltr-scope', 'west'));
  await admin.reload();

  // shared/'s pipeline is listed among west's, with the dot, and its menu sends it to shared/.
  await expect(admin.locator('.row', { hasText: 'Common' }).locator('.shared-dot')).toBeVisible();
  await openRowMenu(admin, 'More actions for Common');
  await expect(admin.getByRole('button', { name: 'Edit in shared/', exact: true })).toBeVisible();
  await admin.keyboard.press('Escape');

  await admin.getByRole('searchbox', { name: 'Search pipelines' }).fill('fire');
  await expect(admin.getByRole('link', { name: 'DNS', exact: true })).toHaveCount(0);
  await admin.getByRole('link', { name: 'Firewall', exact: true }).click();
  await expect(admin).toHaveURL(/#\/build\/pipelines\/fw$/);
  await expect(admin.getByLabel('pipeline name')).toHaveValue('Firewall');

  // shared/'s pipeline's name opens it in shared/, where it is edited.
  await goto(admin, leader, '#/build/pipelines');
  await admin.getByRole('link', { name: 'Common', exact: true }).click();
  await expect(admin).toHaveURL(/#\/build\/pipelines\/common$/);
  expect(await admin.evaluate(() => localStorage.getItem('smeltr-scope'))).toBe('shared');
});

// A10, the Pipelines list for a person who cannot edit: the editor has no Export, so the list's menu stays to offer it.
test('A10: a viewer exports a pipeline from the Pipelines list, and is offered nothing else there', async ({
  api,
  leader,
  browser,
}) => {
  await api.put('/api/areas/shared/pipelines/tidy?branch=arrive', {
    id: 'tidy',
    name: 'tidy',
    steps: [],
  });
  await api.openChange('arrive', 'Add tidy');
  await api.deploy('arrive');
  await api.put('/api/roles/smeltr-readers', { areas: { shared: 'viewer' } });
  const made = await api.post('/api/accounts', {
    authSource: 'local',
    username: 'vera',
    displayName: 'Vera Viewer',
    roles: ['smeltr-readers'],
  });
  const first = await signedIn(leader, 'vera', made.temporaryPassword);
  await first.put('/api/auth/password', { username: 'vera', newPassword: 'vera-chosen-password' });
  await first.ctx.dispose();

  const viewer = await (await browser.newContext({ ignoreHTTPSErrors: true })).newPage();
  await viewer.addInitScript(() => localStorage.setItem('smeltr-scope', 'shared'));
  await viewer.goto(leader.url);
  await signInThroughGui(viewer, 'vera', 'vera-chosen-password');
  await goto(viewer, leader, '#/build/pipelines');
  await openRowMenu(viewer, 'More actions for tidy');
  await expect(viewer.getByRole('button', { name: 'Export', exact: true })).toBeVisible();
  await expect(viewer.getByRole('button', { name: 'Delete', exact: true })).toHaveCount(0);
  await expect(viewer.getByRole('link', { name: '+ Add pipeline' })).toHaveCount(0);
});

// A10, folders: any list files its rows under folders from a row's menu, and shows a band per folder that folds.
test("A10: a source and a pipeline are filed under a new folder, bands list by name with shared/'s apart, and a list with no folder shows no band", async ({
  admin,
  leader,
  api,
}) => {
  const metrics = (id: string, folder?: string) => ({
    id,
    type: 'metrics',
    bucketSeconds: 10,
    ...(folder ? { folder } : {}),
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [metrics('m-lon', 'emea'), metrics('m-syd'), metrics('m-zrh', 'zurich')],
  });
  await api.put(`/api/areas/shared/pipelines/tidy${ON}`, { id: 'tidy', name: 'tidy', steps: [] });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  const band = (folder: string) =>
    admin.getByRole('button', { name: new RegExp(`^${folder} \\d+$`) });
  const file = async (row: string, folder: string) => {
    await openRowMenu(admin, `More actions for ${row}`);
    await admin.getByRole('button', { name: 'Folder…' }).click();
    const dialog = admin.getByRole('dialog', { name: `folder for ${row}` });
    await dialog.getByRole('combobox', { name: 'folder' }).click();
    await admin.getByRole('option', { name: '+ New folder…' }).click();
    await dialog.getByRole('textbox', { name: 'new folder' }).fill(folder);
    await dialog.getByRole('button', { name: 'Set folder' }).click();
  };

  // Routes: m-syd moves from "no folder" to its new band, and is saved only with the page.
  await goto(admin, leader, '#/build/routes');
  // The bands are in their names' order, "no folder" among them, set apart by its style.
  await expect(admin.locator('span.band')).toHaveText(['emea 1', 'no folder 1', 'zurich 1']);
  await expect(band('no folder').locator('em')).toHaveText('no folder');
  await file('m-syd', 'apac');
  await expect(band('apac')).toBeVisible();
  await expect(band('no folder')).toHaveCount(0);
  const folderOf = async (id: string) =>
    (await api.get(`/api/areas/shared${ON}`)).config.sources.find(
      (s: { id: string }) => s.id === id,
    ).folder;
  expect(await folderOf('m-syd')).toBeUndefined();
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect.poll(() => folderOf('m-syd')).toBe('apac');
  // A band folds away its rows.
  await band('apac').click();
  await expect(admin.getByRole('button', { name: /^m-syd\b/ })).toHaveCount(0);

  // Pipelines have no Save on their list: filing one saves it at once.
  await goto(admin, leader, '#/build/pipelines');
  await expect(band('no folder')).toHaveCount(0);
  await file('tidy', 'cleanup');
  await expect(band('cleanup')).toBeVisible();
  await expect
    .poll(
      async () =>
        (await api.get(`/api/areas/shared${ON}`)).config.pipelines.find(
          (p: { id: string }) => p.id === 'tidy',
        ).folder,
    )
    .toBe('cleanup');

  // Destinations, where nothing has a folder, list as they always have.
  await goto(admin, leader, '#/build/destinations');
  await expect(admin.getByRole('button', { name: /^es-a\b/ })).toBeVisible();
  await expect(band('no folder')).toHaveCount(0);
  // In a worker group, shared/'s pipelines are a band of their own, by their folder in shared/, with the dot, and only
  // shared/ files them.
  await api.post(`/api/worker-groups${ON}`, { id: 'west', name: 'west', hue: null });
  await api.put(`/api/areas/west/pipelines/fw${ON}`, {
    id: 'fw',
    name: 'fw',
    folder: 'cleanup',
    steps: [],
  });
  await goto(admin, leader, '#/build/pipelines');
  await admin.evaluate(() => localStorage.setItem('smeltr-scope', 'west'));
  await admin.reload();
  await expect(admin.locator('span.band')).toHaveText(['cleanup 1', 'shared/cleanup 1']);
  await expect(admin.getByRole('button', { name: 'from shared/ shared/cleanup 1' })).toBeVisible();
  await openRowMenu(admin, 'More actions for tidy');
  await expect(admin.getByRole('button', { name: 'Edit in shared/', exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Folder…' })).toHaveCount(0);
});

/** Longer than a press must be held to pick a row up, to show that a press held this long picks nothing up. */
const HELD_MS = 600;

// A10, folders by dragging: a row held until it is picked up and dropped on a band is filed there, as Folder… files it.
test("A10: a row dragged onto a band is filed there, and shared/'s bands take none", async ({
  admin,
  leader,
  api,
}) => {
  const metrics = (id: string, folder?: string) => ({
    id,
    type: 'metrics',
    bucketSeconds: 10,
    ...(folder ? { folder } : {}),
  });
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [metrics('m-lon', 'emea'), metrics('m-syd')],
  });
  await api.put(`/api/areas/shared/pipelines/tidy${ON}`, {
    id: 'tidy',
    name: 'tidy',
    folder: 'cleanup',
    steps: [],
  });
  await api.post(`/api/worker-groups${ON}`, { id: 'west', name: 'west', hue: null });
  await api.put(`/api/areas/west/pipelines/fw${ON}`, {
    id: 'fw',
    name: 'fw',
    folder: 'net',
    steps: [],
  });
  await api.put(`/api/areas/west/pipelines/dns${ON}`, { id: 'dns', name: 'dns', steps: [] });
  const bandHead = (name: RegExp) => admin.getByRole('button', { name });
  /** Holds `row` until it is picked up, then drags it over the band head `name`. */
  const carry = async (row: string, name: RegExp) => {
    const r = (await admin.locator('.collapsible.row', { hasText: row }).boundingBox())!;
    await admin.mouse.move(r.x + r.width * 0.6, r.y + r.height / 2);
    await admin.mouse.down();
    await expect(admin.locator('.carried-chip')).toHaveText(row);
    const b = (await bandHead(name).boundingBox())!;
    await admin.mouse.move(b.x + b.width / 2, b.y + b.height / 2, { steps: 8 });
  };
  const folderOf = async (kind: 'sources' | 'pipelines', id: string, area = 'shared') =>
    (await api.get(`/api/areas/${area}${ON}`)).config[kind].find((o: { id: string }) => o.id === id)
      .folder;

  // Routes: m-syd dropped on emea is filed there, and saved only with the page.
  await goto(admin, leader, '#/build/routes');
  // A press held in an open row's body, where its settings and routes are, picks nothing up.
  await admin.getByRole('button', { name: /^m-lon\b/ }).click();
  const body = (await admin.locator('.collapsible.row > .body').first().boundingBox())!;
  await admin.mouse.move(body.x + body.width - 20, body.y + body.height / 2);
  await admin.mouse.down();
  await admin.waitForTimeout(HELD_MS);
  await expect(admin.locator('.carried-chip')).toHaveCount(0);
  await admin.mouse.up();
  await admin.getByRole('button', { name: /^m-lon\b/ }).click();
  await carry('m-syd', /^emea \d+$/);
  await expect(admin.locator('.band.drop-here')).toHaveText('emea 1');
  await admin.mouse.up();
  await expect(admin.locator('.carried-chip')).toHaveCount(0);
  await expect(admin.locator('span.band')).toHaveText(['emea 2']);
  expect(await folderOf('sources', 'm-syd')).toBeUndefined();
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect.poll(() => folderOf('sources', 'm-syd')).toBe('emea');

  // Pipelines in west: a shared/ band is no place to drop.
  await goto(admin, leader, '#/build/pipelines');
  await admin.evaluate(() => localStorage.setItem('smeltr-scope', 'west'));
  await admin.reload();
  await carry('dns', /shared\/cleanup \d+$/);
  await expect(admin.locator('.band.drop-here')).toHaveCount(0);
  await admin.mouse.up();
  await expect(admin.locator('span.band')).toHaveText(['net 1', 'no folder 1', 'shared/cleanup 1']);
  // A drop on "no folder" takes fw out of its folder, saved at once.
  await carry('fw', /^no folder \d+$/);
  await admin.mouse.up();
  await expect(admin.locator('span.band')).toHaveText(['no folder 2', 'shared/cleanup 1']);
  await expect.poll(() => folderOf('pipelines', 'fw', 'west')).toBeUndefined();
});

// A10, a logs source's level. Trace would feed its own reading back into it, so the form never offers it, and a
// source a file sets to trace shows the debug it reads.
test('A10: a logs source never offers trace, and one set to trace shows debug', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-logs', type: 'logs', minLevel: 'trace' }],
  });
  await goto(admin, leader, '#/build/sources');
  const row = admin.getByRole('button', { name: /^own-logs\b/ });
  await expect(row).toContainText('debug and above');
  await openSettings(admin, 'own-logs');
  const level = admin.getByRole('combobox', { name: /^min level/ });
  await expect(level).toHaveValue('debug');
  await expect(level.locator('option')).toHaveText(['error', 'warn', 'info', 'debug']);
  await admin.getByRole('button', { name: 'About min level' }).click();
  await expect(admin.getByText('never reads trace')).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('logs-min-level.png'), fullPage: true });
});

test('A1: a capture shows every record it holds, each opening on its fields', async ({
  admin,
  api,
  leader,
  fleet,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await fleet.startWorker(leader, api, 'default', 'w1');
  await goto(admin, leader, '#/build');
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Capture' }).click();
  await dialog.getByRole('spinbutton', { name: 'records' }).fill('12');
  await dialog.getByRole('spinbutton', { name: 'seconds' }).fill('60');
  await dialog.getByRole('button', { name: 'Start' }).click();

  const capture = admin.getByRole('dialog', { name: /^Captured (from|at) / });
  await expect(capture).toBeVisible({ timeout: 90_000 });
  const rows = capture.getByRole('button', { name: /^row \d+$/ });
  await expect(rows).toHaveCount(12);
  await rows.last().click();
  await expect(rows.last()).toHaveAttribute('aria-expanded', 'true');
});

// A grok step stores each capture at the type the pipeline gives it, from a schema it produces, else its pattern. A
// type the schema disagrees with is marked on the field's line, and its warning writes the schema's type.
test("a grok capture is stored at the pipeline's type, and a schema's warning writes its own", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/schemas${ON}`, [
    {
      id: 'web',
      fields: [
        { field: 'status', type: 'str' },
        { field: 'bytes', type: 'i64' },
      ],
    },
  ]);
  await api.put(`/api/areas/shared/pipelines/web${ON}`, {
    id: 'web',
    name: 'web',
    produces: ['web'],
    steps: [
      {
        type: 'parser',
        id: 'line',
        input: '_raw',
        kind: { type: 'grok', patterns: ['%{WORD:method}'] },
        declared: [],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/web');
  await admin.locator('button.expander[data-parser="grok"]').click();
  await admin
    .getByPlaceholder('%{IP:client} %{WORD:action}')
    .fill('%{WORD:method} %{INT:status} %{WORD:bytes} %{NUMBER:took} \\[%{HTTPDATE:at}\\]');
  const shown = (name: string) =>
    admin.getByRole('combobox', { name: `${name} type` }).locator('option:checked');
  await expect(shown('status')).toHaveText('str');
  await expect(shown('bytes')).toHaveText('i64');
  await expect(shown('took')).toHaveText('f64');
  await expect(shown('at')).toHaveText('datetime');

  // A type the schema disagrees with: the mark on its line shows the warning, whose button writes the schema's.
  await admin.getByRole('combobox', { name: 'bytes type' }).selectOption('str');
  const mark = admin.getByRole('button', { name: /^`?bytes`? is str, but web has it as i64/ });
  await mark.click();
  await admin.getByRole('button', { name: 'Write bytes as i64' }).first().click();
  await expect(shown('bytes')).toHaveText('i64');
  await expect(mark).toHaveCount(0);

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect
    .poll(
      async () =>
        (await api.get(`/api/areas/shared/pipelines/web${ON}`)).pipeline.steps[0].declared,
    )
    .toEqual([
      { name: 'method', type: 'str' },
      { name: 'status', type: 'str' },
      { name: 'bytes', type: 'i64' },
      { name: 'took', type: 'f64' },
      { name: 'at', type: { type: 'datetime', format: '%d/%b/%Y:%H:%M:%S %z' } },
    ]);
});

// A form longer than its dialog scrolls under the dialog's actions, and a person scrolls to what is there.
test("a field under a dialog's actions is one a person scrolls to", async ({ admin, leader }) => {
  await admin.setViewportSize({ width: 1440, height: 900 });
  const dialog = await newDestination(admin, leader, 'Elasticsearch');
  await dialog.getByText('Advanced', { exact: true }).click();
  await expect(dialog.getByText('stall after (seconds)')).toBeAttached();
  expect(await onScreen(admin, false)).toEqual([]);
});

test('the end of a page is one a person scrolls out from under the Save bar', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await admin.setViewportSize({ width: 390, height: 844 });
  await goto(admin, leader, '#/build/routes');
  await routeFrom(admin, 'own-metrics');
  // Refused, the bar grows a line.
  await expect(admin.getByText('a route from own-metrics names no pipeline')).toBeVisible();
  await showExceptions(admin, admin.locator('.box.pipe'));
  await admin.evaluate(() => window.scrollTo(0, document.documentElement.scrollHeight));
  // What the page ends with, the route's Exceptions, is wholly above the bar.
  const exceptions = admin.getByRole('button', { name: /^Exceptions/ });
  const last = (await exceptions
    .locator('xpath=ancestor::div[contains(@class,"collapsible")][1]')
    .boundingBox())!;
  const bar = (await admin.locator('.save-bar').boundingBox())!;
  expect(last.y + last.height).toBeLessThanOrEqual(bar.y);
});

// The scope chip is the page's: a page keeps one shell while it loads and once it has, so the chip's menu opened
// during the load is still open, and still picks, after it.
test('the scope menu opened while a page loads still picks once it has loaded', async ({
  admin,
  leader,
}) => {
  let release!: () => void;
  const held = new Promise<void>((r) => (release = r));
  await admin.route('**/api/areas/shared?*', async (route) => {
    await held;
    await route.continue();
  });
  await goto(admin, leader, '#/build/destinations');
  await expect(admin.getByText('Loading…')).toBeVisible();
  await admin.getByRole('button', { name: 'Shared configuration', exact: true }).click();
  const option = admin.getByRole('button', { name: /^default\b/ });
  await expect(option).toBeVisible();
  release();
  await expect(admin.getByRole('heading', { name: 'Destinations' })).toBeVisible();
  await expect(option).toBeVisible();
  await option.click();
  await expect(
    admin.getByRole('button', { name: 'Worker group default', exact: true }),
  ).toBeVisible();
});

test("a pipeline's columns drag, and keep their width", async ({ admin, api, leader }) => {
  await api.put('/api/areas/shared/pipelines/orders?branch=work', {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await goto(admin, leader, '#/build/pipelines/orders');
  const edge = admin.getByRole('separator', { name: 'Resize the columns' });
  const at = async () => {
    const line = (await edge.boundingBox())!;
    return line.x + line.width / 2;
  };
  const half = await at();
  await drag(admin, edge, half - 200, 400);
  // The line stands in the gap after the steps, which end where the pointer was.
  const dragged = await at();
  expect(Math.abs(dragged - (half - 200))).toBeLessThan(25);
  await admin.reload();
  await expect.poll(at).toBe(dragged);
  await edge.dblclick();
  expect(await at()).not.toBe(dragged);

  // Dragged wide, they give way to the docs panel rather than run under it.
  const window = admin.viewportSize()!.width;
  await drag(admin, edge, window - 300, 400);
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  const docs = admin.getByRole('separator', { name: 'Resize the docs panel' });
  await drag(admin, docs, 0, 400);
  const end = await admin.locator('.columns > .right-col').boundingBox();
  expect(end!.x + end!.width).toBeLessThanOrEqual(window * 0.4);
  expect(end!.width).toBeGreaterThanOrEqual(200);
});

// The editor warns about text too long for Elasticsearch to index once a route sends the pipeline to a destination that
// creates data streams.
test('a pipeline whose data stream would not find long text is told which field to map', async ({
  admin,
  leader,
  api,
}) => {
  const pipeline = {
    id: 'app',
    name: 'app',
    steps: [
      {
        type: 'eval',
        id: 'e',
        assignments: [{ target: '["@timestamp"]', expr: 'now()' }],
      },
    ],
  };
  await api.put(`/api/areas/shared/pipelines/app${ON}`, pipeline);
  await api.put(`/api/areas/shared/samples/app${ON}`, {
    id: 'app',
    name: 'app',
    ...pasted([{ _raw: 'stack trace '.repeat(100) }]),
  });
  const warning = admin.getByText('Choose an Elasticsearch type');
  await goto(admin, leader, '#/build/pipelines/app/for/app');
  await expect(admin.getByText('stack trace').first()).toBeVisible();
  await expect(warning, 'no route sends it to Elasticsearch').toHaveCount(0);

  await api.put(`/api/areas/shared/destinations${ON}`, [
    {
      id: 'es',
      type: 'elasticsearch',
      url: 'https://es.internal:9200',
      defaultIndex: 'logs-app-prod',
      autoCreate: true,
    },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [{ id: 'k', type: 'kafka', brokers: '127.0.0.1:9', topics: ['a'], groupId: 'g' }],
    routes: [{ id: 'k', source: 'k', pipeline: 'app', deliver: [{ to: ['es'] }] }],
  });
  await admin.reload();
  await expect(warning).toContainText('_raw');
  await warning.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('long-text-warning.png') });
});

// Smeltr records no lowest or highest value for these columns in a Delta table, so the step that sorts by one says so,
// where the pipeline reaches Delta.
test('a step that sorts a Delta table by a bool or bytes column is warned of', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/pipelines/access${ON}`, {
    id: 'access',
    name: 'access',
    steps: [
      { type: 'code', id: 'fields', body: 'host = "web-1"; ok = true;' },
      {
        type: 'code',
        id: 'sort',
        body: '__destination.sortOrder = ["host", "ok"];',
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/access${ON}`, {
    id: 'access',
    name: 'access',
    ...pasted([{ _raw: 'GET /' }]),
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    { id: 'lake', type: 'delta', location: 's3://lake/access', region: 'us-east-1' },
  ]);
  const warning = admin.getByText('Remove ok from __destination.sortOrder');
  await goto(admin, leader, '#/build/pipelines/access/for/access');
  await expect(admin.getByText('web-1').first()).toBeVisible();
  await expect(warning, 'no route sends it to the lake').toHaveCount(0);

  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'web', type: 'kafka', brokers: '127.0.0.1:9', topics: ['access'], groupId: 'g' },
    ],
    routes: [{ id: 'web', source: 'web', pipeline: 'access', deliver: [{ to: ['lake'] }] }],
  });
  await admin.reload();
  await expect(warning).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('delta-sort-warning.png') });
});

// Every row in a partition has the same value for a column that partitions the table by its own value, so the step that
// sorts by one says so. The values of a column under a transform can differ within a partition, so that one is not named.
test('a step that sorts by a column that partitions a table it reaches is warned of', async ({
  admin,
  leader,
  api,
}) => {
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await api.put(`/api/areas/shared/pipelines/access${ON}`, {
    id: 'access',
    name: 'access',
    steps: [
      { type: 'code', id: 'fields', body: 'host = "web-1"; user = "ana"; ok = true;' },
      {
        type: 'code',
        id: 'sort',
        body: '__destination.sortOrder = ["host", "user", "ok"];',
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/access${ON}`, {
    id: 'access',
    name: 'access',
    ...pasted([{ _raw: 'GET /' }]),
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    {
      id: 'lake',
      type: 'delta',
      location: 's3://lake/access',
      region: 'us-east-1',
      partitionBy: ['host', 'ok'],
    },
    {
      id: 'tables',
      type: 'iceberg',
      catalog: 'http://127.0.0.1:9',
      namespace: 'logs',
      table: 'access',
      partitionBy: ['host', 'bucket(16, user)'],
    },
  ]);
  const warning = admin.getByText('Sort by host only if');
  await goto(admin, leader, '#/build/pipelines/access/for/access');
  await expect(admin.getByText('web-1').first()).toBeVisible();
  await expect(warning, 'no route sends it to a table').toHaveCount(0);

  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'web', type: 'kafka', brokers: '127.0.0.1:9', topics: ['access'], groupId: 'g' },
    ],
    routes: [
      { id: 'web', source: 'web', pipeline: 'access', deliver: [{ to: ['lake', 'tables'] }] },
    ],
  });
  await admin.reload();
  await expect(warning).toBeVisible();
  await expect(warning).toContainText('for lake and tables are partitioned by host');
  await expect(admin.getByText('Sort by user only if')).toHaveCount(0);
  await expect(admin.getByText('Remove ok from __destination.sortOrder')).toBeVisible();
  await expect(admin.getByText('Sort by ok only if'), 'one warning is enough').toHaveCount(0);
  await warning.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('partition-sort-warning.png') });
});

// The fields whose sampled values people search for one exact value are offered as bloom filters, where the pipeline
// reaches a destination that writes them.
test('a pipeline that reaches Iceberg is offered bloom filters, which Add writes', async ({
  admin,
  leader,
  api,
}) => {
  const field = (name: string, type = 'str') => ({ name, type });
  await api.put(`/api/areas/shared/pipelines/access${ON}`, {
    id: 'access',
    name: 'access',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [
          { name: 'source', type: { type: 'struct', fields: [field('ip')] } },
          { name: 'user', type: { type: 'struct', fields: [field('name')] } },
          field('method'),
          field('status', 'i64'),
          field('account', 'i64'),
        ],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/access${ON}`, {
    id: 'access',
    name: 'access',
    ...pasted(
      Array.from({ length: 40 }, (_, i) => ({
        _raw: JSON.stringify({
          source: { ip: `10.1.2.${i % 7}` },
          user: { name: `user${i}` },
          method: i % 3 ? 'GET' : 'POST',
          status: 200,
          account: 1000 + i,
        }),
      })),
    ),
  });
  await api.put(`/api/areas/shared/destinations${ON}`, [
    {
      id: 'lake',
      type: 'iceberg',
      catalog: 'https://catalog.example.com',
      namespace: 'web',
      table: 'access_log',
    },
  ]);
  const suggestion = admin.locator('.recommended-note').filter({ hasText: 'Add bloom filters' });
  await goto(admin, leader, '#/build/pipelines/access/for/access');
  await expect(admin.getByText('10.1.2.3').first()).toBeVisible();
  await expect(suggestion, 'no route sends it to the lake').toBeHidden();

  await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
    sources: [
      { id: 'web', type: 'kafka', brokers: '127.0.0.1:9', topics: ['access'], groupId: 'g' },
    ],
    routes: [{ id: 'web', source: 'web', pipeline: 'access', deliver: [{ to: ['lake'] }] }],
  });
  await admin.reload();
  await expect(suggestion).toContainText('account, source.ip and user.name');
  await suggestion.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: test.info().outputPath('bloom-filters-suggested.png') });
  await suggestion.getByRole('button', { name: 'Bloom filters' }).click();
  await admin.screenshot({ path: test.info().outputPath('bloom-filters-help.png') });
  await admin.keyboard.press('Escape');

  await suggestion.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(suggestion).toBeHidden();
  await admin.screenshot({ path: test.info().outputPath('bloom-filters-added.png') });
  await saveAndWait(admin);
  const saved = await api.get(`/api/areas/shared/pipelines/access${ON}`);
  expect(saved.pipeline.steps.at(-1).assignments).toEqual([
    { target: '__destination.bloomFilters', expr: '["account", "source.ip", "user.name"]' },
  ]);
});

// The author picks what a table is sorted by, among the fields whose sampled values would let a filter skip files.
for (const [kind, table] of [
  [
    'Iceberg',
    {
      type: 'iceberg',
      catalog: 'https://catalog.example.com',
      namespace: 'security',
      table: 'logins',
    },
  ],
  ['Delta', { type: 'delta', location: 's3://lake/logins', region: 'us-east-1' }],
] as const)
  test(`a pipeline that reaches ${kind} is offered a sort order, which Add writes`, async ({
    admin,
    leader,
    api,
  }) => {
    await admin.setViewportSize({ width: 1920, height: 1080 });
    const field = (name: string, type = 'str') => ({ name, type });
    await api.put(`/api/areas/shared/pipelines/logins${ON}`, {
      id: 'logins',
      name: 'Windows logins',
      steps: [
        {
          type: 'parser',
          id: 'body',
          input: '_raw',
          kind: { type: 'json' },
          declared: [
            field('host'),
            field('account'),
            field('event_code', 'i64'),
            field('source_ip'),
            field('status'),
          ],
        },
      ],
    });
    await api.put(`/api/areas/shared/samples/logins${ON}`, {
      id: 'logins',
      name: 'logins',
      ...pasted(
        Array.from({ length: 60 }, (_, i) => ({
          _raw: JSON.stringify({
            host: `ws-${(i * 7) % 12}`,
            account: `user${(i * 11) % 17}`,
            event_code: [4624, 4625, 4634, 4672][i % 4],
            source_ip: `10.1.2.${(i * 5) % 23}`,
            status: i % 5 ? 'success' : 'failure',
          }),
        })),
      ),
    });
    const lake = (settings: object) =>
      api.put(`/api/areas/shared/destinations${ON}`, [{ id: 'lake', ...table, ...settings }]);
    await lake({ sortOrder: ['host'] });
    await api.put(`/api/areas/shared/sources-and-routes${ON}`, {
      sources: [
        { id: 'events', type: 'kafka', brokers: '127.0.0.1:9', topics: ['logins'], groupId: 'g' },
      ],
      routes: [{ id: 'events', source: 'events', pipeline: 'logins', deliver: [{ to: ['lake'] }] }],
    });
    const suggestion = admin.locator('.recommended-note').filter({ hasText: 'Sort the table' });
    await goto(admin, leader, '#/build/pipelines/logins/for/logins');
    await expect(admin.getByText('10.1.2.5').first()).toBeVisible();
    await expect(admin.getByText('destination lake')).toBeVisible();
    await expect(suggestion, 'the destination has a default sort order').toBeHidden();

    await lake({ partitionBy: ['event_code'] });
    await admin.reload();
    await expect(suggestion).toBeVisible();
    const shot = (name: string) =>
      admin.screenshot({ path: test.info().outputPath(`sort-order-${name}.png`) });
    await shot('suggested');
    await suggestion.getByRole('button', { name: 'Sort order' }).click();
    await shot('help');
    await admin.keyboard.press('Escape');

    const add = suggestion.getByRole('button', { name: 'Add', exact: true });
    await expect(add, 'no field is chosen').toBeDisabled();
    const options = admin.getByRole('option');
    await suggestion.getByLabel('sort by').click();
    await expect(
      options,
      'event_code partitions the table, and most records have one status',
    ).toHaveText(['account', 'host', 'source_ip']);
    await options.getByText('host').click();
    await suggestion.getByLabel('then by').click();
    await expect(options).toHaveText(['no second field', 'account', 'source_ip']);
    await shot('second-field');
    await options.getByText('account').click();
    await shot('chosen');
    await add.click();
    await expect(suggestion).toBeHidden();
    await shot('added');
    await saveAndWait(admin);
    const saved = await api.get(`/api/areas/shared/pipelines/logins${ON}`);
    expect(saved.pipeline.steps.at(-1).assignments).toEqual([
      { target: '__destination.sortOrder', expr: '["host", "account"]' },
    ]);
  });
