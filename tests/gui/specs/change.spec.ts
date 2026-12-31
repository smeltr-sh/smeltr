// Change and deploy (W1-W11) and reading the history (S4): editing on a branch, opening a change, reviewing
// it, bringing it current, deploying it, closing it, rolling back, and the branch list.
import { test, expect, addAccount, goto, signInThroughGui, type Api, type Leader } from '../fleet';
import { pasted, recordsOf } from '../samples';
import type { Page, Route } from '@playwright/test';
import { openRowMenu } from '../moves/admin';
import { historyRow } from '../moves/change';

type Table = { id: string; type: 'inline'; headers: string[]; rows: string[][] };

/** A hand-built lookup table with one row: the smallest object a branch can carry. */
function table(id: string, value = '1'): Table {
  return { id, type: 'inline', headers: ['key', 'value'], rows: [['red', value]] };
}

/** Saves `tables` as `shared/`'s whole set of lookup tables on `branch`, as one commit. */
async function putTables(api: Api, branch: string, tables: Table[]) {
  await api.put(`/api/areas/shared/lookups?branch=${encodeURIComponent(branch)}`, tables);
}

/** A branch carrying `tables`, opened for review as `title`. */
async function arrangeChange(api: Api, branch: string, title: string, tables: Table[]) {
  await putTables(api, branch, tables);
  await api.openChange(branch, title);
}

/** The branch chip in the nav, which names the branch every page reads and writes. */
function branchChip(page: Page) {
  return page.getByRole('button', { name: /^Branch: / });
}

/** Picks `name` from the branch chip, which reloads the page onto it. */
async function switchBranch(page: Page, name: string) {
  await branchChip(page).click();
  await page.getByRole('button', { name: new RegExp(`^${name} `) }).click();
  await expect(branchChip(page)).toHaveAccessibleName(new RegExp(`^Branch: ${name}\\b`));
}

/** Adds a hand-built lookup table named `id` on the Lookup tables page, without saving it. */
async function addTable(page: Page, leader: Leader, id: string) {
  await goto(page, leader, '#/build/lookups');
  await page.getByRole('button', { name: '+ Add table' }).click();
  await page.getByRole('button', { name: 'Built by hand' }).click();
  await page.getByLabel('id', { exact: true }).fill(id);
  await page.getByRole('button', { name: 'Add', exact: true }).click();
}

/** The table ids `shared/` holds on `branch`. */
async function tablesOn(api: Api, branch: string): Promise<string[]> {
  const res = await api.get(`/api/areas/shared?branch=${encodeURIComponent(branch)}`);
  return res.config.lookupTables.map((t: Table) => t.id);
}

async function branchNames(api: Api): Promise<string[]> {
  return (await api.get('/api/branches')).branches.map((b: { name: string }) => b.name);
}

test('an edit aimed at main asks for a branch, and saying no saves nothing', async ({
  admin,
  api,
  leader,
}) => {
  // W1
  await switchBranch(admin, 'main');
  await expect(branchChip(admin)).toHaveText(/main\s*· read-only/);

  await addTable(admin, leader, 'colors');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  const prompt = admin.getByRole('dialog', { name: 'branch required' });
  await expect(prompt).toBeVisible();
  // Who is editing and what: the admin, on the lookup tables.
  await expect(prompt.getByLabel('branch to edit on')).toHaveValue('admin/lookups');
  await prompt.getByRole('button', { name: "Don't save" }).click();
  await expect(prompt).toBeHidden();
  await expect(admin.getByText('not saved -- no branch was chosen to save it on')).toBeVisible();
  expect(await branchNames(api)).toEqual([]);
  expect(await tablesOn(api, 'main')).toEqual([]);

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(prompt).toBeVisible();
  await prompt.getByLabel('branch to edit on').fill('add-colors');
  await prompt.getByRole('button', { name: 'Edit on this branch' }).click();
  await expect(prompt).toBeHidden();

  await expect(branchChip(admin)).toHaveAccessibleName('Branch: add-colors');
  await expect(admin.getByText('Not deployed')).toBeVisible();
  await expect(admin.getByText('1 save, not open for review yet')).toBeVisible();
  expect(await tablesOn(api, 'add-colors')).toEqual(['colors']);
  expect(await tablesOn(api, 'main')).toEqual([]);
});

test('a second save on main before the branch prompt opens is refused, and the first is saved', async ({
  admin,
  api,
  leader,
}) => {
  for (const id of ['first', 'second']) {
    await api.put(`/api/areas/shared/pipelines/${id}?branch=base`, { id, name: id, steps: [] });
  }
  await api.openChange('base', 'two pipelines');
  await api.deploy('base');
  await switchBranch(admin, 'main');
  await goto(admin, leader, '#/build/pipelines');

  const lookups: Route[] = [];
  await admin.route('**/api/branches', (route) => void lookups.push(route));
  const remove = admin.getByRole('button', { name: 'Delete', exact: true });
  await openRowMenu(admin, 'More actions for first');
  await remove.click();
  const sure = admin.getByRole('dialog', { name: 'delete pipeline' });
  await sure.getByRole('button', { name: 'Delete' }).click();
  await expect.poll(() => lookups.length).toBe(1);

  await openRowMenu(admin, 'More actions for second');
  await admin.getByRole('button', { name: 'Folder…' }).click();
  const folder = admin.getByRole('dialog', { name: 'folder for second' });
  await folder.getByRole('combobox', { name: 'folder' }).click();
  await admin.getByRole('option', { name: '+ New folder…' }).click();
  await folder.getByRole('textbox', { name: 'new folder' }).fill('emea');
  await folder.getByRole('button', { name: 'Set folder' }).click();
  await expect.poll(() => lookups.length).toBe(2);

  const prompt = admin.getByRole('dialog', { name: 'branch required' });
  await lookups[0].continue();
  await expect(prompt).toBeVisible();
  await lookups[1].continue();
  await expect(prompt.getByText('not saved -- no branch was chosen to save it on')).toBeVisible();
  await admin.unroute('**/api/branches');
  await expect(prompt.getByLabel('branch to edit on')).toHaveValue('admin/pipeline-first');
  await prompt.getByRole('button', { name: 'Edit on this branch' }).click();
  await expect(branchChip(admin)).toHaveAccessibleName('Branch: admin/pipeline-first');
  const pipelines = async () =>
    (await api.get('/api/areas/shared?branch=admin%2Fpipeline-first')).config.pipelines;
  await expect.poll(async () => (await pipelines()).length).toBe(1);
  const [kept] = await pipelines();
  expect([kept.id, kept.folder]).toEqual(['second', undefined]);
});

test('the branch bar opens a change from a form filled from what changed', async ({
  admin,
  api,
  leader,
}) => {
  // W2
  await putTables(api, 'add-colors', [table('colors')]);
  await goto(admin, leader, '#/changes');
  await switchBranch(admin, 'add-colors');
  await expect(admin.getByText('Not deployed')).toBeVisible();
  await expect(admin.getByText('1 save, not open for review yet')).toBeVisible();

  await admin.getByRole('button', { name: 'Open for review' }).click();
  const title = admin.getByLabel('Title');
  await expect(title).toBeEnabled();
  await expect(title).not.toHaveValue('');
  await expect(admin.getByText('no tests reach this change')).toBeVisible();
  await expect(admin.getByText(/^1 file ·/)).toBeVisible();

  await title.fill('Add the colors table');
  await admin.getByLabel('Description').fill('Colors for the enrichment step.');
  await admin.getByRole('button', { name: 'Open for review' }).click();

  await expect(admin).toHaveURL(/#\/changes\/review\/add-colors$/);
  await expect(admin.getByRole('heading', { name: 'Add the colors table' })).toBeVisible();
  await expect(admin.getByText('Colors for the enrichment step.')).toBeVisible();
  await expect(admin.getByText(/open for review — 1 file/)).toBeVisible();
  // A lone administrator reviews their own change.
  await expect(admin.getByRole('radiogroup', { name: 'Review' })).toBeVisible();

  await admin.getByRole('button', { name: 'Rename this change' }).click();
  await admin.getByLabel('change title').fill('Add colors for enrichment');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByRole('heading', { name: 'Add colors for enrichment' })).toBeVisible();
});

// The leader starts a branch only for an editor somewhere, so only one is offered the form.
test('a branch is offered to start only to an editor somewhere', async ({
  api,
  leader,
  browser,
}) => {
  for (const [role, level] of [
    ['readers', 'viewer'],
    ['writers', 'editor'],
  ])
    await api.put(`/api/roles/${role}`, { areas: { default: level } });
  for (const [username, role, offered] of [
    ['vera', 'readers', 0],
    ['eddie', 'writers', 1],
  ] as const) {
    await (await addAccount(leader, api, username, username, [role])).ctx.dispose();
    const context = await browser.newContext({ ignoreHTTPSErrors: true });
    const page = await context.newPage();
    await page.goto(leader.url);
    await signInThroughGui(page, username, `${username}-chosen-password`);
    await goto(page, leader, '#/changes');
    await expect(page.getByRole('heading', { name: 'Branches' })).toBeVisible();
    await expect(page.getByRole('button', { name: 'Start a branch' })).toHaveCount(offered);
    await expect(page.getByPlaceholder('a name for new work')).toHaveCount(offered);
    await context.close();
  }
});

test('a reviewer sees the diff, comments, requests changes and approves', async ({
  admin,
  api,
  leader,
}) => {
  // W3
  const rita = await addAccount(leader, api, 'rita', 'Rita Author');
  await arrangeChange(rita, 'rita-colors', 'Add the colors table', [table('colors')]);

  await goto(admin, leader, '#/changes');
  await admin.getByRole('link', { name: /Add the colors table/ }).click();
  await expect(admin.getByRole('heading', { name: 'Add the colors table' })).toBeVisible();
  await expect(
    admin.getByText(/Rita Author\s+wants to deploy 1 save from rita-colors/),
  ).toBeVisible();
  await expect(admin.getByText('1 object')).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Comment on colors' })).toBeVisible();
  await expect(admin.getByText('No reviews yet')).toBeVisible();

  const comment = admin.getByRole('textbox', { name: 'Comment', exact: true });
  await comment.fill('Is red the only key we need?');
  await admin.getByRole('button', { name: 'Submit' }).click();
  await expect(admin.getByText('Is red the only key we need?')).toBeVisible();

  await comment.fill('Add blue before this ships.');
  await admin.getByRole('radio', { name: 'Request changes' }).check();
  await admin.getByRole('button', { name: 'Submit' }).click();
  await expect(admin.getByText('Administrator requested changes', { exact: true })).toBeVisible();
  // A request for changes is shown beside Approve & deploy, and does not block it.
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeEnabled();

  await comment.fill('Fine as it is.');
  await admin.getByRole('radio', { name: 'Approve' }).check();
  await admin.getByRole('button', { name: 'Submit' }).click();
  await expect(admin.getByText('Approved by Administrator', { exact: true })).toBeVisible();
});

test('a change behind main is brought current, and its conflict is the author’s to settle', async ({
  admin,
  api,
  leader,
}) => {
  // W4
  await arrangeChange(api, 'base', 'Seed colors', [table('colors', '0')]);
  await api.deploy('base');
  await arrangeChange(api, 'mine', 'Red is one', [table('colors', '1')]);
  await arrangeChange(api, 'theirs', 'Red is two', [table('colors', '2')]);
  await api.deploy('theirs');

  await goto(admin, leader, '#/changes/review/mine');
  await expect(admin.getByRole('heading', { name: 'Red is one' })).toBeVisible();
  await expect(admin.getByText('Behind main by 1 commit', { exact: true })).toBeVisible();
  await expect(
    admin
      .getByText('Behind main by 1 commit — bring the branch current first.')
      .filter({ visible: true }),
  ).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeDisabled();

  await admin.getByRole('button', { name: 'Bring current' }).click();
  await expect(admin.getByRole('heading', { name: 'Conflicts' })).toBeVisible();
  await expect(admin.getByRole('heading', { name: 'shared · Lookup table colors' })).toBeVisible();
  const version = (side: string) => admin.getByRole('group', { name: side, exact: true });
  await expect(version('Base')).toContainText('"0"');
  await expect(version('Main')).toContainText('"2"');
  await expect(version('This branch')).toContainText('"1"');
  await admin.getByLabel('Keep').selectOption('work');
  await admin.getByRole('button', { name: 'Apply' }).click();

  await expect(admin.getByText('Current with main', { exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeEnabled();
  const mine = (await api.get('/api/areas/shared?branch=mine')).config.lookupTables;
  expect(mine[0].rows).toEqual([['red', '1']]);
});

test('approving deploys the change as one commit on main and deletes its branch', async ({
  admin,
  api,
  leader,
}) => {
  // W5
  await arrangeChange(api, 'ship-it', 'Add the colors table', [table('colors')]);

  await goto(admin, leader, '#/changes/review/ship-it');
  await admin.getByRole('button', { name: 'Approve & deploy' }).click();
  const confirm = admin.getByRole('dialog', { name: 'approve & deploy' });
  await expect(confirm).toContainText('deletes the branch ship-it');
  await confirm.getByRole('button', { name: 'Approve & deploy', exact: true }).click();

  await expect(admin).not.toHaveURL(/#\/changes\/review/);
  expect(await branchNames(api)).toEqual([]);
  expect(await tablesOn(api, 'main')).toEqual(['colors']);

  await goto(admin, leader, '#/changes/history');
  const row = historyRow(admin, 'Add the colors table');
  await expect(row).toContainText('running now');
  await expect(row.getByRole('cell', { name: 'Author: Administrator', exact: true })).toBeVisible();
  await expect(
    row.getByRole('cell', { name: 'Deployed by: Administrator', exact: true }),
  ).toBeVisible();
});

test('approving a change where a group does not load asks twice, then deploys it', async ({
  admin,
  api,
  leader,
}) => {
  // The save lands, though the route names a source nothing holds, so the default group does not load.
  await api.put('/api/areas/shared/sources-and-routes?branch=broken', {
    routes: [{ id: 'r1', source: 'nothing', pipeline: 'gone' }],
  });
  await api.openChange('broken', 'Route to gone');

  await admin.setViewportSize({ width: 1920, height: 1080 });
  await goto(admin, leader, '#/changes/review/broken');
  await admin.getByRole('button', { name: 'Approve & deploy' }).click();
  await admin
    .getByRole('dialog', { name: 'approve & deploy' })
    .getByRole('button', { name: 'Approve & deploy', exact: true })
    .click();
  const first = admin.getByRole('dialog', { name: 'problems found' });
  await expect(first).toContainText('Worker group default: route');
  await admin.screenshot({ path: test.info().outputPath('approve-does-not-load.png') });
  await first.getByRole('button', { name: 'Continue' }).click();
  const anyway = admin.getByRole('dialog', { name: 'deploy anyway' });
  await expect(anyway).toContainText('Worker group default will keep its old configuration.');
  await admin.screenshot({ path: test.info().outputPath('approve-deploy-anyway.png') });
  await anyway.getByRole('button', { name: 'Deploy anyway' }).click();

  await expect(admin).not.toHaveURL(/#\/changes\/review/);
  expect(await branchNames(api)).toEqual([]);
});

test('approving a change with an error in a pipeline says its sources will stop', async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/pipelines/bad?branch=uncompiled', {
    id: 'bad',
    name: 'Bad',
    steps: [{ id: 's', type: 'code', body: 'x = nope;' }],
  });
  await api.put('/api/areas/shared/sources-and-routes?branch=uncompiled', {
    sources: [{ id: 'web', type: 'metrics', bucketSeconds: 60 }],
    routes: [{ id: 'r1', source: 'web', pipeline: 'bad' }],
  });
  await api.openChange('uncompiled', 'Misspell a field');

  await admin.setViewportSize({ width: 1920, height: 1080 });
  await goto(admin, leader, '#/changes/review/uncompiled');
  await admin.getByRole('button', { name: 'Approve & deploy' }).click();
  await admin
    .getByRole('dialog', { name: 'approve & deploy' })
    .getByRole('button', { name: 'Approve & deploy', exact: true })
    .click();
  await admin
    .getByRole('dialog', { name: 'problems found' })
    .getByRole('button', { name: 'Continue' })
    .click();
  const anyway = admin.getByRole('dialog', { name: 'deploy anyway' });
  await expect(anyway).toContainText('Until you deploy a fix, these will not run: source web.');
  await admin.screenshot({ path: test.info().outputPath('approve-uncompiled.png') });
  await anyway.getByRole('button', { name: 'Cancel' }).click();
  expect(await branchNames(api)).toContain('uncompiled');
});

test('approving a change where two groups read one consumer group from different starts asks in its own words', async ({
  admin,
  api,
  leader,
}) => {
  for (const [group, start] of [
    ['east', 'earliest'],
    ['west', 'latest'],
  ]) {
    await api.post('/api/worker-groups?branch=starts', { id: group, name: group });
    await api.put(`/api/areas/${group}/sources-and-routes?branch=starts`, {
      sources: [
        {
          id: 'k',
          type: 'kafka',
          brokers: '127.0.0.1:9',
          topics: ['t'],
          groupId: 'g',
          start: { type: start },
        },
      ],
    });
  }
  await api.openChange('starts', 'Two starts');

  await admin.setViewportSize({ width: 1920, height: 1080 });
  await goto(admin, leader, '#/changes/review/starts');
  await admin.getByRole('button', { name: 'Approve & deploy' }).click();
  await admin
    .getByRole('dialog', { name: 'approve & deploy' })
    .getByRole('button', { name: 'Approve & deploy', exact: true })
    .click();
  const first = admin.getByRole('dialog', { name: 'problems found' });
  await expect(first).toContainText('different starts');
  await admin.screenshot({ path: test.info().outputPath('approve-different-starts.png') });
  await first.getByRole('button', { name: 'Continue' }).click();
  const anyway = admin.getByRole('dialog', { name: 'deploy anyway' });
  await expect(anyway).toContainText('Worker group west will run the new configuration.');
  await admin.screenshot({ path: test.info().outputPath('approve-starts-deploy-anyway.png') });
  await anyway.getByRole('button', { name: 'Deploy anyway' }).click();

  await expect(admin).not.toHaveURL(/#\/changes\/review/);
  expect(await branchNames(api)).toEqual([]);
});

test('closing a change with a reason keeps its branch', async ({ admin, api, leader }) => {
  // W6
  await arrangeChange(api, 'not-yet', 'Add the colors table', [table('colors')]);

  await goto(admin, leader, '#/changes/review/not-yet');
  await admin
    .getByRole('textbox', { name: 'Comment', exact: true })
    .fill('Waiting on the blue key.');
  await admin.getByRole('button', { name: 'Close change' }).click();

  await expect(admin.getByText('Closed', { exact: true }).first()).toBeVisible();
  await expect(admin.getByText('Waiting on the blue key.').first()).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Reopen change' })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeDisabled();

  await goto(admin, leader, '#/changes');
  const row = admin.getByRole('row').filter({ hasText: 'not-yet' });
  await expect(row).toContainText('Closed');
  expect(await tablesOn(api, 'not-yet')).toEqual(['colors']);
});

test('closing needs no reason', async ({ admin, api, leader }) => {
  // W6
  await arrangeChange(api, 'mine-alone', 'Add the colors table', [table('colors')]);

  await goto(admin, leader, '#/changes/review/mine-alone');
  await admin.getByRole('button', { name: 'Close change' }).click();
  await expect(admin.getByText(/Closed without a reason/).first()).toBeVisible();
  expect(await branchNames(api)).toEqual(['mine-alone']);
});

test('History rolls the fleet back to an earlier commit and holds it there', async ({
  admin,
  api,
  leader,
}) => {
  // W7
  await arrangeChange(api, 'ship-it', 'Add the colors table', [table('colors')]);
  await api.deploy('ship-it');

  await goto(admin, leader, '#/changes/history');
  await expect(historyRow(admin, 'Add the colors table')).toContainText('running now');
  const earlier = historyRow(admin, 'worker group default');
  await earlier.getByRole('button', { name: 'Roll back to here' }).click();
  const confirm = admin.getByRole('dialog', { name: 'deploy' });
  await confirm.getByRole('button', { name: 'Deploy' }).click();
  await expect(admin).toHaveURL(/#\/status\?deploying=/);

  await goto(admin, leader, '#/changes/history');
  await expect(earlier).toContainText('running now');
  await expect(earlier).toContainText('held');
  await expect(
    admin.getByText(/The fleet is held at \w+,\s+deployed there by\s+Administrator/),
  ).toBeVisible();
  await expect(
    historyRow(admin, 'Add the colors table').getByRole('button', { name: 'Deploy this' }),
  ).toBeVisible();

  await admin.getByRole('button', { name: 'Release' }).click();
  await admin
    .getByRole('dialog', { name: 'release' })
    .getByRole('button', { name: 'Release' })
    .click();
  await expect(admin).toHaveURL(/#\/status\?deploying=/);
  await goto(admin, leader, '#/changes/history');
  await expect(historyRow(admin, 'Add the colors table')).toContainText('running now');
  await expect(admin.getByText(/The fleet is held at/)).toHaveCount(0);
});

test('History shows more commits until the first one', async ({ admin, api, leader }) => {
  for (const id of ['a', 'b', 'c', 'd']) {
    await arrangeChange(api, id, `Add table ${id}`, [table(id)]);
    await api.deploy(id);
  }
  const { commits } = await api.get('/api/main/history');
  const all = commits.map((c: { subject: string }) => c.subject);
  expect(all.length).toBeGreaterThan(4);
  // The page asks for 50 commits at a time. Two at a time make a history of several pages out of a few commits.
  await admin.route(/\/api\/main\/history\?limit=50/, (route) =>
    route.continue({ url: route.request().url().replace('limit=50', 'limit=2') }),
  );

  await goto(admin, leader, '#/changes/history');
  const shown = admin.locator('tbody td.change strong');
  const more = admin.getByRole('button', { name: 'Show more' });
  await expect(shown).toHaveText(all.slice(0, 2));

  // A change deployed between two pages leaves no gap or repeat in the list.
  await arrangeChange(api, 'meanwhile', 'Add another table', [table('meanwhile')]);
  await api.deploy('meanwhile');
  for (let listed = 4; listed < all.length + 2; listed += 2) {
    await more.click();
    await expect(shown).toHaveText(all.slice(0, listed));
  }
  await expect(more).toHaveCount(0);
  await expect(historyRow(admin, 'Add table d')).toContainText('running now');
  await expect(admin.getByRole('button', { name: 'Deploy this' })).toHaveCount(0);
});

test('main is read-only and History says which commit is deployed and how', async ({
  admin,
  api,
  leader,
}) => {
  // W8
  await arrangeChange(api, 'ship-it', 'Add the colors table', [table('colors')]);
  await api.deploy('ship-it');

  await goto(admin, leader, '#/changes/history');
  await switchBranch(admin, 'main');
  await expect(branchChip(admin)).toHaveText(/main\s*· read-only/);
  await expect(admin.getByText('Not deployed')).toHaveCount(0);

  await branchChip(admin).click();
  await expect(admin.getByText('what the fleet runs — read-only')).toBeVisible();
  await branchChip(admin).click();

  const deployed = historyRow(admin, 'Add the colors table');
  await expect(deployed).toContainText('running now');
  await expect(
    deployed.getByRole('cell', { name: 'Deployed by: Administrator', exact: true }),
  ).toBeVisible();
  await expect(historyRow(admin, 'worker group default')).not.toContainText('running now');

  await goto(admin, leader, '#/changes');
  await expect(admin.getByRole('row').filter({ hasText: /^\s*main/ })).toContainText('open here');
});

test('a save onto a branch that moved is refused, showing both versions', async ({
  admin,
  api,
  leader,
}) => {
  // W9
  await putTables(api, 'work-here', [table('colors')]);
  await goto(admin, leader, '#/build/lookups');
  await switchBranch(admin, 'work-here');
  await addTable(admin, leader, 'sizes');

  // Somebody else saves onto the same branch while this edit is on screen.
  await putTables(api, 'work-here', [table('colors'), table('shapes')]);

  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(admin.getByText('This branch moved while you were editing.')).toBeVisible();
  await expect(
    admin.getByText('Your edit was not saved and is only on this screen.'),
  ).toBeVisible();
  await expect(admin.getByText('What they committed')).toBeVisible();
  await expect(admin.locator('pre').filter({ hasText: 'shapes' })).toBeVisible();
  await expect(admin.getByRole('button', { name: /^sizes/ })).toBeVisible();
  expect(await tablesOn(api, 'work-here')).toEqual(['colors', 'shapes']);

  await admin.getByRole('button', { name: 'Put my edit on a new branch' }).click();
  await admin.getByPlaceholder('a name for the branch').fill('mine');
  await admin.keyboard.press('Enter');
  await expect.poll(() => tablesOn(api, 'mine').catch(() => [])).toEqual(['colors', 'sizes']);
});

test('the branch list shows every branch with its state, and deletes one', async ({
  admin,
  api,
  leader,
}) => {
  // W10
  await putTables(api, 'parked', [table('colors')]);
  await arrangeChange(api, 'in-review', 'Add sizes', [table('sizes')]);
  await arrangeChange(api, 'turned-down', 'Add shapes', [table('shapes')]);
  await api.post('/api/branches/turned-down/close', { reason: '' });

  await goto(admin, leader, '#/changes');
  const row = (name: string) => admin.getByRole('row').filter({ hasText: name });
  await expect(row('parked')).toContainText('Not opened for review');
  await expect(row('in-review')).toContainText('In review');
  await expect(row('turned-down')).toContainText('Closed');
  await expect(row('in-review').getByRole('link', { name: 'Add sizes' })).toBeVisible();
  await expect(row('turned-down').getByRole('link', { name: 'Add shapes' })).toBeVisible();

  await admin.getByPlaceholder('a name for new work').fill('started-here');
  await admin.getByRole('button', { name: 'Start a branch' }).click();
  await expect(row('started-here')).toBeVisible();

  await row('parked').getByRole('button', { name: 'Delete' }).click();
  const confirm = admin.getByRole('dialog', { name: 'delete branch' });
  await expect(confirm).toContainText('It carries 1 commit main does not have.');
  await confirm.getByRole('button', { name: 'Delete' }).click();
  await expect(row('parked')).toHaveCount(0);
  expect(await branchNames(api)).not.toContain('parked');
});

test("the branch list shows one owner's branches, the part of a name before its slash", async ({
  admin,
  api,
  leader,
}) => {
  for (const name of ['dana/routes', 'dana/lookups', 'lee/sources', 'fix-proto'])
    await api.post('/api/branches', { name });

  await goto(admin, leader, '#/changes');
  const owners = admin.getByRole('group', { name: 'Filter branches by owner' });
  await expect(owners).toContainText('dana2');
  await expect(owners).toContainText('no owner1');
  const row = (name: string) => admin.getByRole('row').filter({ hasText: name });
  await owners.getByRole('button', { name: /^dana/ }).click();
  await expect(row('dana/routes')).toBeVisible();
  await expect(row('dana/lookups')).toBeVisible();
  await expect(row('lee/sources')).toHaveCount(0);
  await expect(row('fix-proto')).toHaveCount(0);
  await owners.getByRole('button', { name: /^no owner/ }).click();
  await expect(row('fix-proto')).toBeVisible();
  await expect(row('dana/routes')).toHaveCount(0);
});

test('a sample the branch deleted is put back from its card on the change page', async ({
  admin,
  api,
  leader,
}) => {
  // W3
  await api.put('/api/areas/shared/samples/keep?branch=seed', {
    id: 'keep',
    name: 'keep',
    ...pasted([{ _raw: 'a line' }]),
  });
  await api.openChange('seed', 'Add a sample');
  await api.deploy('seed');
  await api.delete('/api/areas/shared/samples/keep?branch=tidy');
  await api.openChange('tidy', 'Tidy the samples');

  await goto(admin, leader, '#/changes');
  await admin.getByRole('link', { name: /Tidy the samples/ }).click();
  await expect(admin.getByText('sample · shared')).toBeVisible();
  await admin.getByRole('button', { name: 'Undo changes' }).click();
  await admin
    .getByRole('dialog', { name: 'undo changes' })
    .getByRole('button', { name: 'Undo changes' })
    .click();
  await expect(admin.getByText('No objects changed.')).toBeVisible();
  const { sample } = await api.get('/api/areas/shared/samples/keep?branch=tidy');
  expect(recordsOf(sample)).toEqual([
    { _raw: 'a line', __capture: { timestamp: expect.any(String) } },
  ]);
});

test('a deployed commit that fails its own tests is deployed, and flagged on the Issues page', async ({
  admin,
  api,
  leader,
}) => {
  // W11
  const on = '?branch=broken-orders';
  await api.put(`/api/areas/shared/pipelines/pipeline-2tj1hrww${on}`, {
    id: 'pipeline-2tj1hrww',
    name: 'Normalize orders',
    steps: [
      {
        type: 'parser',
        id: 'body',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'id', type: 'i64' }],
      },
    ],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${on}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: '{"id":2}' }]),
  });
  // Locked over a sample whose order is 2, which then becomes 1, so the test fails at every commit with the changed sample.
  await api.put(`/api/areas/shared/tests/orders-keep-id${on}`, {
    name: 'orders keep their id',
    pipeline: 'pipeline-2tj1hrww',
    sample: 'orders-sample',
    fields: ['id'],
    rows: [0],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${on}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: '{"id":1}' }]),
  });
  await api.openChange('broken-orders', 'Lock a test that fails');
  await api.deploy('broken-orders');

  await goto(admin, leader, '#/status/issues');
  const failing = admin
    .getByRole('list', { name: 'Test failing', exact: true })
    .getByRole('listitem')
    .filter({ has: admin.getByRole('link', { name: 'Normalize orders', exact: true }) });
  await expect(failing).toContainText('a test fails at the deployed commit', { timeout: 30_000 });
  await expect(failing).toContainText('"orders keep their id"');

  // The leader writes its own logs into its store about once a second.
  const began = async () => (await api.get('/api/logs?pipeline=Normalize+orders&q=began')).rows;
  await expect.poll(began).toHaveLength(1);
  // The log calls the pipeline what the pages do, so its name finds the line, and its id is a field of its own.
  await goto(admin, leader, '#/status/logs?pipeline=Normalize+orders');
  const line = admin.getByRole('row').filter({ hasText: 'an issue began' });
  await expect(line).toContainText('Normalize orders', { timeout: 30_000 });
  await line.getByRole('button', { name: /fields/ }).click();
  await expect(admin.getByText('deployFailsTests')).toBeVisible();
  await expect(line).toContainText(/pipeline_id\s*pipeline-2tj1hrww/);

  // Clicking its name asks for that pipeline. Pressing Enter asks for the name in the box.
  await line.getByRole('button', { name: 'Normalize orders' }).click();
  await expect(admin).toHaveURL(/pipelineId=pipeline-2tj1hrww/);
  await admin.getByRole('combobox', { name: 'Search the logs' }).press('Enter');
  await expect(admin).toHaveURL(/pipeline=Normalize\+orders$/);
  await expect(line).toBeVisible();
});

test('a review shows what each test checks, and a failing one says which row and field broke', async ({
  admin,
  api,
  leader,
}) => {
  // A12, W13
  const on = '?branch=checked';
  await api.put(`/api/areas/shared/pipelines/orders${on}`, {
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
    ],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${on}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: '{"id":2}' }]),
  });
  // Locked over a sample whose order is 2, which then becomes 1, so the test fails.
  await api.put(`/api/areas/shared/tests/orders-keep-id${on}`, {
    name: 'orders keep their id',
    pipeline: 'orders',
    sample: 'orders-sample',
    fields: ['id'],
    rows: [0],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${on}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: '{"id":1}' }]),
  });
  await api.openChange('checked', 'Check the order id');

  await goto(admin, leader, '#/changes/review/checked');
  const card = admin.locator('.card').filter({ hasText: 'orders keep their id' }).first();
  await expect(card.getByText('row 0: id 2')).toBeVisible();
  await admin.getByRole('tab', { name: /^Tests/ }).click();
  await expect(admin.getByText('Checks id on 1 row')).toBeVisible({ timeout: 30_000 });
  await expect(admin.getByText('Row 0 differs from what the test locks.')).toBeVisible();
  const line = admin.locator('.diff-line').filter({ hasText: 'id:' });
  await expect(line).toHaveText(/id:\s*expected\s*2,\s*got\s*1/);
});

test('a test locked again opens on its fields the rows still hold, and its rows', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=renamed';
  const parse = {
    type: 'parser',
    id: 'body',
    input: '_raw',
    kind: { type: 'json' },
    declared: [
      { name: 'id', type: 'i64' },
      { name: 'kind', type: 'str' },
    ],
  };
  await api.put(`/api/areas/shared/pipelines/orders${on}`, {
    id: 'orders',
    name: 'orders',
    steps: [parse],
  });
  await api.put(`/api/areas/shared/samples/orders-sample${on}`, {
    id: 'orders-sample',
    name: 'orders',
    ...pasted([{ _raw: '{"id":2,"kind":"new"}' }]),
  });
  await api.put(`/api/areas/shared/samples/returns-sample${on}`, {
    id: 'returns-sample',
    name: 'returns',
    ...pasted([{ _raw: '{"id":3}' }, { _raw: '{"id":4}' }]),
  });
  await api.put(`/api/areas/shared/tests/orders-keep-id${on}`, {
    name: 'orders keep their id',
    pipeline: 'orders',
    sample: 'orders-sample',
    fields: ['id', 'kind'],
    rows: [0],
  });
  // `id` becomes `order_id`, so the test's `id` is absent on every row.
  await api.put(`/api/areas/shared/pipelines/orders${on}`, {
    id: 'orders',
    name: 'orders',
    steps: [parse, { type: 'code', id: 'rename', body: 'order_id = id; id = null;' }],
  });
  await api.openChange('renamed', 'Rename the order id');

  await goto(admin, leader, '#/changes/review/renamed');
  await admin.getByRole('tab', { name: /^Tests/ }).click();
  await admin.getByRole('button', { name: 'Open', exact: true }).click({ timeout: 30_000 });
  // The editor, on the test's sample: what the test checks that the rows still hold. A renamed field is not
  // followed: the author chooses it. The test checks every row, so no chip narrows them.
  await expect(admin.getByText('The 1 field on 1 row on screen')).toBeVisible({ timeout: 30_000 });
  await expect(admin.getByText('Checked by orders keep their id')).toHaveCount(0);
  await expect(admin.getByText('Fields no longer in the rows: id')).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Choose fields' })).toHaveText(/Fields 1 of/);
  const grid = admin.getByRole('table');
  await expect(grid.getByRole('button', { name: /^kind\b/ })).toHaveCount(1);
  await expect(grid.getByRole('button', { name: /^order_id\b/ })).toHaveCount(0);
  // The menu names the test on screen. A sample chosen there shows that sample, where Lock makes a new test; the
  // test chosen again shows what it checks, and Lock locks it again.
  const menu = admin.getByRole('button', { name: 'Choose a sample' });
  await expect(menu).toHaveAccessibleName(/test orders keep their id/);
  const relock = admin.getByRole('button', { name: 'Lock this test again' });
  const choose = async (list: 'Samples' | 'Tests', name: RegExp) => {
    await menu.click();
    await admin.getByRole('listbox', { name: list }).getByRole('option', { name }).click();
  };
  await expect(admin).toHaveURL(/[?&]test=orders-keep-id\b/);
  await choose('Samples', /^returns/);
  await expect(menu).toHaveAccessibleName(/sample returns/);
  // The address follows the menu, so a reload opens on what is on screen.
  await expect(admin).not.toHaveURL(/[?&]test=/);
  await expect(admin.getByText(/on 2 rows on screen/)).toBeVisible({ timeout: 30_000 });
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeEnabled();
  await expect(relock).toHaveCount(0);
  await choose('Tests', /^orders keep their id/);
  await expect(menu).toHaveAccessibleName(/test orders keep their id/);
  await expect(admin).toHaveURL(/[?&]test=orders-keep-id\b/);
  await expect(admin.getByText('The 1 field on 1 row on screen')).toBeVisible({ timeout: 30_000 });
  await expect(relock).toBeEnabled();
  // The test's own sample, chosen, closes the test and keeps its records on screen.
  await choose('Samples', /orders\s*1 record/);
  await expect(menu).toHaveAccessibleName(/sample orders/);
  await expect(admin.getByRole('button', { name: 'Lock this as a test' })).toBeEnabled();
  await expect(admin.getByText(/on 1 row on screen/)).toBeVisible();
  await choose('Tests', /^orders keep their id/);
  await expect(relock).toBeEnabled();
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  await admin.getByRole('searchbox', { name: 'Find a field' }).fill('order_id');
  await admin.getByRole('group', { name: 'Fields' }).getByRole('checkbox').check();
  await admin.keyboard.press('Escape');
  await expect(admin.getByText('The 2 fields on 1 row on screen')).toBeVisible();
  await relock.click();
  const dialog = admin.getByRole('dialog', { name: 'Lock this test again' });
  await expect(dialog.getByRole('textbox', { name: 'Name' })).toHaveValue('orders keep their id');
  await dialog.getByRole('button', { name: 'Lock' }).click();
  await expect(dialog).toHaveCount(0);
  await expect(admin).toHaveURL(/#\/build\/pipelines\/.*[?&]test=orders-keep-id\b/);
  const { test } = await api.get(`/api/areas/shared/tests/orders-keep-id${on}`);
  expect(test.table.columns.map((c: { name: string }) => c.name).sort()).toEqual([
    'kind',
    'order_id',
  ]);
});

test('History shows who changed what, who deployed it, and when', async ({
  admin,
  api,
  leader,
}) => {
  // S4
  const rita = await addAccount(leader, api, 'rita', 'Rita Author');
  await arrangeChange(rita, 'rita-colors', 'Add the colors table', [table('colors')]);
  await api.deploy('rita-colors');

  await goto(admin, leader, '#/changes/history');
  const row = historyRow(admin, 'Add the colors table');
  await expect(row.getByRole('cell', { name: /lookup-tables/ })).toBeVisible();
  await expect(row.getByRole('cell', { name: 'Author: Rita Author', exact: true })).toBeVisible();
  await expect(
    row.getByRole('cell', { name: 'Deployed by: Administrator', exact: true }),
  ).toBeVisible();
  await expect(row.getByRole('cell', { name: /^\d+[smhd] ago$/ })).toBeVisible();
  await expect(
    historyRow(admin, 'worker group default').getByRole('cell', {
      name: 'Author: smeltr-leader',
      exact: true,
    }),
  ).toBeVisible();
});

test('a review shows a sample no test uses as any other object, and the deploy keeps it', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=scratch';
  await api.put(`/api/areas/shared/samples/tried${on}`, {
    id: 'tried',
    name: 'capture 14:20',
    ...pasted([{ _raw: 'a' }]),
  });
  await api.openChange('scratch', 'A capture');

  await goto(admin, leader, '#/changes/review/scratch');
  const card = admin.locator('.card').filter({ hasText: 'capture 14:20' });
  await expect(card.getByText('added', { exact: true })).toBeVisible();

  await api.deploy('scratch');
  const main = await api.get('/api/areas/shared/samples?branch=main');
  expect(main.samples.map((s: { name: string }) => s.name)).toEqual(['capture 14:20']);
});

test('the dock’s count of tests opens the Tests tab', async ({ admin, api, leader }) => {
  const on = '?branch=tested';
  await api.put(`/api/areas/shared/pipelines/p${on}`, {
    id: 'p',
    name: 'p',
    steps: [{ type: 'drop', id: 'none', condition: 'false' }],
  });
  await api.put(`/api/areas/shared/samples/s${on}`, {
    id: 's',
    name: 's',
    ...pasted([{ _raw: 'a' }]),
  });
  await api.put(`/api/areas/shared/tests/t${on}`, {
    name: 't',
    pipeline: 'p',
    sample: 's',
    fields: [],
    rows: [0],
  });
  await api.openChange('tested', 'A tested pipeline');

  await goto(admin, leader, '#/changes/review/tested');
  await admin.getByRole('button', { name: /of 1 test/ }).click();
  await expect(admin.getByRole('tab', { name: /^Tests/ })).toHaveAttribute('aria-selected', 'true');
});

test('a change whose tests could not be run says so beside Approve & deploy', async ({
  admin,
  api,
  leader,
}) => {
  await arrangeChange(api, 'untested', 'A new table', [table('colors')]);
  await admin.route('**/api/branches/untested/test-runs', (route) =>
    route.fulfill({
      status: 500,
      json: { ok: false, errors: [{ message: 'the leader could not read the branch' }] },
    }),
  );

  await goto(admin, leader, '#/changes/review/untested');
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeVisible();
  await admin.getByRole('button', { name: 'Tests could not be run' }).click();
  const tab = admin.getByRole('tab', { name: 'Tests', exact: true });
  await expect(tab).toHaveAttribute('aria-selected', 'true');
  await expect(admin.getByText('the leader could not read the branch')).toBeVisible();
});

test('a review and History name the first three objects a change touches, and a button shows the rest', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=five-files';
  const D = '/api/areas/default';
  await api.put(`${D}/schemas${on}`, [
    { id: 'audit', title: 'Audit', fields: [{ field: 'action', type: 'str' }] },
  ]);
  await api.put(`${D}/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`${D}/pipelines/logins${on}`, { id: 'logins', name: 'logins', steps: [] });
  await api.put(`${D}/destinations${on}`, [
    { id: 'search', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'logs' },
  ]);
  await api.put(`${D}/sources-and-routes${on}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'logins',
        deliver: [{ to: ['search'] }],
      },
    ],
  });
  await api.openChange('five-files', 'Touch five files');

  await goto(admin, leader, '#/changes/review/five-files');
  const header = admin.locator('.meta').filter({ hasText: 'touches' });
  const more = header.getByRole('button', { name: '2 more', exact: true });
  await expect(more).toBeVisible();
  await expect(header).not.toContainText('schemas');
  await more.click();
  await expect(more).toHaveCount(0);
  await expect(header).toContainText('schemas');

  await api.deploy('five-files');
  await goto(admin, leader, '#/changes/history');
  const files = historyRow(admin, 'Touch five files').locator('.change');
  const rest = files.getByRole('button', { name: '2 more', exact: true });
  await expect(files).not.toContainText('schemas');
  await rest.click();
  await expect(rest).toHaveCount(0);
  await expect(files).toContainText('schemas');
});

/** Long enough for a page's loads to answer after a move, to show none of them throws. */
const SETTLED_MS = 2_000;

test('a session that ends on a branch sends the person to sign in, and nothing on the page throws', async ({
  admin,
  api,
  leader,
}) => {
  await putTables(api, 'mine', [table('colors')]);
  await goto(admin, leader, '#/build/lookups');
  await switchBranch(admin, 'mine');
  await expect(admin.getByText('1 save, not open for review yet')).toBeVisible();
  const threw: string[] = [];
  admin.on('pageerror', (e) => threw.push(e.message));

  await admin.context().clearCookies();
  await admin.evaluate(() => (location.hash = '#/admin'));
  await expect(admin.getByRole('heading', { name: 'Sign in to smeltr' })).toBeVisible();
  await admin.waitForTimeout(SETTLED_MS);
  expect(threw).toEqual([]);
});

test('the branch menu opens on a search that narrows the branches', async ({
  admin,
  leader,
  api,
}) => {
  for (const name of ['fix-dns-lon', 'fix-vpn-lon']) await api.post('/api/branches', { name });
  await goto(admin, leader, '#/build/lookups');
  await admin.getByRole('button', { name: /^Branch: / }).click();
  await expect(admin.getByRole('button', { name: /^fix-dns-lon/ })).toBeVisible();
  // The search has focus as the menu opens.
  await admin.keyboard.type('lon vpn');
  await expect(admin.getByRole('button', { name: /^fix-dns-lon/ })).toHaveCount(0);
  await admin.getByRole('button', { name: /^fix-vpn-lon/ }).click();
  await expect(branchChip(admin)).toHaveAccessibleName('Branch: fix-vpn-lon');
});

test('a session that ends before the branch list opens sends the person to sign in, and nothing on the page throws', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/build/lookups');
  const threw: string[] = [];
  admin.on('pageerror', (e) => threw.push(e.message));

  // The session ends as the list is asked for, so no other read notices it first.
  await admin.route('**/api/branches', async (route) => {
    await admin.context().clearCookies();
    await route.continue({ headers: { ...route.request().headers(), cookie: '' } });
  });
  await admin.getByRole('button', { name: /^Branch: / }).click();
  await expect(admin.getByRole('heading', { name: 'Sign in to smeltr' })).toBeVisible();
  await admin.waitForTimeout(SETTLED_MS);
  expect(threw).toEqual([]);
});

/** Refuses every read of the branch list, as a leader whose config repo is broken does. */
async function refuseBranchList(page: Page) {
  await page.route('**/api/branches', (r) =>
    r.fulfill({
      status: 500,
      json: { ok: false, errors: [{ message: 'the config repo could not be read' }] },
    }),
  );
}

test('a branch chosen while the branch list is refused saves nothing, and the save can be tried again', async ({
  admin,
  api,
  leader,
}) => {
  await switchBranch(admin, 'main');
  await addTable(admin, leader, 'colors');
  const read = admin.waitForResponse('**/api/branches');
  await branchChip(admin).click();
  await read;
  await admin.keyboard.press('Escape');
  await refuseBranchList(admin);
  const save = admin.getByRole('button', { name: 'Save', exact: true });
  await save.click();
  const prompt = admin.getByRole('dialog', { name: 'branch required' });
  await prompt.getByRole('button', { name: 'Edit on this branch' }).click();
  await expect(prompt).toBeHidden();
  await expect(admin.getByText('the config repo could not be read')).toBeVisible();
  expect(await branchNames(api)).toEqual([]);

  await admin.unroute('**/api/branches');
  await save.click();
  await prompt.getByRole('button', { name: 'Edit on this branch' }).click();
  await expect(branchChip(admin)).toHaveAccessibleName('Branch: admin/lookups');
  await expect.poll(() => tablesOn(api, 'admin/lookups')).toEqual(['colors']);

  // The menu last read the list before the branch was in it.
  await refuseBranchList(admin);
  await branchChip(admin).click();
  await expect(admin.getByRole('button', { name: 'admin/lookups', exact: true })).toBeVisible();
});

test('a refused branch list says why once, on every page that reads it', async ({
  admin,
  api,
  leader,
}) => {
  await putTables(api, 'ship-it', [table('colors')]);
  await api.openChange('ship-it', 'Add the colors table');
  await switchBranch(admin, 'ship-it');
  const review = admin.getByRole('group', { name: 'this branch' });
  await expect(review).toBeVisible();
  const listed = admin.getByRole('button', { name: /^ship-it .* ahead/ });
  await branchChip(admin).click();
  await expect(listed).toBeVisible();
  await admin.keyboard.press('Escape');
  await expect(listed).toBeHidden();

  const threw: string[] = [];
  admin.on('pageerror', (e) => threw.push(e.message));
  await refuseBranchList(admin);
  const saysWhyOnce = async () => {
    const alerts = admin.locator('.error-bar').getByRole('alert');
    await expect(alerts).toHaveCount(1);
    await expect(alerts).toContainText('the config repo could not be read');
  };

  await goto(admin, leader, '#/changes');
  await saysWhyOnce();
  await expect(admin.getByText('Loading…')).toBeHidden();

  await goto(admin, leader, '#/changes/review/ship-it');
  await saysWhyOnce();
  await expect(admin.getByText('Loading…')).toBeHidden();

  // The review bar and the branch menu keep what they last read.
  await expect(review).toBeVisible();
  await branchChip(admin).click();
  await expect(listed).toBeVisible();
  await saysWhyOnce();

  // Opened before any list was read, the menu says nothing about what is saved on the branch.
  await admin.reload();
  await branchChip(admin).click();
  await saysWhyOnce();
  await expect(admin.getByRole('button', { name: 'ship-it', exact: true })).toBeVisible();
  expect(threw).toEqual([]);

  // Once a list without the branch is read, the menu says that nothing is saved on it.
  await admin.unroute('**/api/branches');
  await api.call('DELETE', '/api/branches/ship-it');
  await admin.keyboard.press('Escape');
  await branchChip(admin).click();
  await expect(
    admin.getByRole('button', { name: /^ship-it nothing saved on it yet/ }),
  ).toBeVisible();
});
