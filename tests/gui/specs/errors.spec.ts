// What a person sees when the leader refuses or fails: the error bar under the nav, a link from it to the step or
// field that holds an error, and the popup a failed deploy opens first (`docs/gui-design.md`, "Errors").
import { test, expect, goto, signInThroughGui, ADMIN_PASSWORD } from '../fleet';
import type { Page } from '@playwright/test';
import { openRowMenu } from '../moves/admin';
import { openSettings, pill, pillDests } from '../moves/routes';
import { pick } from '../pick';

/** The error bar, which shows what every call refused or failed. */
function errorBar(page: Page) {
  return page.locator('.error-bar');
}

test('a refused call stays in the error bar until the same call succeeds', async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/lookups?branch=parked', [
    { id: 'colors', type: 'inline', headers: ['key', 'value'], rows: [['red', '1']] },
  ]);

  await goto(admin, leader, '#/changes');
  const name = admin.getByPlaceholder('a name for new work');
  await name.fill('parked');
  await admin.getByRole('button', { name: 'Start a branch' }).click();
  await expect(errorBar(admin)).toContainText('branch "parked" is already there');

  // Scrolled away, the bar is still at the top of the window.
  await admin.mouse.wheel(0, 2000);
  await expect(errorBar(admin)).toBeInViewport();

  await name.fill('started-here');
  await admin.getByRole('button', { name: 'Start a branch' }).click();
  await expect(admin.getByRole('row').filter({ hasText: 'started-here' })).toBeVisible();
  await expect(errorBar(admin)).toBeHidden();
});

test('a save that broke a step links from the error bar to it', async ({ admin, api, leader }) => {
  await api.put('/api/areas/shared/pipelines/orders?branch=work', {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [{ id: 'in', type: 'logs' }],
    routes: [{ id: 'r', source: 'in', pipeline: 'orders', deliver: [] }],
  });

  await goto(admin, leader, '#/build/pipelines/orders');
  await admin.getByRole('button', { name: /line\(s\) of code/ }).click();
  await admin.locator('textarea').last().fill('x = ipVersion();');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  const link = errorBar(admin).getByRole('link', { name: /line\(s\) of code/ });
  await expect(link).toBeVisible();
  await expect(admin.getByRole('dialog')).toHaveCount(0);
  await admin.mouse.wheel(0, 2000);
  await link.click();
  await expect(admin.locator('#step-code-1')).toBeInViewport();
});

test('a failed deploy opens a popup, which stays in the error bar once dismissed', async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/lookups?branch=ship-it', [
    { id: 'colors', type: 'inline', headers: ['key', 'value'], rows: [['red', '1']] },
  ]);
  await api.openChange('ship-it', 'Add the colors table');
  await admin.route('**/api/branches/ship-it/deploy', (r) =>
    r.fulfill({
      status: 500,
      json: {
        ok: false,
        errors: [
          {
            pipeline: null,
            step: null,
            function: null,
            assignmentIndex: null,
            item: null,
            field: null,
            rule: null,
            message: 'the store could not be written',
          },
        ],
      },
    }),
  );

  await goto(admin, leader, '#/changes/review/ship-it');
  await admin.getByRole('button', { name: 'Approve & deploy' }).click();
  await admin
    .getByRole('dialog', { name: 'approve & deploy' })
    .getByRole('button', { name: 'Approve & deploy', exact: true })
    .click();

  const popup = admin.getByRole('dialog', { name: 'not deployed' });
  await expect(popup).toContainText('the store could not be written');
  await popup.getByRole('button', { name: 'Close' }).click();
  await expect(popup).toBeHidden();
  await expect(errorBar(admin)).toContainText('the store could not be written');
});

test('a route a save broke is marked on its condition, which the error bar opens its card to', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=work';
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${on}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${on}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    routes: [
      { id: 'r1', source: 'm1', condition: 'true', pipeline: 'p', deliver: [{ to: ['es-a'] }] },
    ],
  });

  await goto(admin, leader, '#/build/routes');
  const head = admin.getByRole('button', { name: /^m1/ }).first();
  await head.click();
  const card = admin.locator('.collapsible', { has: head });
  const condition = admin.getByRole('textbox', { name: 'takes rows where', exact: true });
  await condition.fill('ipVersion()');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  await expect(condition).toHaveAttribute('aria-invalid', 'true');
  await expect(card.locator(':scope > .head')).toContainText('1 error');
  const link = errorBar(admin).getByRole('link', { name: /m1 → p/ });
  await expect(link).toContainText('ipVersion');

  // Closed, the card opens to the field the link names, in a window short enough that the field opens low.
  await admin.setViewportSize({ width: 1280, height: 480 });
  await head.click();
  await expect(condition).toBeHidden();
  await link.click();
  await expect(condition).toBeFocused();
  // The save landed, so no save bar is open to cover it.
  await expect(condition).toBeInViewport();

  await condition.fill('true');
  await expect(condition).toHaveAttribute('aria-invalid', 'false');
  await expect(card.locator(':scope > .head')).not.toContainText('error');
});

test('a parse error underlines only the text the parser stopped at', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=work';
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${on}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    routes: [{ id: 'r1', source: 'm1', condition: 'true', pipeline: 'p', deliver: [] }],
  });

  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const condition = admin.getByRole('textbox', { name: 'takes rows where', exact: true });
  await condition.fill('name == "up" && value >) ');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  await expect(condition).toHaveAttribute('aria-invalid', 'true');
  await expect(admin.locator('.box.cond .squiggle')).toHaveText([')']);
});

test('a refused delivery condition keeps its mark on its own rule as the rules change', async ({
  admin,
  api,
  leader,
}) => {
  const on = '?branch=work';
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`/api/areas/shared/pipelines/p${on}`, { id: 'p', name: 'p', steps: [] });
  await api.put(`/api/areas/shared/destinations${on}`, [
    { id: 'es-a', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'a' },
    { id: 'es-b', type: 'elasticsearch', url: 'http://127.0.0.1:9', defaultIndex: 'b' },
  ]);
  await api.put(`/api/areas/shared/sources-and-routes${on}`, {
    routes: [
      {
        id: 'r1',
        source: 'm1',
        condition: null,
        pipeline: 'p',
        deliver: [{ when: 'true', to: ['es-a'] }, { to: ['es-b'] }],
      },
    ],
  });

  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /^m1/ }).first().click();
  const card = admin.locator('.flow[data-source="m1"]');
  const when = card.getByRole('textbox', { name: 'sends rows where', exact: true });
  await card.getByRole('button', { name: 'add a condition' }).last().click();
  await admin.keyboard.type('ipVersion()');
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect(when.last()).toHaveAttribute('aria-invalid', 'true');

  // es-a moves past it, and its rule comes first.
  await pill(card, 'es-a').getByRole('button', { name: 'more' }).click();
  await admin
    .locator('.menu')
    .getByRole('button', { name: /move right/ })
    .click();
  await expect.poll(() => pillDests(card)).toEqual(['es-b', 'es-a']);
  await expect(when.first()).toHaveValue('ipVersion()');
  await expect(when.first()).toHaveAttribute('aria-invalid', 'true');
  await expect(when.last()).toHaveAttribute('aria-invalid', 'false');
});

test('a refused receiver setting is counted on the fold that holds it, folded or not', async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [{ id: 'hook', type: 'httpReceiver', port: 8088, tokens: { ci: 'HOOK_TOKEN' } }],
  });
  await goto(admin, leader, '#/build/sources');
  await openSettings(admin, 'hook');
  const advanced = admin.getByRole('button', { name: /^Advanced\b/ });
  await advanced.click();
  const encoding = admin.getByRole('textbox', { name: 'encoding', exact: true });
  await encoding.fill('klingon');
  await advanced.click();
  const limits = admin.getByRole('button', { name: /^Limits\b/ });
  await limits.click();
  // The form refuses a per-sender limit above the total as it is typed and keeps it out of the source, so the test
  // puts one there by lowering the total after it.
  const most = admin.getByRole('spinbutton', { name: 'max connections', exact: true });
  await most.fill('100');
  await admin
    .getByRole('spinbutton', { name: 'max connections per sender', exact: true })
    .fill('50');
  await most.fill('10');
  await limits.click();
  await admin.getByRole('button', { name: 'Save', exact: true }).click();

  await expect(admin.locator('.advanced').getByText(/declares encoding "klingon"/)).toBeVisible();
  await expect(advanced).toContainText('1 error');
  await expect(limits).toContainText('1 error');
  await expect(admin.getByRole('button', { name: /^TLS\b/ })).not.toContainText('error');

  // Folded again, the fold still shows its error count.
  await advanced.click();
  await expect(encoding).toBeHidden();
  await expect(advanced).toContainText('1 error');

  await advanced.click();
  await encoding.fill('utf-8');
  await expect(advanced).not.toContainText('error');
});

test('a number field marked wrong holds back Save and Add until it is fixed', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`/api/areas/shared/destinations?branch=work`, [
    { id: 'archive', type: 's3', bucket: 'archive-bucket', stallAfterSecs: 60 },
  ]);
  await goto(admin, leader, '#/build/destinations');
  await admin.getByRole('button', { name: /^archive\b/ }).click();
  const stall = admin.getByRole('spinbutton', { name: /^stall after/ });
  const save = admin.getByRole('button', { name: 'Save', exact: true });
  // Save shows once the destination holds a change.
  await stall.fill('90');
  await stall.fill('5000');
  await expect(save).toBeDisabled();
  await expect(save).toHaveAttribute('data-why', 'Fill in or correct the fields first.');
  await stall.fill('120');
  await expect(save).toBeEnabled();

  // Closed, the field keeps what it showed: Save sends it, and the leader's refusal opens the fold onto it.
  await stall.fill('5000');
  const fold = admin.getByRole('button', { name: /^Endpoint and delivery/i });
  await fold.click();
  await expect(stall).toBeHidden();
  await save.click();
  await expect(stall).toHaveValue('5000');
  await expect(stall).toBeFocused();

  await goto(admin, leader, '#/build/sources');
  await admin.getByRole('button', { name: '+ Add source' }).click();
  await admin.getByRole('button', { name: /^Push, all workers/ }).click();
  await admin.getByRole('button', { name: 'Syslog receiver', exact: true }).click();
  const form = admin.getByRole('dialog', { name: /new Syslog receiver source/ });
  await form.getByRole('textbox', { name: /^id/ }).fill('syslog-in');
  const add = form.getByRole('button', { name: 'Add', exact: true });
  const port = form.getByRole('spinbutton', { name: /^port\b/ });
  await port.fill('70000');
  await expect(add).toBeDisabled();
  await port.fill('5514');
  await expect(add).toBeEnabled();
});

test('a move the leader cannot preview says why in place of its rows', async ({
  admin,
  api,
  leader,
}) => {
  await api.post('/api/worker-groups?branch=work', { id: 'west', name: 'west', hue: null });
  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [{ id: 'orders', type: 'logs' }],
  });
  // The first preview is refused; the next never gets an answer.
  let previews = 0;
  await admin.route('**/api/areas/shared/preview/moves*', (r) =>
    previews++ === 0
      ? r.fulfill({
          status: 409,
          json: {
            ok: false,
            errors: [{ message: 'the branch moved on since this page read it' }],
          },
        })
      : r.abort(),
  );

  await goto(admin, leader, '#/build/sources');
  await openRowMenu(admin, 'More actions for orders');
  await admin.getByRole('button', { name: 'Move to…' }).click();
  const dialog = admin.getByRole('dialog', { name: 'move source orders' });
  await expect(dialog.locator('.exception')).toHaveText(
    'the branch moved on since this page read it',
  );
  await expect(dialog.getByText('Loading…')).toBeHidden();
  await expect(dialog.getByRole('button', { name: 'Move', exact: true })).toBeDisabled();

  await pick(dialog.getByRole('combobox', { name: 'move to' }), 'west');
  await expect(dialog).not.toContainText('the branch moved on');
  await expect(dialog.locator('.exception')).toHaveCount(1);
  await expect(dialog.getByText('Loading…')).toBeHidden();
});

/** Long enough for a poll that waits as it should to read once, and one that does not to read many times. */
const POLL_WATCHED_MS = 3_000;

test('a page whose readings are refused asks again no sooner than a fresh one would', async ({
  admin,
  leader,
}) => {
  // A name git refuses, so every read on it is refused.
  await admin.evaluate(() => localStorage.setItem('smeltr-branch', 'Hello world'));
  let reads = 0;
  admin.on('request', (r) => {
    if (r.url().includes('/api/map/measurements')) reads++;
  });
  await goto(admin, leader, '#/build/sources');
  await admin.reload();
  await expect.poll(() => reads).toBeGreaterThan(0);
  await admin.waitForTimeout(POLL_WATCHED_MS);
  expect(reads).toBeLessThanOrEqual(2);
});

test('a failed request no page caught is in the error bar once, and throws nothing on the page', async ({
  admin,
  leader,
}) => {
  const threw: string[] = [];
  admin.on('pageerror', (e) => threw.push(e.message));
  await admin.route('**/api/worker-groups*', (r) =>
    r.fulfill({ status: 500, json: { error: 'the store could not be read' } }),
  );

  await goto(admin, leader, '#/build/lookups');
  await expect(errorBar(admin).getByRole('alert')).toHaveCount(1);
  await expect(errorBar(admin)).toContainText('the store could not be read');
  await expect(admin.getByText('Loading…')).toBeHidden();
  expect(threw).toEqual([]);
});

test('an error in a page that nothing caught is in the error bar, and still thrown on the page', async ({
  admin,
  leader,
}) => {
  const threw: string[] = [];
  admin.on('pageerror', (e) => threw.push(e.message));
  // An answer that is JSON but holds no list, which the page fails to read.
  await admin.route('**/api/worker-groups*', (r) => r.fulfill({ json: null }));

  await goto(admin, leader, '#/build/lookups');
  await expect(errorBar(admin).getByRole('alert')).toHaveCount(1);
  await expect(errorBar(admin)).toContainText('Cannot read properties of null');
  await expect(admin.getByText('Loading…')).toBeHidden();
  // The frame around the page and the page itself each read the groups.
  await expect.poll(() => threw).toHaveLength(2);
});

test('an error in the reload after a group is renamed is in the error bar', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin/groups');
  await openRowMenu(admin, 'More actions for default');
  await admin.getByRole('button', { name: 'Rename', exact: true }).click();
  await admin.getByLabel('Name', { exact: true }).fill('Default fleet');
  // An answer that is JSON but holds no codes, which the page fails to read.
  await admin.route('**/api/enrollment-codes', (r) => r.fulfill({ json: null }));
  await admin.getByRole('button', { name: 'Save name' }).click();

  // The form the save's own error shows in has closed.
  await expect(admin.getByRole('button', { name: 'Save name' })).toBeHidden();
  await expect(errorBar(admin)).toContainText('Cannot read properties of null');
});

test('a sign-out the leader does not answer signs out, and leaves no error behind', async ({
  admin,
  leader,
}) => {
  await admin.route('**/api/auth/session', (r) =>
    r.request().method() === 'DELETE' ? r.abort() : r.fallback(),
  );
  await admin.getByRole('button', { name: /^signed in as / }).click();
  await admin.getByRole('button', { name: 'Sign out' }).click();
  await expect(admin.getByRole('heading', { name: 'Sign in to smeltr' })).toBeVisible();

  await signInThroughGui(admin, leader.username, ADMIN_PASSWORD);
  await expect(admin.getByRole('button', { name: /^signed in as / })).toBeVisible();
  await expect(errorBar(admin)).toBeHidden();
});

test('a test run the leader refuses says why on the Tests page', async ({ admin, leader }) => {
  await admin.route('**/api/areas/shared/test-runs*', (r) =>
    r.fulfill({
      status: 404,
      json: { ok: false, errors: [{ message: 'there is no branch work' }] },
    }),
  );

  await goto(admin, leader, '#/build/tests');
  await expect(admin.getByText('there is no branch work')).toBeVisible();
});

for (const [page, read, empty] of [
  ['#/build/tests', '**/api/areas/shared/tests?*', 'No tests locked yet'],
  ['#/admin/enrollment', '**/api/enrollment-codes', 'There are no enrollment codes to show.'],
])
  test(`a list the leader refuses is not shown as empty on ${page}`, async ({ admin, leader }) => {
    await admin.route(read, (r) =>
      r.fulfill({
        status: 500,
        json: { ok: false, errors: [{ message: 'the store could not be read' }] },
      }),
    );

    await goto(admin, leader, page);
    await expect(errorBar(admin)).toContainText('the store could not be read');
    await expect(admin.getByText('Loading…')).toBeHidden();
    await expect(admin.getByText(empty)).toBeHidden();
  });

test('workers stay listed when the enrollment codes are refused', async ({
  admin,
  api,
  fleet,
  leader,
}) => {
  await fleet.startWorker(leader, api, 'default', 'w-stays');
  await expect.poll(async () => (await api.get('/api/workers')).workers).toHaveLength(1);
  await admin.route('**/api/enrollment-codes', (r) =>
    r.fulfill({
      status: 500,
      json: { ok: false, errors: [{ message: 'the store could not be read' }] },
    }),
  );

  await goto(admin, leader, '#/admin');
  await expect(errorBar(admin)).toContainText('the store could not be read');
  await expect(admin.getByRole('row').filter({ hasText: 'w-stays' })).toBeVisible();
});

test("a change's Tests tab says why its tests could not be listed", async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/lookups?branch=work', [
    { id: 'colors', type: 'inline', headers: ['key', 'value'], rows: [['red', '1']] },
  ]);
  await api.openChange('work', 'Add the colors table');
  await admin.route('**/api/branches/work/tests', (r) =>
    r.fulfill({
      status: 500,
      json: { ok: false, errors: [{ message: 'the store could not be read' }] },
    }),
  );

  await goto(admin, leader, '#/changes/review/work');
  await admin.getByRole('tab', { name: /^Tests/ }).click();
  await expect(admin.locator('.card-body')).toContainText('the store could not be read');
});
