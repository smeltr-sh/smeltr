// The docs panel (`gui-frontend/src/DocsPanel.svelte`): what a person reads, finds and follows in it, on a page and
// from a dialog, over the docs the leader ships with.
import { test, expect, goto } from '../fleet';
import { source } from '../moves/certificates';
import { drag } from '../moves/docs';
import { pick } from '../pick';
import type { Page } from '@playwright/test';

const HOST_KEY = 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAID3o82ivVxzYDbjz/HQTXSvCvoEb7fBpGzXPVbqK+q63';

function panel(page: Page) {
  return page.getByRole('complementary', { name: 'Docs' });
}

function title(page: Page, name: string) {
  return panel(page).getByRole('heading', { level: 2, name, exact: true }).first();
}

test('the docs of a page open beside it and stay open on the next', async ({ admin, leader }) => {
  await goto(admin, leader, '#/admin/secrets');
  const button = admin.getByRole('button', { name: 'Docs', exact: true });
  await button.click();
  await expect(title(admin, 'Secrets & credentials')).toBeVisible();

  await admin.getByRole('link', { name: 'Accounts', exact: true }).first().click();
  await expect(admin.getByRole('heading', { name: 'Accounts', exact: true })).toBeVisible();
  await expect(title(admin, 'Secrets & credentials')).toBeVisible();

  await button.click();
  await expect(title(admin, 'Accounts and access')).toBeVisible();
  await panel(admin).getByRole('button', { name: 'Back' }).click();
  await expect(title(admin, 'Secrets & credentials')).toBeVisible();
  await panel(admin).getByRole('button', { name: 'Close the docs' }).click();
  await expect(panel(admin)).toHaveCount(0);
});

test('the docs of a tab open at its section', async ({ admin, leader }) => {
  await goto(admin, leader, '#/admin/accounts/oidc');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  await expect(admin.locator('#docs-oidc')).toBeInViewport();
  await expect(title(admin, 'Accounts and access')).not.toBeInViewport();
});

test('a docs link opens at the startup setting it names', async ({ admin, leader }) => {
  await goto(admin, leader, '#/admin/certificates');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  await panel(admin).getByRole('link', { name: 'worker.leader.url', exact: true }).click();
  await expect(title(admin, 'Startup configuration reference')).toBeAttached();
  await expect(admin.locator('[id="docs-worker.leader.url"]')).toBeInViewport();
  await expect(title(admin, 'Startup configuration reference')).not.toBeInViewport();
});

test('a search opens the section it matched, and the contents any page', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin/secrets');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  const search = panel(admin).getByRole('searchbox', { name: 'Search the docs' });
  await search.fill('roll back');
  await expect(panel(admin).locator('mark').first()).toBeVisible();
  await panel(admin).locator('a[href$="/docs/review#rollback"]').click();
  await expect(admin.locator('#docs-rollback')).toBeInViewport();
  await expect(search).toHaveValue('');

  const first = panel(admin).locator('.hit').first();
  await search.fill('settings');
  await expect(first).toBeVisible();
  await expect(first).not.toContainText('API reference');
  await search.fill('API settings');
  await expect(first).toContainText('API reference');
  await expect(first.locator('.entry').first()).toContainText('/api/settings/');
  const hits = panel(admin).locator('.hit');
  await expect(hits).toHaveCount(10);
  await panel(admin).getByRole('button', { name: 'Show more' }).click();
  await expect(hits).toHaveCount(20);
  await search.fill('settings');
  await expect(first).toBeInViewport();
  await expect(hits).toHaveCount(10);
  await search.fill('!!!');
  await expect(panel(admin).getByText('No results. Try different words')).toBeVisible();
  await search.press('Escape');
  await expect(search).toHaveValue('');

  await panel(admin).getByRole('button', { name: 'Contents' }).click();
  await expect(panel(admin).locator('[aria-current=page]')).toHaveText('Review & deploy');
  await expect(panel(admin).getByRole('link', { name: 'Overview' }).first()).toBeVisible();
  await panel(admin).getByText('Operations', { exact: true }).click();
  await panel(admin).getByRole('link', { name: 'Troubleshooting' }).click();
  await expect(title(admin, 'Troubleshooting')).toBeVisible();

  await search.fill('Operate Smeltr');
  await panel(admin)
    .getByRole('link', { name: /Operate Smeltr/ })
    .first()
    .click();
  await expect(admin.locator('#docs-manual')).toBeInViewport();
});

test("a new source's docs open beside its dialog, which keeps its draft", async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /Add source/ }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: /^Pull, all workers/ }).click();
  await dialog.getByRole('button', { name: 'Kafka', exact: true }).click();
  const id = dialog.getByRole('textbox', { name: /^id/ });
  await id.fill('orders');
  await dialog.getByRole('link', { name: 'Docs', exact: true }).click();
  await expect(title(admin, 'Kafka')).toBeVisible();

  const form = (await dialog.boundingBox())!;
  const docs = (await panel(admin).boundingBox())!;
  expect(form.x + form.width).toBeLessThanOrEqual(docs.x);

  // Escape closes the docs and not the dialog, wherever in the docs the person was last.
  const lastAt = [
    async () => {},
    () => panel(admin).locator('section p').first().click(),
    async () => {
      await panel(admin).getByRole('button', { name: 'Contents' }).click();
      await panel(admin).getByRole('link', { name: 'Overview' }).first().click();
      await expect(title(admin, 'Smeltr documentation')).toBeVisible();
    },
    () => panel(admin).getByRole('link', { name: 'Open on smeltr.sh' }).focus(),
    async () => {
      const search = panel(admin).getByRole('searchbox', { name: 'Search the docs' });
      await search.fill('settings');
      const more = panel(admin).getByRole('button', { name: 'Show more' });
      await expect(more).toBeVisible();
      while (await more.isVisible()) await more.click();
      await admin.keyboard.press('Escape');
      await expect(search).toHaveValue('');
    },
  ];
  for (const go of lastAt) {
    if (!(await panel(admin).isVisible()))
      await dialog.getByRole('link', { name: 'Docs', exact: true }).click();
    await expect(title(admin, 'Kafka')).toBeVisible();
    await go();
    await admin.keyboard.press('Escape');
    await expect(panel(admin)).toHaveCount(0);
    await expect(id).toHaveValue('orders');
  }
});

test('Show more leaves the dialogs beside the docs as they are', async ({ admin, leader }) => {
  await goto(admin, leader, '#/build/destinations');
  await admin.getByRole('button', { name: '+ Add destination' }).click();
  const dialog = admin.getByRole('dialog').first();
  await dialog.getByRole('button', { name: 'SFTP', exact: true }).click();
  await dialog.getByRole('textbox', { name: /^id/ }).fill('drop-box');
  await dialog.getByRole('textbox', { name: /^host(?! key)/ }).fill('sftp.example.com');
  await dialog.getByRole('textbox', { name: /^username/ }).fill('ingest');
  await dialog.getByRole('textbox', { name: /^host key/ }).fill(HOST_KEY);
  await dialog.getByRole('textbox', { name: /^directory/ }).fill('/upload');
  await dialog.getByRole('link', { name: 'Docs', exact: true }).click();
  await pick(dialog.getByRole('combobox', { name: 'password source' }), {
    label: '+ New secret\u2026',
  });
  const secret = admin.getByRole('dialog', { name: 'new secret' });
  await secret.getByRole('textbox', { name: /^Name\b/ }).fill('drop-password');

  await panel(admin).getByRole('searchbox', { name: 'Search the docs' }).fill('settings');
  await panel(admin).getByRole('button', { name: 'Show more' }).click();
  await expect(panel(admin).locator('.hit')).toHaveCount(20);
  await expect(secret.getByRole('textbox', { name: /^Name\b/ })).toHaveValue('drop-password');
  await expect(dialog.getByRole('heading', { name: 'new SFTP destination' })).toBeVisible();
});

test('the docs drag wider and narrower within limits, and keep their width', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin/secrets');
  const open = admin.getByRole('button', { name: 'Docs', exact: true });
  await open.click();
  const edge = panel(admin).getByRole('separator', { name: 'Resize the docs panel' });
  const width = async () => Math.round((await panel(admin).boundingBox())!.width);
  const window = admin.viewportSize()!.width;
  const untouched = await width();
  await edge.hover();
  await admin.mouse.move(400, 300);
  expect(await width()).toBe(untouched);

  // Selects the page's text, because the browser may drag selected text instead of the panel's edge.
  await admin.keyboard.press('ControlOrMeta+a');
  await drag(admin, edge, 0, 300);
  expect(await width()).toBe(window * 0.6);
  await drag(admin, edge, window - 10, 300);
  expect(await width()).toBe(320);
  await drag(admin, edge, window - 700, 300);
  expect(await width()).toBe(700);
  // The page makes room.
  const page = (await admin.locator('main').boundingBox())!;
  expect(page.x + page.width).toBeLessThanOrEqual(window - 700);

  await admin.reload();
  await open.click();
  expect(await width()).toBe(700);

  // A dialog draws the panel afresh, at that width, and leaves the dialog as much room.
  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /Add source/ }).click();
  const dialog = admin.getByRole('dialog');
  await expect(dialog).toBeVisible();
  expect(await width()).toBe(700);
  await drag(admin, edge, window - 500, 300);
  expect(await width()).toBe(500);
  const form = (await dialog.boundingBox())!;
  expect(form.x + form.width).toBeLessThanOrEqual(window - 500);

  await dialog.getByRole('button', { name: 'Cancel' }).click();
  await expect(dialog).toHaveCount(0);
  expect(await width()).toBe(500);

  await admin.setViewportSize({ width: 800, height: 900 });
  await expect(edge).toBeHidden();
  expect(await width()).toBe(800);
});

test("a step's docs open from its header", async ({ admin, api, leader }) => {
  await api.put('/api/areas/shared/pipelines/orders?branch=work', {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'code', id: 'code-1', filter: 'true', disabled: false, body: 'x = 1;' }],
  });
  await goto(admin, leader, '#/build/pipelines/orders');
  await admin.locator('#step-code-1').hover();
  await admin.locator('#step-code-1').getByRole('link', { name: 'Docs', exact: true }).click();
  await expect(title(admin, 'Code step')).toBeVisible();
});

test('a docs link in the text of a page opens its section', async ({ admin, leader }) => {
  // The page shows this link while no certificate is chosen, on a leader that runs a worker of its own.
  await admin.route('**/api/settings/tls', async (route) => {
    const response = await route.fetch();
    await route.fulfill({
      response,
      json: { ...(await response.json()), entry: null, workerName: '127.0.0.1' },
    });
  });
  await goto(admin, leader, '#/admin/system/certificates');
  await source(admin.getByRole('main'), 'Uploaded').click();
  await admin.getByRole('link', { name: 'Names a certificate must cover' }).click();
  await expect(admin.locator('#docs-names')).toBeInViewport();
});

test("Read more under a setting's help opens its entry, beside the form", async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/build/routes');
  await admin.getByRole('button', { name: /Add source/ }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'About Pull, all workers' }).click();
  await dialog.getByRole('link', { name: 'Read more' }).filter({ visible: true }).click();
  await expect(title(admin, 'Sources')).toBeVisible();

  await dialog.getByRole('button', { name: /^Pull, all workers/ }).click();
  await dialog.getByRole('button', { name: 'Kafka', exact: true }).click();
  await dialog.getByRole('button', { name: 'About topics' }).click();
  await dialog.getByRole('link', { name: 'Read more' }).click();
  await expect(dialog.getByRole('link', { name: 'Read more' })).toBeHidden();
  await expect(admin.locator('[id="docs-setting:topics"]')).toBeInViewport();
  await expect(title(admin, 'Kafka')).not.toBeInViewport();
  await admin.keyboard.press('Escape');
  await expect(panel(admin)).toHaveCount(0);
  await expect(dialog).toBeVisible();
});

test("Read more under a page's help opens the page's docs", async ({ admin, leader }) => {
  await goto(admin, leader, '#/admin/secrets');
  await admin.getByRole('button', { name: 'About Secrets' }).click();
  await admin.getByRole('link', { name: 'Read more' }).click();
  await expect(title(admin, 'Secrets & credentials')).toBeInViewport();
});

test("Read more on the map and on AI agents opens each one's docs", async ({ admin, leader }) => {
  await goto(admin, leader, '#/map');
  await admin.getByRole('button', { name: 'About Map', exact: true }).click();
  await admin.getByRole('link', { name: 'Read more' }).click();
  await expect(title(admin, 'Map')).toBeInViewport();

  await goto(admin, leader, '#/admin/system/agents');
  await admin.getByRole('button', { name: 'About AI agents', exact: true }).click();
  await admin.getByRole('link', { name: 'Read more' }).click();
  await expect(admin.locator('#docs-turn-on')).toBeInViewport();
});

test("a step's help and its functions open their docs", async ({ admin, api, leader }) => {
  await api.put('/api/areas/shared/pipelines/orders?branch=work', {
    id: 'orders',
    name: 'orders',
    steps: [{ type: 'drop', id: 'drop-1', disabled: false, condition: 'false' }],
  });
  await goto(admin, leader, '#/build/pipelines/orders');
  const step = admin.locator('#step-drop-1');
  await step.getByRole('button', { name: 'Drop drop where false' }).click();
  await step.getByRole('button', { name: 'About drop when this is true' }).click();
  await step.getByRole('link', { name: 'Read more' }).click();
  await expect(admin.locator('[id="docs-setting:condition"]')).toBeInViewport();

  const condition = step.getByRole('textbox', { name: 'drop when this is true' });
  await condition.fill('isNul');
  const option = step.getByRole('option', { name: /isNull/ });
  await option.getByRole('link', { name: 'Docs' }).click();
  await expect(admin.locator('#docs-isNull')).toBeInViewport();
  await expect(condition).toHaveValue('isNul');
});

test("a parser's help opens the entry under its format", async ({ admin, api, leader }) => {
  await api.put('/api/areas/shared/pipelines/orders?branch=work', {
    id: 'orders',
    name: 'orders',
    steps: [
      {
        type: 'parser',
        id: 'parser-1',
        disabled: false,
        input: '_raw',
        into: '$',
        filter: 'true',
        kind: { type: 'keyValue', pairSep: ' ', kvSep: '=', rebuild: true },
        declared: [{ name: 'user', type: 'str' }],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/orders');
  const step = admin.locator('#step-parser-1');
  await step.getByRole('button', { name: /^Parser/ }).click();
  await step.getByRole('button', { name: 'About rebuild the line' }).click();
  await step.getByRole('link', { name: 'Read more' }).filter({ visible: true }).click();
  const entries = admin.locator('[id="docs-setting:rebuild"]');
  await expect(entries).toHaveCount(2);
  await expect(entries.last()).toBeInViewport();
  await expect(entries.first()).not.toBeInViewport();
});

test('a table beside the widest docs can be scrolled or folded to its last column', async ({
  admin,
  api,
  leader,
}) => {
  const ids = ['windows_domain_controllers_security', 'zeek_dns'];
  await api.put(
    '/api/areas/shared/schemas?branch=work',
    ids.map((id) => ({ id, fields: [{ field: 'user', type: 'str' }] })),
  );
  for (const id of ids)
    await api.put(`/api/areas/shared/pipelines/${id}?branch=work`, {
      id,
      name: id,
      steps: [],
      produces: [id],
    });
  await admin.setViewportSize({ width: 1100, height: 900 });
  await goto(admin, leader, '#/status/logs');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  await drag(admin, admin.getByRole('separator', { name: 'Resize the docs panel' }), 0, 300);
  for (const [hash, text] of [
    ['#/status/logs', 'leader'],
    ['#/admin/accounts', 'Manage'],
    ['#/admin/accounts/roles', 'Manage'],
    ['#/build/schemas', 'pipeline windows_domain_controllers_security'],
  ]) {
    await goto(admin, leader, hash);
    const last = admin
      .locator('table.readings td:last-child')
      .locator('a, button', { hasText: text });
    const box = (await last.first().boundingBox())!;
    const docs = (await admin.getByRole('complementary', { name: 'Docs' }).boundingBox())!;
    expect(box.x + box.width, hash).toBeLessThanOrEqual(docs.x);
    await last.first().click();
  }

  // A folded table leaves out the rows that a search does.
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('searchbox', { name: 'Search schemas' }).fill('zeek');
  await expect(admin.getByRole('button', { name: 'zeek_dns fields' })).toBeVisible();
  await expect(admin.getByRole('button', { name: /^windows.* fields$/ })).toBeHidden();
});

test('a table that does not fold scrolls to its last column beside the widest docs', async ({
  admin,
  api,
  leader,
}) => {
  await api.put('/api/areas/shared/lookups?branch=work', [
    { id: 'stores', type: 'inline', headers: ['store', 'region'], rows: [['a', 'west']] },
  ]);
  await api.put('/api/areas/shared/pipelines/store-regions?branch=work', {
    id: 'store-regions',
    name: 'store-regions',
    steps: [
      {
        type: 'lookup',
        id: 'west-region',
        input: 'store',
        table: 'stores',
        matchKind: 'exact',
        multiplicity: 'first',
        keyColumn: 'store',
        into: 'region',
        outputs: ['region'],
      },
    ],
  });
  await admin.setViewportSize({ width: 1100, height: 900 });
  await goto(admin, leader, '#/admin/system/logging');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  await drag(admin, admin.getByRole('separator', { name: 'Resize the docs panel' }), 0, 300);

  await admin.getByLabel('class or service').selectOption('class:api');
  await admin.getByRole('button', { name: 'Add', exact: true }).click({ timeout: 5_000 });
  await expect(admin.getByLabel('level for api')).toBeVisible();

  await goto(admin, leader, '#/build/lookups');
  await admin.getByRole('tab', { name: 'Used by' }).click();
  const last = admin.getByRole('columnheader', { name: 'reads → writes' });
  await last.getByRole('button').click({ timeout: 5_000 });
  await expect(last).toHaveAttribute('aria-sort', 'ascending');
});
