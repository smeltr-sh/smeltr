// The docs panel (`gui-frontend/src/DocsPanel.svelte`): what a person reads, finds and follows in it, on a page and
// from a dialog, over the docs the leader ships with.
import { test, expect, goto } from '../fleet';
import { source } from '../moves/certificates';
import { FakeModel, MODEL_KEY } from '../model';
import { drag } from '../moves/docs';
import type { Page } from '@playwright/test';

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

test('a search opens the section it matched, and the contents any page', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin/secrets');
  await admin.getByRole('button', { name: 'Docs', exact: true }).click();
  const search = panel(admin).getByRole('searchbox', { name: 'Search the docs' });
  await search.fill('roll back');
  await expect(panel(admin).locator('mark').first()).toBeVisible();
  await panel(admin)
    .getByRole('link', { name: /Roll back/ })
    .first()
    .click();
  await expect(admin.locator('#docs-rollback')).toBeInViewport();
  await expect(search).toHaveValue('');

  await search.fill('qqqq');
  await expect(panel(admin).getByText('No results. Try a different word')).toBeVisible();
  await search.fill('qqqq kafka');
  await expect(panel(admin).getByText('No single section contains all')).toBeVisible();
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

  await admin.setViewportSize({ width: 800, height: 900 });
  await expect(edge).toBeHidden();
  expect(await width()).toBe(800);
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
});

test('the agent panel drags taller within limits, and keeps its height', async ({
  admin,
  api,
  leader,
}) => {
  const model = await FakeModel.start();
  try {
    await api.put('/api/settings/agent', {
      enabled: true,
      provider: 'anthropic',
      endpoint: model.base,
      model: 'claude-opus-5-5',
      apiKey: MODEL_KEY,
    });
  } finally {
    await model.stop();
  }
  await goto(admin, leader, '#/admin/secrets');
  await admin.reload();
  await admin.getByRole('button', { name: 'Agent panel', exact: true }).click();
  const agent = admin.getByRole('complementary', { name: 'Agent' });
  const edge = agent.getByRole('separator', { name: 'Resize the agent panel' });
  const height = async () => Math.round((await agent.boundingBox())!.height);
  const window = admin.viewportSize()!.height;
  await drag(admin, edge, 700, 0);
  expect(await height()).toBe(window * 0.8);
  await drag(admin, edge, 700, window / 2);
  expect(await height()).toBe(window / 2);
  await admin.reload();
  await expect(agent).toBeVisible();
  expect(await height()).toBe(window / 2);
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
