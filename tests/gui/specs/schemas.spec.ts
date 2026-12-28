// Schemas: a bundle's schemas opened and searched by field, added from the release of ECS or OCSF the leader carries,
// from an OpenTelemetry signal's records, from a standard's file (ECS, OCSF, a CSV of fields, JSON Schema) or by an importer pipeline, a pipeline's Produces, and what review finds
// where rows do not fit.
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { pasted } from '../samples';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

import type { Page } from '@playwright/test';
import { test, expect, goto, type Api, type Leader } from '../fleet';
import { saveAndWait } from '../moves/save';
import { pick } from '../pick';

const ON = '?branch=work';
const SHARED = '/api/areas/shared';

/** A sign-in, as a bundle declares it: an id, a time in epoch milliseconds and a user are required, and where it
 * came from recommended. */
const LOGIN = {
  id: 'login',
  title: 'Login',
  fields: [
    { field: 'activity_id', type: 'i64', requirement: 'required' },
    {
      field: 'time',
      type: 'i64',
      requirement: 'required',
      description: 'Milliseconds since the epoch.',
    },
    { field: 'user', type: '{...}', requirement: 'required' },
    { field: 'user.name', type: 'str' },
    { field: 'user.manager', type: 'variant' },
    { field: 'src_endpoint', type: '{...}', requirement: 'recommended' },
    { field: 'src_endpoint.ip', type: 'str' },
    { field: 'src_endpoint.port', type: 'i64' },
  ],
};

const AUDIT = { id: 'audit', title: 'Audit', fields: [{ field: 'action', type: 'str' }] };

/** `shared/` declaring `login` and `audit`. */
async function declare(api: Api) {
  await api.put(`${SHARED}/schemas${ON}`, [LOGIN, AUDIT]);
}

test('a schema opens to its fields, and the search narrows them', async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await expect(admin.getByRole('heading', { name: 'Schemas' })).toBeVisible();
  await admin.getByRole('button', { name: 'login fields' }).click();
  await expect(admin.getByText('Edit it with Edit JSON.')).toBeVisible();
  await expect(admin.getByRole('combobox', { name: 'Requirement of time' })).toHaveValue(
    'required',
  );
  await expect(
    admin.getByRole('cell', { name: 'Milliseconds since the epoch.', exact: true }),
  ).toBeVisible();
  await expect(admin.getByRole('cell', { name: 'user.manager', exact: true })).toBeVisible();
  await admin.getByRole('searchbox', { name: 'Search schemas' }).fill('src_endpoint');
  await expect(admin.getByRole('cell', { name: 'user.manager', exact: true })).toBeHidden();
  await expect(admin.getByRole('cell', { name: 'src_endpoint.port', exact: true })).toBeVisible();
  await expect(admin.getByText('3 fields of 8 hold “src_endpoint”.')).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-fields.png' });
});

test('a long schema shows its first 100 fields until Show all, which a search keeps', async ({
  admin,
  leader,
  api,
}) => {
  const fields = Array.from({ length: 150 }, (_, i) => ({
    field: `${i < 120 ? 'alpha' : 'beta'}.f${i}`,
    type: 'str',
  }));
  await api.put(`${SHARED}/schemas${ON}`, [{ id: 'long', fields }]);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'long fields' }).click();
  const rows = admin.locator('table.fields tbody tr');
  const search = admin.getByRole('searchbox', { name: 'Search schemas' });
  await expect(rows).toHaveCount(100);
  await expect(admin.getByText('Showing 100 of 150 fields', { exact: true })).toBeVisible();
  await search.fill('beta');
  await expect(rows).toHaveCount(30);
  await expect(admin.getByText('30 fields of 150 hold “beta”.')).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Show all' })).toBeHidden();
  await search.fill('alpha');
  await expect(rows).toHaveCount(100);
  await expect(
    admin.getByText('Showing 100 of the 120 fields that hold “alpha”', { exact: true }),
  ).toBeVisible();
  await admin.getByRole('button', { name: 'Show all' }).click();
  await expect(rows).toHaveCount(120);
  await expect(admin.getByText('120 fields of 150 hold “alpha”.')).toBeVisible();
  await search.fill('');
  await expect(rows).toHaveCount(150);
  await expect(admin.getByRole('button', { name: 'Show all' })).toBeHidden();
});

test('a schema exports as JSON Schema and as an Elasticsearch mapping', async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'login fields' }).click();
  const exported = async (button: string) => {
    const download = admin.waitForEvent('download');
    await admin.getByRole('button', { name: button }).click();
    const file = await download;
    return {
      name: file.suggestedFilename(),
      body: JSON.parse(await readFile(await file.path(), 'utf8')),
    };
  };
  const schema = await exported('Export JSON Schema');
  expect(schema.name).toBe('login.schema.json');
  expect(schema.body.required).toEqual(['activity_id', 'time', 'user']);
  const mapping = await exported('Export Elasticsearch mapping');
  expect(mapping.name).toBe('login.mapping.json');
  expect(mapping.body.mappings.properties.src_endpoint).toEqual({
    properties: {
      ip: { type: 'keyword', ignore_above: 1024 },
      port: { type: 'long' },
    },
  });
});

test('a search finds a schema by a field it holds', async ({ admin, leader, api }) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('searchbox', { name: 'Search schemas' }).fill('src_endpoint.port');
  await expect(admin.getByRole('cell').filter({ hasText: 'src_endpoint.port' })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'audit fields' })).toBeHidden();
  await admin.getByRole('searchbox', { name: 'Search schemas' }).fill('no-field-is-called-this');
  await expect(admin.getByText(/No schema or field matches/)).toBeVisible();
  await admin.getByRole('button', { name: 'Clear the search' }).click();
  await expect(admin.getByRole('searchbox', { name: 'Search schemas' })).toHaveValue('');
  await expect(admin.getByRole('button', { name: 'audit fields' })).toBeVisible();
  await admin.getByRole('searchbox', { name: 'Search schemas' }).fill('src_endpoint.port');
  await admin.getByRole('searchbox', { name: 'Search schemas' }).press('Escape');
  await expect(admin.getByRole('searchbox', { name: 'Search schemas' })).toHaveValue('');
});

test('the Elasticsearch view chooses the type a field maps to, saved with the schema', async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'login fields' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  await admin.getByRole('button', { name: 'About Elasticsearch' }).click();
  await expect(admin.getByText(/Each field is indexed as this Elasticsearch type/)).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-elasticsearch-help.png' });
  await admin.keyboard.press('Escape');
  const ip = admin.getByRole('combobox', { name: 'Elasticsearch type of src_endpoint.ip' });
  await expect(ip).toHaveValue('keyword');
  await expect(ip.getByRole('option')).toHaveCount(8);
  await expect(
    admin
      .getByRole('combobox', { name: 'Elasticsearch type of user.manager' })
      .getByRole('option', {
        name: 'dynamic',
        exact: true,
      }),
  ).toBeAttached();
  await ip.selectOption('ip');
  await admin.screenshot({ path: 'results/schemas-elasticsearch.png' });

  await saveAndWait(admin);
  const saved = await api.get(`${SHARED}${ON}`);
  /** `src_endpoint.ip` of `login`, as the leader keeps it. */
  type Kept = { schemas: { id: string; fields: { field: string; elasticsearch?: object }[] }[] };
  const kept = (config: Kept) =>
    config.schemas.find((s) => s.id === 'login')!.fields.find((f) => f.field === 'src_endpoint.ip');
  expect(kept(saved.config)?.elasticsearch).toEqual({ type: 'ip' });

  await admin
    .getByRole('combobox', { name: 'Elasticsearch type of src_endpoint.ip' })
    .selectOption('keyword');
  await saveAndWait(admin);
  const cleared = await api.get(`${SHARED}${ON}`);
  expect(kept(cleared.config)).toEqual({ field: 'src_endpoint.ip', type: 'str' });
});

test('an integer indexed as a date counts milliseconds or seconds, as its choice says', async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'login fields' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  const time = admin.getByRole('combobox', { name: 'Elasticsearch type of time' });
  await expect(time.getByRole('option', { name: 'date (milliseconds)' })).toBeAttached();
  await time.selectOption({ label: 'date (seconds)' });
  await expect(admin.getByText('more setting')).toBeHidden();
  /** `time` of `login`, as the leader keeps it after a save. */
  const saved = async () => {
    await saveAndWait(admin);
    const { config } = await api.get(`${SHARED}${ON}`);
    return config.schemas
      .find((s: { id: string }) => s.id === 'login')
      .fields.find((f: { field: string }) => f.field === 'time');
  };
  expect((await saved()).elasticsearch).toEqual({
    type: 'date',
    format: 'epoch_second||strict_date_optional_time',
  });
  await expect(time).toHaveValue('date in seconds');
  await time.selectOption({ label: 'date (milliseconds)' });
  expect((await saved()).elasticsearch).toEqual({ type: 'date' });
  // Its other settings stay when only the unit changes.
  await api.put(`${SHARED}/schemas${ON}`, [
    {
      ...LOGIN,
      fields: LOGIN.fields.map((f) =>
        f.field === 'time' ? { ...f, elasticsearch: { type: 'date', ignore_malformed: true } } : f,
      ),
    },
    AUDIT,
  ]);
  await admin.reload();
  await admin.getByRole('button', { name: 'login fields' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  await time.selectOption({ label: 'date (seconds)' });
  expect((await saved()).elasticsearch).toEqual({
    type: 'date',
    ignore_malformed: true,
    format: 'epoch_second||strict_date_optional_time',
  });
  // A date in a format of its own says it, and keeps it until another is chosen.
  await api.put(`${SHARED}/schemas${ON}`, [
    {
      ...LOGIN,
      fields: LOGIN.fields.map((f) =>
        f.field === 'user.name'
          ? { ...f, elasticsearch: { type: 'date', format: 'yyyy-MM-dd HH:mm:ss' } }
          : f,
      ),
    },
    AUDIT,
  ]);
  await admin.reload();
  await admin.getByRole('button', { name: 'login fields' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  const name = admin.getByRole('combobox', { name: 'Elasticsearch type of user.name' });
  await expect(name.locator('option:checked')).toHaveText('date (yyyy-MM-dd HH:mm:ss)');
  await expect(admin.getByText('more setting')).toBeHidden();
  await name.selectOption({ label: 'date' });
  const user = async () => {
    await saveAndWait(admin);
    const { config } = await api.get(`${SHARED}${ON}`);
    return config.schemas
      .find((s: { id: string }) => s.id === 'login')
      .fields.find((f: { field: string }) => f.field === 'user.name');
  };
  expect((await user()).elasticsearch).toEqual({ type: 'date' });
  // A string's date is the text it holds, so it has no unit.
  await expect(
    admin
      .getByRole('combobox', { name: 'Elasticsearch type of src_endpoint.ip' })
      .getByRole('option', { name: 'date', exact: true }),
  ).toBeAttached();
});

test("a field's requirement is chosen on the Schemas page, and shared/'s schemas only show it", async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'login fields' }).click();
  await expect(
    admin.getByText('Choose each field’s requirement here, or edit it with Edit JSON.'),
  ).toBeVisible();
  const requirement = (field: string) =>
    admin.getByRole('combobox', { name: `Requirement of ${field}`, exact: true });
  await expect(requirement('time')).toHaveValue('required');
  await expect(requirement('src_endpoint')).toHaveValue('recommended');
  await expect(requirement('user.name')).toHaveValue('optional');
  await requirement('user.name').selectOption('recommended');
  await requirement('src_endpoint').selectOption('optional');
  await admin.screenshot({ path: 'results/schemas-requirement.png' });

  await saveAndWait(admin);
  const fields: { field: string; requirement?: string }[] = (
    await api.get(`${SHARED}${ON}`)
  ).config.schemas.find((s: { id: string }) => s.id === 'login').fields;
  const kept = (field: string) => fields.find((f) => f.field === field);
  expect(kept('user.name')?.requirement).toBe('recommended');
  expect(kept('src_endpoint'), 'an optional field says nothing').toEqual({
    field: 'src_endpoint',
    type: '{...}',
  });

  await admin.getByRole('button', { name: 'Shared configuration', exact: true }).click();
  await admin.getByRole('button', { name: /^default/ }).click();
  await expect(admin.getByTitle('from shared/')).toHaveCount(2);
  // The band over shared/'s schemas is uppercase, like the table's column heads.
  await expect(admin.getByRole('cell', { name: /^from shared\/ —/ })).toHaveCSS(
    'text-transform',
    'uppercase',
  );
  await admin.getByRole('button', { name: '▸ login' }).click();
  await expect(admin.getByRole('combobox', { name: /^Requirement of / })).toHaveCount(0);
  await expect(admin.getByRole('link', { name: 'Edit in shared/', exact: true })).toBeVisible();
  await expect(admin.getByRole('cell', { name: '° recommended', exact: true })).toHaveCount(1);
  await admin.screenshot({ path: 'results/schemas-requirement-shared.png' });
});

test("a field's own Elasticsearch settings show beside its type, and shared/'s schemas only show it", async ({
  admin,
  leader,
  api,
}) => {
  const name = {
    field: 'user.name',
    type: 'str',
    elasticsearch: { type: 'keyword', ignore_above: 1024 },
  };
  await api.put(`${SHARED}/schemas${ON}`, [
    {
      ...LOGIN,
      fields: [
        ...LOGIN.fields.map((f) => (f.field === 'user.name' ? name : f)),
        { field: 'tags', type: 'array<variant>' },
      ],
    },
  ]);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: 'login fields' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  await expect(
    admin.getByRole('combobox', { name: 'Elasticsearch type of user.name' }),
  ).toHaveValue('keyword');
  await expect(admin.getByText('+ 1 more setting: ignore_above')).toBeVisible();
  // An array's elements map as Elasticsearch finds them, as a variant does.
  await expect(
    admin
      .getByRole('combobox', { name: 'Elasticsearch type of tags' })
      .getByRole('option', { name: 'dynamic', exact: true }),
  ).toBeAttached();
  await admin.screenshot({ path: 'results/schemas-elasticsearch-settings.png' });

  await admin.getByRole('button', { name: 'Shared configuration', exact: true }).click();
  await admin.getByRole('button', { name: /^default/ }).click();
  await admin.getByRole('button', { name: '▸ login' }).click();
  await admin.getByRole('button', { name: 'Elasticsearch', exact: true }).click();
  await expect(admin.getByRole('combobox')).toHaveCount(0);
  await expect(
    admin.getByRole('cell', { name: 'keyword + 1 more setting: ignore_above', exact: true }),
  ).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-elasticsearch-shared.png' });
});

test("a JSON Schema added on the Schemas page is saved as the bundle's own", async ({
  admin,
  leader,
  api,
}) => {
  const schema = {
    $schema: 'https://json-schema.org/draft/2020-12/schema',
    title: 'Orders',
    type: 'object',
    required: ['id'],
    properties: { id: { type: 'integer' }, total: { type: 'number' } },
  };
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'JSON Schema', exact: true }).click();
  await expect(dialog.getByRole('heading', { name: /new schema from JSON Schema$/ })).toBeVisible();
  await dialog.getByLabel('id', { exact: true }).fill('orders');
  await dialog.getByRole('textbox', { name: 'JSON Schema' }).fill(JSON.stringify(schema));
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await expect(admin.getByRole('combobox', { name: 'Requirement of id' })).toHaveValue('required');

  await saveAndWait(admin);
  const saved = await api.get(`${SHARED}${ON}`);
  expect(saved.config.schemas).toEqual([
    {
      id: 'orders',
      title: 'Orders',
      fields: [
        { field: 'id', type: 'i64', requirement: 'required' },
        { field: 'total', type: 'f64' },
      ],
    },
  ]);
});

test("a pipeline's Produces is saved with it, and the editor says what its rows lack", async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await api.put(`${SHARED}/pipelines/logins${ON}`, { id: 'logins', name: 'logins', steps: [] });
  await goto(admin, leader, '#/build/pipelines/logins');
  const produces = admin.locator('.produces');
  await pick(produces.getByRole('combobox', { name: 'Add a schema it produces' }), 'login');
  await expect(produces.getByRole('link', { name: 'login' })).toBeVisible();
  await expect(produces.getByRole('status')).toHaveText('1 schema finding', { timeout: 15_000 });
  await expect(
    admin.getByText('Login requires activity_id, time and user; the rows lack them.'),
  ).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-produces.png' });

  await saveAndWait(admin);
  const saved = await api.get(`${SHARED}/pipelines/logins${ON}`);
  expect(saved.pipeline.produces).toEqual(['login']);
});

/** Access-log lines, which a new pipeline is proposed a Grok parser for. */
const ACCESS_LOG = [
  '203.0.113.7 - - [14/Nov/2026:21:02:11 -0500] "GET /index.html HTTP/1.1" 200 5120 "-" "Mozilla/5.0"',
  '203.0.113.9 - - [14/Nov/2026:21:02:14 -0500] "GET /missing HTTP/1.1" 404 312 "-" "curl/8.4.0"',
];

/** A new pipeline for a route from `web`, opened at `hash`, on pasted access-log lines in place of a capture. */
async function makePipeline(admin: Page, leader: Leader, api: Api, hash: string) {
  await api.put(`${SHARED}/sources-and-routes${ON}`, {
    sources: [
      {
        id: 'web',
        type: 'socketReceiver',
        framing: 'syslog',
        port: 6514,
        allowFrom: ['10.0.0.0/8'],
      },
    ],
  });
  await goto(admin, leader, hash);
  // The dialog grows when its targets arrive, which would move Cancel from under the click.
  await expect(admin.getByRole('dialog').getByLabel('Capture target')).toBeVisible();
  await admin.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click();
  await admin.getByRole('button', { name: 'Choose a sample' }).click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const form = admin.getByRole('dialog');
  await form.getByRole('button', { name: 'Paste' }).click();
  await form.getByLabel(/^Records/).fill(ACCESS_LOG.join('\n') + '\n');
  await form.getByRole('button', { name: 'Use these records' }).click();
  await expect(form).toHaveCount(0);
  await expect(admin.getByText('2 of 2 records read as combined access log')).toBeVisible({
    timeout: 30_000,
  });
}

test("a new route's pipeline makes the schema it produces from Produces, which saves it to the bundle", async ({
  admin,
  leader,
  api,
}) => {
  await makePipeline(admin, leader, api, '#/build/pipelines/new?source=web');
  const produces = admin.locator('.produces');
  await shoot(admin, 'schema-pick-none');
  await produces.getByRole('button', { name: 'Add a schema it produces' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'ECS', exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill('ecs');
  await shoot(admin, 'schema-pick-new');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden({ timeout: 30_000 });
  await expect(produces.getByRole('link', { name: 'ecs' })).toBeVisible();
  // Saved at once, so the preview reads the pipeline against it.
  const bundle = (await api.get(`${SHARED}${ON}`)).config;
  expect(bundle.schemas.map((s: { id: string }) => s.id)).toEqual(['ecs']);
  await expect(produces.getByRole('status')).toContainText('schema finding', { timeout: 15_000 });
  // A field typed before the schema keeps its type, and its warning writes the schema's.
  const warning = admin.locator('.step-errors');
  await expect(warning.getByText(/status_code is str, but ecs has it as i64/)).toBeVisible();
  await shoot(admin, 'schema-pick-made');
  await warning.getByRole('button', { name: 'Write http.response.status_code as i64' }).click();
  await expect(admin.getByText('http.response.status_code: i64')).toBeVisible({ timeout: 15_000 });
});

// A proposed CSV column is typed from the sample, unless a schema the pipeline produces types it otherwise.
test("a new pipeline's CSV columns take a produced schema's types over the sample's", async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`${SHARED}/schemas${ON}`, [
    { id: 'tally', fields: [{ field: 'code', type: 'str' }] },
  ]);
  await api.put(`${SHARED}/sources-and-routes${ON}`, {
    sources: [
      {
        id: 'web',
        type: 'socketReceiver',
        framing: 'syslog',
        port: 6514,
        allowFrom: ['10.0.0.0/8'],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/new?source=web');
  // The dialog grows when its targets arrive, which would move Cancel from under the click.
  await expect(admin.getByRole('dialog').getByLabel('Capture target')).toBeVisible();
  await admin.getByRole('dialog').getByRole('button', { name: 'Cancel' }).click();
  const produces = admin.locator('.produces');
  await pick(produces.getByRole('combobox', { name: 'Add a schema it produces' }), 'tally');
  await expect(produces.getByRole('link', { name: 'tally' })).toBeVisible();
  await admin.getByRole('button', { name: 'Choose a sample' }).click();
  await admin.getByRole('button', { name: 'Add sample' }).click();
  const form = admin.getByRole('dialog');
  await form.getByRole('button', { name: 'Paste' }).click();
  await form.getByLabel(/^Records/).fill('code,count\n200,3\n404,1\n');
  await form.getByRole('button', { name: 'Use these records' }).click();
  await expect(form).toHaveCount(0);
  await admin.locator('button.expander[data-parser="csv"]').click();
  const shown = (name: string) =>
    admin.getByRole('combobox', { name: `${name} type` }).locator('option:checked');
  await expect(shown('code')).toHaveText('str', { timeout: 15_000 });
  await expect(shown('count')).toHaveText('i64');
});

/** The ECS importer: one row per field of ECS's `generated/csv/fields.csv` (Elastic Common Schema, Apache 2.0). The
 * header row is dropped, and so is each `.text` multi-field: the field above it indexed as text, not a key of its own.
 * Each other row's column 4 is the field, 5 its ECS type, 7 whether it is an array, 9 its
 * description. Its quoted cells hold line ends, so a row is cut where the next starts, with its version.
 * `tests/gui/fixtures/ecs-fields-excerpt.csv` is that file's first rows, one whose example spans lines, and a field
 * with its multi-field. */
const ECS_LINE_BREAKER = String.raw`([\r\n]+)\d+\.\d+\.\d+`;
const ECS_IMPORTER = {
  id: 'ecs-importer',
  name: 'ECS importer',
  steps: [
    {
      type: 'drop',
      id: 'not-fields',
      condition: '_raw.startsWith("ECS_Version,") || _raw.includes(".text,match_only_text,")',
    },
    {
      type: 'code',
      id: 'row',
      body: [
        'Object.assign($, csv(_raw, [null, null, null, "field", "ecs", null, "normalization", null, "description"]))',
        'type = ecs == "date" ? "datetime"',
        '  : ecs == "long" ? "i64"',
        '  : ecs == "float" || ecs == "scaled_float" || ecs == "double" ? "f64"',
        '  : ecs == "boolean" ? "bool"',
        '  : ecs == "object" || ecs == "geo_point" ? "{...}"',
        '  : ecs == "nested" ? "array<{...}>"',
        '  : ecs == "flattened" ? "variant"',
        '  : "str";',
        'if (normalization == "array") { type = "array<" + type + ">"; }',
        'requirement = field == "@timestamp" ? "required" : "optional";',
        'if (ecs == "wildcard" || ecs == "text" || ecs == "match_only_text" || ecs == "ip" || ecs == "constant_keyword"',
        '    || ecs == "float" || ecs == "geo_point" || ecs == "nested" || ecs == "flattened") {',
        '  elasticsearch = {type: ecs};',
        '}',
        'delete(_raw, ecs, normalization);',
      ].join('\n'),
    },
  ],
};

test('a schema is imported by a pipeline of the bundle run over an uploaded file', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`${SHARED}/pipelines/ecs-importer${ON}`, ECS_IMPORTER);
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'Import', exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill('ecs');
  await dialog.getByRole('combobox', { name: 'Importer' }).selectOption('ecs-importer');
  await dialog
    .getByLabel(/^File/)
    .setInputFiles(fileURLToPath(new URL('../fixtures/ecs-fields-excerpt.csv', import.meta.url)));
  await dialog.getByRole('textbox', { name: 'line breaker' }).fill(ECS_LINE_BREAKER);
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await expect(admin.getByRole('combobox', { name: 'Requirement of @timestamp' })).toHaveValue(
    'required',
  );
  await expect(
    admin.getByRole('cell', {
      name: 'Unique number allocated to the autonomous system.',
      exact: true,
    }),
  ).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-imported.png' });

  await saveAndWait(admin);
  const saved = await api.get(`${SHARED}${ON}`);
  const fields = saved.config.schemas[0].fields;
  expect(saved.config.schemas[0].id).toBe('ecs');
  expect(fields).toHaveLength(14);
  expect(fields[0]).toEqual({
    field: '@timestamp',
    type: 'datetime',
    requirement: 'required',
    description: 'Date/time when the event originated.',
  });
  expect(fields.find((f: { field: string }) => f.field === 'tags').type).toBe('array<str>');
  expect(fields.find((f: { field: string }) => f.field === 'labels').type).toBe('{...}');
  expect(fields.find((f: { field: string }) => f.field === 'client.as.number').type).toBe('i64');
  expect(fields.map((f: { field: string }) => f.field)).not.toContain(
    'client.as.organization.name.text',
  );
  expect(fields.find((f: { field: string }) => f.field === 'gen_ai.input.messages').type).toBe(
    'variant',
  );
  expect(fields.find((f: { field: string }) => f.field === 'message').elasticsearch).toEqual({
    type: 'match_only_text',
  });
  expect(
    fields.find((f: { field: string }) => f.field === 'gen_ai.input.messages').elasticsearch,
  ).toEqual({
    type: 'flattened',
  });
  expect(
    fields.find((f: { field: string }) => f.field === 'agent.id').elasticsearch,
  ).toBeUndefined();
});

/** On `branch`, in group `default`: a pipeline producing `login` that writes nothing, routed from a metrics source
 * to a destination. */
async function arrangeMisfit(api: Api, branch: string) {
  const on = `?branch=${branch}`;
  const DEFAULT = '/api/areas/default';
  await api.put(`${DEFAULT}/schemas${on}`, [LOGIN, AUDIT]);
  await api.put(`${DEFAULT}/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`${DEFAULT}/pipelines/logins${on}`, {
    id: 'logins',
    name: 'logins',
    steps: [],
    produces: ['login'],
  });
  await api.put(`${DEFAULT}/destinations${on}`, [
    {
      id: 'search',
      type: 'elasticsearch',
      url: 'http://127.0.0.1:9',
      defaultIndex: 'logs',
    },
  ]);
  await api.put(`${DEFAULT}/sources-and-routes${on}`, {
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
}

/** A fixture's path, for an upload. */
const fixture = (path: string) => fileURLToPath(new URL(path, import.meta.url));

/** Opens Add schema at `tile`, names the schema `id` and uploads `file`. Answers the dialog. */
async function addFrom(admin: Page, leader: Leader, tile: string, id: string, file: string) {
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: tile, exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill(id);
  if (tile === 'ECS' || tile === 'OCSF') {
    await dialog.getByRole('button', { name: 'Upload a file', exact: true }).click();
  }
  await dialog.getByLabel(/^File/).setInputFiles(file);
  return dialog;
}

/** Opens Add schema at `tile` and names the schema `id`, read from the newest release the leader carries. Answers
 * the dialog. */
async function addBuiltIn(admin: Page, leader: Leader, tile: 'ECS' | 'OCSF', id?: string) {
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: tile, exact: true }).click();
  if (id) await dialog.getByLabel('id', { exact: true }).fill(id);
  await expect(
    dialog
      .getByRole('button', { name: new RegExp(`^${tile} \\d+\\.\\d+\\.\\d+, built in$`) })
      .first(),
  ).toHaveAttribute('aria-pressed', 'true');
  await expect(dialog.getByLabel(/^File/)).toHaveCount(0);
  return dialog;
}

test('ECS and an OCSF class come in from the releases the leader carries', async ({
  admin,
  leader,
  api,
}) => {
  let dialog = await addBuiltIn(admin, leader, 'ECS', 'ecs');
  await expect(
    dialog.getByRole('link', { name: /^github\.com\/elastic\/ecs\/tree\/v/ }),
  ).toBeVisible();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  let field = await saved(admin, api, 'ecs');
  expect(field('@timestamp')).toMatchObject({ type: 'datetime', requirement: 'required' });
  expect(field('source.ip')?.elasticsearch).toEqual({ type: 'ip' });
  expect(field('source.ip')?.requirement, 'a core field').toBe('recommended');

  // The id follows the class, by its name; the class is listed by its caption, under its category.
  dialog = await addBuiltIn(admin, leader, 'OCSF');
  const klass = dialog.getByRole('combobox', { name: 'Class' });
  await expect(klass).toHaveValue('authentication');
  await expect(dialog.getByLabel('id', { exact: true })).toHaveValue('authentication-1');
  await expect(
    klass.locator('optgroup[label="Identity & Access Management"] option', {
      hasText: 'Authentication',
    }),
  ).toHaveAttribute('value', 'authentication');
  await klass.selectOption({ label: 'Process Activity' });
  await expect(dialog.getByLabel('id', { exact: true })).toHaveValue('process_activity-1');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  field = await saved(admin, api, 'process_activity-1');
  expect(field('process')).toMatchObject({ type: '{...}', requirement: 'required' });
  expect(field('process.pid')?.type).toBe('i64');

  // An older release, for a destination that reads only up to it: its class keeps, and the schema is read from it.
  dialog = await addBuiltIn(admin, leader, 'OCSF', 'auth-13');
  await dialog.getByRole('button', { name: 'OCSF 1.3.0, built in', exact: true }).click();
  await expect(
    dialog.getByRole('link', { name: 'github.com/ocsf/ocsf-schema/tree/1.3.0' }),
  ).toBeVisible();
  await expect(dialog.getByRole('combobox', { name: 'Class' })).toHaveValue('authentication');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  field = await saved(admin, api, 'auth-13');
  expect(field('user')?.requirement).toBe('required');
  expect(field('actor'), 'optional in 1.3, recommended in 1.9').toBeUndefined();
});

/** With SMELTR_SHOTS set, `page` at 1920x1080 in each theme, into that folder. */
async function shoot(page: Page, name: string) {
  const shots = process.env.SMELTR_SHOTS;
  if (!shots) return;
  const size = page.viewportSize();
  await page.setViewportSize({ width: 1920, height: 1080 });
  for (const scheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    await page.screenshot({ path: path.join(shots, `${name}-${scheme}.png`) });
  }
  await page.emulateMedia({ colorScheme: 'light' });
  if (size) await page.setViewportSize(size);
}

test('an OCSF class comes in with only the profiles ticked, and then names them in metadata.profiles', async ({
  admin,
  leader,
  api,
}) => {
  let dialog = await addBuiltIn(admin, leader, 'OCSF', 'bare');
  await dialog.getByRole('combobox', { name: 'Class' }).selectOption({ label: 'Network Activity' });
  const profiles = dialog.getByRole('group', { name: /^Profiles/ });
  await expect(profiles.getByRole('checkbox', { name: 'Host', exact: true })).not.toBeChecked();
  await expect(profiles.getByRole('checkbox', { checked: true })).toHaveCount(0);
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  let field = await saved(admin, api, 'bare');
  expect(field('cloud'), "the Cloud profile's, which it requires").toBeUndefined();
  expect(field('device'), "the Host profile's").toBeUndefined();
  expect(field('src_endpoint.ip')).toBeDefined();
  const described =
    'OCSF 1.10.0 Network Activity, 2 levels deep, required and recommended fields, profiles: none';
  await expect(admin.getByText(described, { exact: true })).toBeVisible();

  // A profile ticked stays ticked on a class that takes it too.
  dialog = await addBuiltIn(admin, leader, 'OCSF', 'host');
  await dialog.getByRole('combobox', { name: 'Class' }).selectOption({ label: 'Network Activity' });
  await dialog.getByRole('checkbox', { name: 'Host', exact: true }).check();
  await shoot(admin, 'ocsf-profiles');
  await dialog.getByRole('combobox', { name: 'Class' }).selectOption({ label: 'HTTP Activity' });
  await expect(dialog.getByRole('checkbox', { name: 'Host', exact: true })).toBeChecked();
  // One 1.3.0 does not have is left out when the release changes.
  await dialog.getByRole('checkbox', { name: 'AI Operation', exact: true }).check();
  await dialog.getByRole('button', { name: 'OCSF 1.3.0, built in', exact: true }).click();
  await expect(dialog.getByRole('checkbox', { name: 'AI Operation', exact: true })).toHaveCount(0);
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  field = await saved(admin, api, 'host');
  expect(field('device')?.requirement).toBe('recommended');
  expect(field('metadata.profiles')).toMatchObject({ type: 'array<str>', requirement: 'required' });
  expect(field('cloud')).toBeUndefined();
  const host =
    'OCSF 1.3.0 HTTP Activity, 2 levels deep, required and recommended fields, profiles: Host';
  await expect(admin.getByText(host, { exact: true })).toBeVisible();

  // An uploaded file's profiles are offered by their captions.
  const attribute = (requirement: string, profiles?: string[]) => ({
    type: 'string_t',
    requirement,
    ...(profiles ? { profiles } : {}),
  });
  const file = {
    version: '1.9.0',
    classes: {
      c: {
        caption: 'C',
        profiles: ['host'],
        attributes: { time: attribute('required'), hostname: attribute('required', ['host']) },
      },
    },
    objects: {},
    profiles: { host: { caption: 'Host' } },
  };
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'OCSF', exact: true }).click();
  await dialog.getByLabel('id', { exact: true }).fill('uploaded');
  await dialog.getByRole('button', { name: 'Upload a file', exact: true }).click();
  await dialog.getByLabel(/^File/).setInputFiles({
    name: 'ocsf.json',
    mimeType: 'application/json',
    buffer: Buffer.from(JSON.stringify(file)),
  });
  await dialog.getByRole('checkbox', { name: 'Host', exact: true }).check();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  field = await saved(admin, api, 'uploaded');
  expect(field('hostname')?.requirement).toBe('required');
});

test('an OpenTelemetry signal comes in as the records the OTLP receiver gives', async ({
  admin,
  leader,
  api,
}) => {
  await goto(admin, leader, '#/build/schemas');
  await admin.getByRole('button', { name: '+ Add schema' }).click();
  const dialog = admin.getByRole('dialog');
  await dialog.getByRole('button', { name: 'OTLP', exact: true }).click();
  const signal = dialog.getByRole('combobox', { name: 'Signal' });
  await expect(signal).toHaveValue('logs');
  const id = dialog.getByLabel('id', { exact: true });
  await expect(id).toHaveValue(/^otlp-logs/);
  // The id follows the signal until it is typed over.
  await signal.selectOption('traces');
  await expect(id).toHaveValue(/^otlp-traces/);
  await id.fill('spans');
  await signal.selectOption('metrics');
  await signal.selectOption('traces');
  await expect(id).toHaveValue('spans');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const field = await saved(admin, api, 'spans');
  expect(field('traceId')).toMatchObject({ type: 'str', requirement: 'required' });
  expect(field('startTime')?.type).toBe('datetime');
  expect(field('attributes')?.type).toBe('variant');
  expect(field('scope.name')?.type).toBe('str');
});

test("ECS read with Elastic Security's requirements asks for the fields Elastic Security uses", async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await addBuiltIn(admin, leader, 'ECS', 'siem');
  await expect(dialog.getByLabel('Requirements', { exact: true })).toHaveValue('ecs');
  await dialog.getByLabel('Requirements', { exact: true }).selectOption('elastic-security');
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const field = await saved(admin, api, 'siem');
  expect(field('event.kind')?.requirement, 'required by Elastic Security').toBe('required');
  expect(field('host.name')?.requirement, 'used by Elastic Security').toBe('recommended');
  expect(
    field('agent.name')?.requirement,
    'core in ECS, unnamed by Elastic Security',
  ).toBeUndefined();
});

/** Saves the page, and answers `id`'s fields as the leader keeps them. */
async function saved(admin: Page, api: Api, id: string) {
  await saveAndWait(admin);
  const config = (await api.get(`${SHARED}${ON}`)).config;
  type Kept = {
    field: string;
    type: string;
    requirement?: string;
    example?: string;
    elasticsearch?: object;
  };
  const fields: Kept[] = config.schemas.find((s: { id: string }) => s.id === id).fields;
  return (name: string) => fields.find((f) => f.field === name);
}

test('ECS comes in from ecs_flat.yml with its types, settings and examples', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await addFrom(
    admin,
    leader,
    'ECS',
    'ecs',
    fixture('../../fixtures/ecs-flat-excerpt.yml'),
  );
  await expect(dialog.getByRole('heading', { name: /new schema from ECS$/ })).toBeVisible();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await expect(admin.getByRole('combobox', { name: 'Requirement of @timestamp' })).toHaveValue(
    'required',
  );
  await expect(admin.getByRole('cell', { name: 'Albert Einstein', exact: true })).toBeVisible();
  const field = await saved(admin, api, 'ecs');
  expect(field('ecs.version')?.requirement).toBe('required');
  expect(field('agent.id')).toMatchObject({ type: 'str', example: '8a4f500d' });
  expect(field('agent.id')?.elasticsearch).toBeUndefined();
  expect(field('user.full_name')?.elasticsearch).toEqual({
    type: 'keyword',
    fields: { text: { type: 'match_only_text' } },
  });
  expect(field('tags')?.type).toBe('array<str>');
});

test('ECS comes in from fields.csv, with no line breaker to set', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await addFrom(
    admin,
    leader,
    'ECS',
    'ecs',
    fixture('../fixtures/ecs-fields-excerpt.csv'),
  );
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const field = await saved(admin, api, 'ecs');
  expect(field('@timestamp')).toMatchObject({ type: 'datetime', requirement: 'required' });
  expect(field('message')?.elasticsearch).toEqual({ type: 'match_only_text' });
  expect(field('gen_ai.input.messages')).toMatchObject({
    type: 'variant',
    elasticsearch: { type: 'flattened' },
  });
});

test('an OCSF class comes in as deep and with the requirements chosen', async ({
  admin,
  leader,
  api,
}) => {
  const dialog = await addFrom(
    admin,
    leader,
    'OCSF',
    'auth',
    fixture('../../fixtures/ocsf-authentication.json'),
  );
  await expect(dialog.getByRole('combobox', { name: 'Class' })).toHaveValue('authentication');
  await expect(dialog.getByRole('spinbutton', { name: 'Depth' })).toHaveValue('2');
  await expect(dialog.getByRole('checkbox', { name: 'required' })).toBeChecked();
  await expect(dialog.getByRole('checkbox', { name: 'recommended' })).toBeChecked();
  await expect(dialog.getByRole('checkbox', { name: 'optional' })).not.toBeChecked();
  await dialog.getByRole('spinbutton', { name: 'Depth' }).fill('1');
  await dialog.getByRole('checkbox', { name: 'recommended' }).uncheck();
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const field = await saved(admin, api, 'auth');
  expect(field('user')).toMatchObject({ type: '{...}', requirement: 'required' });
  expect(field('user.name')).toBeUndefined();
  expect(field('src_endpoint')).toBeUndefined();
});

test('a CSV of fields comes in by its header, example and Elasticsearch type among them', async ({
  admin,
  leader,
  api,
}) => {
  const csv = path.join(test.info().outputDir, 'fields.csv');
  await mkdir(test.info().outputDir, { recursive: true });
  await writeFile(
    csv,
    'Field,Type,Required,Description,Example,Elasticsearch,Owner\n' +
      'client_ip,str,yes,Where the request came from.,10.0.0.1,ip,web team\n' +
      'status,i64,,The HTTP status answered.,200,,web team\n',
  );
  const dialog = await addFrom(admin, leader, 'CSV of fields', 'web', csv);
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  await expect(admin.getByRole('columnheader', { name: 'Example', exact: true })).toBeVisible();
  const field = await saved(admin, api, 'web');
  expect(field('client_ip')).toEqual({
    field: 'client_ip',
    type: 'str',
    requirement: 'required',
    description: 'Where the request came from.',
    example: '10.0.0.1',
    elasticsearch: { type: 'ip' },
  });
  expect(field('status')).toMatchObject({ type: 'i64', example: '200' });
});

test("a CSV's columns and types are picked from its rows when its header names neither", async ({
  admin,
  leader,
  api,
}) => {
  const csv = path.join(test.info().outputDir, 'columns.csv');
  await mkdir(test.info().outputDir, { recursive: true });
  await writeFile(
    csv,
    'Attribute,Kind,Meaning\n' +
      'host,VARCHAR,The machine it ran on.\n' +
      'port,int,The port it listened on.\n' +
      'user,VARCHAR,Who ran it.\n' +
      'pid,int,Its process.\n' +
      'path,VARCHAR,What it ran.\n' +
      'args,VARCHAR,What it was told.\n' +
      'tags,widget,What the team calls it.\n',
  );
  const dialog = await addFrom(admin, leader, 'CSV of fields', 'inventory', csv);
  await expect(dialog.getByText('Choose the column that holds')).toBeVisible();
  await expect(dialog.getByRole('combobox', { name: 'Column Kind holds' })).toHaveValue('');
  await expect(
    dialog.getByRole('combobox', { name: 'Column Kind holds' }).locator('option:checked'),
  ).toHaveText('ignore');
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeDisabled();
  await dialog.getByRole('combobox', { name: 'Column Attribute holds' }).selectOption('field');
  await dialog.getByRole('combobox', { name: 'Column Kind holds' }).selectOption('type');
  await dialog.getByRole('combobox', { name: 'Column Meaning holds' }).selectOption('description');
  const type = (name: string) => dialog.getByRole('combobox', { name, exact: true });
  await expect(type('Type of VARCHAR')).toHaveValue('str');
  await expect(type('Type of int')).toHaveValue('i64');
  const widget = type('Type of widget');
  await expect(widget).toHaveValue('str');
  await expect(dialog.getByText('unknown', { exact: true })).toBeVisible();
  await dialog.getByRole('button', { name: 'About What each column holds' }).click();
  await expect(
    admin.getByText(/Rows with the same type value share one choice\. A value tagged unknown/),
  ).toBeVisible();
  await admin.keyboard.press('Escape');
  // Past the first five rows, `widget` shows in a row of its own; each value says how many rows hold it.
  await expect(dialog.getByText('… and a row for each other type value')).toBeVisible();
  await expect(dialog.getByText('4 fields')).toBeVisible();
  await expect(dialog.getByText('1 field', { exact: true })).toBeVisible();
  // A value's choice is one, in every row that holds it.
  await type('Type of VARCHAR, row 3').selectOption('bytes');
  await expect(type('Type of VARCHAR')).toHaveValue('bytes');
  await type('Type of VARCHAR').selectOption('str');
  await widget.selectOption('{...}');
  await dialog.screenshot({ path: 'results/schemas-csv-picker.png' });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();
  await expect(dialog).toBeHidden();
  const field = await saved(admin, api, 'inventory');
  expect(field('host')).toMatchObject({ type: 'str', description: 'The machine it ran on.' });
  expect(field('port')?.type).toBe('i64');
  expect(field('tags')?.type).toBe('{...}');
});

test('a CSV with many type values scrolls its rows under the choice of each column', async ({
  admin,
  leader,
}) => {
  const csv = path.join(test.info().outputDir, 'many.csv');
  await mkdir(test.info().outputDir, { recursive: true });
  const rows = Array.from({ length: 40 }, (_, i) => `f${i},kind${i}`);
  await writeFile(csv, ['field,type', ...rows].join('\n') + '\n');
  const dialog = await addFrom(admin, leader, 'CSV of fields', 'many', csv);
  const last = dialog.getByRole('combobox', { name: 'Type of kind39', exact: true });
  await last.scrollIntoViewIfNeeded();
  await expect(last).toBeInViewport();
  await expect(dialog.getByRole('combobox', { name: 'Column type holds' })).toBeInViewport();
  await expect(dialog.getByRole('button', { name: 'Add', exact: true })).toBeInViewport();
});

test('review lists where the rows do not fit a schema, and the dock counts them without blocking', async ({
  admin,
  leader,
  api,
}) => {
  await arrangeMisfit(api, 'logins');
  await api.openChange('logins', 'Logins as Login');
  await goto(admin, leader, '#/changes/review/logins');

  await expect(admin.getByText('1 schema finding')).toBeVisible({ timeout: 15_000 });
  await admin.getByRole('tab', { name: /^Schemas/ }).click();
  const panel = admin.getByRole('tabpanel');
  await expect(panel.getByRole('link', { name: 'logins' })).toBeVisible();
  await expect(
    panel.getByText('Login requires activity_id, time and user; the rows lack them.'),
  ).toBeVisible();
  // A recommended field the rows lack is told after the findings, and not counted with them.
  await expect(
    panel.locator('li').last().getByText('Login recommends src_endpoint; the rows lack it.'),
  ).toBeVisible();
  await expect(admin.getByRole('tab', { name: /^Schemas/ })).toHaveText(/Schemas\s*1$/);
  await expect(admin.getByRole('button', { name: 'Approve & deploy' })).toBeEnabled();
  await admin.screenshot({ path: 'results/schemas-review.png' });

  // The pipeline opens where the change is: its branch and its group.
  await panel.getByRole('link', { name: 'logins' }).click();
  await expect(admin.getByText('Branch logins')).toBeVisible();
  await expect(admin.getByText('no pipeline')).toHaveCount(0);
  await admin.screenshot({ path: 'results/schemas-review-opens.png' });
});

test("review's pipeline card shows its schema findings, each under the step that caused it", async ({
  admin,
  leader,
  api,
}) => {
  await arrangeMisfit(api, 'logins');
  await api.put('/api/areas/default/pipelines/logins?branch=logins', {
    id: 'logins',
    name: 'logins',
    produces: ['login'],
    steps: [
      {
        type: 'eval',
        id: 'map',
        disabled: false,
        filter: 'true',
        assignments: [{ target: 'time', expr: '"yesterday"' }],
      },
    ],
  });
  await api.openChange('logins', 'Logins as Login');
  await goto(admin, leader, '#/changes/review/logins');

  const card = admin.locator('.card').filter({ hasText: 'pipeline · default' });
  const step = card.locator('.step');
  await expect(step.getByText('time is str, but Login has it as i64.')).toBeVisible({
    timeout: 15_000,
  });
  const below = card.getByRole('status').first();
  await expect(
    below.getByText('Login requires activity_id and user; the rows lack them.'),
  ).toBeVisible();
  await expect(card.getByText('Login recommends src_endpoint; the rows lack it.')).toBeVisible();
  await card.scrollIntoViewIfNeeded();
  await admin.screenshot({ path: 'results/schemas-review-card.png' });
});

test('a field the schema requires and the rows lack is a column of its own, with its type', async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await api.put(`${SHARED}/pipelines/logins${ON}`, {
    id: 'logins',
    name: 'logins',
    produces: ['login'],
    steps: [
      {
        type: 'parser',
        id: 'login',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'when', type: 'datetime' }],
      },
      {
        type: 'code',
        id: 'map',
        disabled: false,
        body: 'time = when.epochMillis();\ndelete(when, _raw);',
      },
    ],
  });
  await api.put(`${SHARED}/samples/logins-sample${ON}`, {
    id: 'logins-sample',
    name: 'logins',
    ...pasted([{ _raw: '{"when":"2026-10-27T10:00:00Z"}' }]),
  });
  await goto(admin, leader, '#/build/pipelines/logins/for/logins-sample');

  const grid = admin.locator('table.grid');
  const head = grid.locator('thead th', { hasText: 'activity_id' });
  await expect(head).toContainText('activity_id: i64', { timeout: 15_000 });
  await expect(head).toHaveAttribute('title', /^Login requires activity_id/);
  await expect(grid.locator('thead th.missing-head', { hasText: /^time/ })).toHaveCount(0);
  await expect(grid.getByRole('row', { name: /^row 0 / })).toContainText('missing');

  // A sample of one record opens on it.
  await expect(admin.getByRole('button', { name: 'row 0' })).toHaveAttribute(
    'aria-expanded',
    'true',
  );
  await expect(admin.getByText('Required by Login:')).toBeVisible();
  await expect(
    admin.getByText('Login requires activity_id and user; the rows lack them.'),
  ).toBeVisible();
  // A recommended field the rows lack is told apart from the warning, and is no column.
  await expect(admin.getByText('Login recommends src_endpoint; the rows lack it.')).toBeVisible();
  await expect(admin.getByText('Recommended by Login:')).toBeVisible();
  await expect(grid.locator('thead th', { hasText: 'src_endpoint' })).toHaveCount(0);
  await expect(admin.getByText('1 schema finding')).toBeVisible();
  await admin.screenshot({ path: 'results/schemas-missing.png' });
});

test('a schema recommending more than five fields the rows lack names five, and a button shows the rest', async ({
  admin,
  leader,
  api,
}) => {
  const wide = ['host', 'port', 'proto', 'region', 'session', 'severity', 'tenant', 'zone'];
  await api.put(`${SHARED}/schemas${ON}`, [
    {
      id: 'conn',
      title: 'Connection',
      fields: wide.map((field) => ({ field, type: 'str', requirement: 'recommended' })),
    },
  ]);
  await api.put(`${SHARED}/pipelines/conns${ON}`, {
    id: 'conns',
    name: 'conns',
    produces: ['conn'],
    steps: [{ type: 'parser', id: 'parse', input: '_raw', kind: { type: 'json' } }],
  });
  await api.put(`${SHARED}/samples/conns-sample${ON}`, {
    id: 'conns-sample',
    name: 'conns',
    ...pasted([{ _raw: '{"user":"ana"}' }]),
  });
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await goto(admin, leader, '#/build/pipelines/conns/for/conns-sample');

  const note = admin.locator('.recommended-note');
  await expect(note).toHaveText(
    'ⓘ Connection recommends host, port, proto, region, session and 3 more; the rows lack them.',
    { timeout: 15_000 },
  );
  const detail = admin.locator('.missing-fields');
  await expect(detail.locator('span.mono', { hasText: 'session' })).toBeVisible();
  await expect(detail.locator('span.mono', { hasText: 'tenant' })).toHaveCount(0);
  await admin.screenshot({ path: 'results/more-cut.png' });

  await note.getByRole('button', { name: '3 more' }).click();
  await expect(note).toHaveText(
    'ⓘ Connection recommends host, port, proto, region, session, severity, tenant and zone; the rows lack them.',
  );
  await detail.getByRole('button', { name: '3 more' }).click();
  await expect(detail.locator('span.mono', { hasText: 'zone' })).toBeVisible();
  await expect(detail.getByRole('button', { name: '3 more' })).toHaveCount(0);
  await admin.screenshot({ path: 'results/more-shown.png' });
});

test('review names five fields a schema recommends and the rows lack, and a button shows the rest', async ({
  admin,
  leader,
  api,
}) => {
  const on = '?branch=conns';
  const DEFAULT = '/api/areas/default';
  const wide = ['host', 'port', 'proto', 'region', 'session', 'severity', 'tenant', 'zone'];
  await api.put(`${DEFAULT}/schemas${on}`, [
    {
      id: 'conn',
      title: 'Connection',
      fields: wide.map((field) => ({ field, type: 'str', requirement: 'recommended' })),
    },
  ]);
  await api.put(`${DEFAULT}/sources-and-routes${on}`, {
    sources: [{ id: 'm1', type: 'metrics', bucketSeconds: 10 }],
  });
  await api.put(`${DEFAULT}/pipelines/conns${on}`, {
    id: 'conns',
    name: 'conns',
    steps: [],
    produces: ['conn'],
  });
  await api.put(`${DEFAULT}/sources-and-routes${on}`, {
    routes: [{ id: 'r1', source: 'm1', condition: null, pipeline: 'conns', deliver: [] }],
  });
  await api.openChange('conns', 'Connections');
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await goto(admin, leader, '#/changes/review/conns');
  await admin.getByRole('tab', { name: /^Schemas/ }).click();

  const told = admin.getByRole('tabpanel').locator('li').last();
  await expect(told).toContainText(
    'Connection recommends host, port, proto, region, session and 3 more; the rows lack them.',
    { timeout: 15_000 },
  );
  await expect(admin.getByText('Loading…')).toHaveCount(0);
  await admin.screenshot({ path: 'results/review-more-cut.png' });
  await told.getByRole('button', { name: '3 more' }).click();
  await expect(told).toContainText(
    'Connection recommends host, port, proto, region, session, severity, tenant and zone; the rows lack them.',
  );
  await admin.screenshot({ path: 'results/review-more-shown.png' });
});

/** `logins`, producing `login`, setting `time` from its sample and `activity_id` in an eval step that starts open. */
async function stageLogins(api: Api) {
  await declare(api);
  await api.put(`${SHARED}/pipelines/logins${ON}`, {
    id: 'logins',
    name: 'logins',
    produces: ['login'],
    steps: [
      {
        type: 'parser',
        id: 'login',
        input: '_raw',
        kind: { type: 'json' },
        declared: [{ name: 'when', type: 'datetime' }],
      },
      {
        type: 'eval',
        id: 'map',
        disabled: false,
        filter: 'true',
        assignments: [
          { target: 'time', expr: 'when.epochMillis()' },
          { target: 'activity_id', expr: '1' },
        ],
      },
    ],
  });
  await api.put(`${SHARED}/samples/logins-sample${ON}`, {
    id: 'logins-sample',
    name: 'logins',
    ...pasted([{ _raw: '{"when":"2026-10-27T10:00:00Z"}' }]),
  });
}

test("a name box offers the produced schema's fields, one level at a time", async ({
  admin,
  leader,
  api,
}) => {
  await stageLogins(api);
  await goto(admin, leader, '#/build/pipelines/logins/for/logins-sample');
  await admin.getByRole('button', { name: /^Eval time/ }).click();
  await admin.getByRole('button', { name: '+ assignment' }).click();
  const target = admin.getByPlaceholder('target field').last();
  await target.click();
  await target.pressSequentially('s');

  const list = admin.getByRole('listbox');
  await expect(list).toContainText('Login');
  await expect(list).toContainText('src_endpoint. 2 fields');
  await admin.keyboard.press('Enter');
  await expect(target).toHaveValue('src_endpoint.');
  await expect(list).toContainText('Login · src_endpoint');
  await expect(list.getByRole('option')).toHaveText([/^ip str\s+optional/, /^port i64\s+optional/]);
  await admin.screenshot({ path: 'results/schemas-name-box.png' });
  await admin.keyboard.press('ArrowDown');
  await admin.keyboard.press('Enter');
  await expect(target).toHaveValue('src_endpoint.port');
  await expect(list).toHaveCount(0);
});

test("the Fields menu lists the produced schema's fields the rows lack, and assigns one", async ({
  admin,
  leader,
  api,
}) => {
  await stageLogins(api);
  await goto(admin, leader, '#/build/pipelines/logins/for/logins-sample');
  await admin.getByRole('button', { name: /^Eval time/ }).click();
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  await admin.getByRole('button', { name: 'Not set' }).click();

  await expect(admin.locator('.tally')).toHaveText(
    /Login\s+Required 2 of 3 set\s*·\s*Recommended 0 of 1 set\s*·\s*Optional 0 of 4 set/,
  );
  const rows = admin.locator('.row.unset');
  await expect(rows.locator('.path')).toHaveText(['user.…', 'src_endpoint.…']);

  await rows
    .filter({ hasText: 'src_endpoint' })
    .getByRole('button', { name: 'Show fields' })
    .click();
  await expect(admin.getByLabel('Find a field')).toHaveValue('src_endpoint.');
  await expect(rows.locator('.path')).toHaveText(['src_endpoint.ip', 'src_endpoint.port']);
  await admin.screenshot({ path: 'results/schemas-fields-menu.png' });

  await admin.getByRole('button', { name: 'assign src_endpoint.ip' }).click();
  await expect(admin.getByPlaceholder('target field').last()).toHaveValue('src_endpoint.ip');
});

test('an opened record describes its fields, and shows what their schema and the steps say', async ({
  admin,
  leader,
  api,
}) => {
  const field = (name: string, description: string) => ({ field: name, type: 'str', description });
  await api.put(`${SHARED}/schemas${ON}`, [
    { id: 'login', title: 'Login', fields: [field('user', 'Who signed in.')] },
  ]);
  await api.put(`${SHARED}/pipelines/described${ON}`, {
    id: 'described',
    name: 'Described',
    produces: ['login'],
    steps: [
      {
        type: 'code',
        id: 'map',
        disabled: false,
        filter: 'true',
        body: `$ = { user: _raw, risk_score: 7, campus: "North" };
__destination.columnDescriptions.campus = "The campus of the sensor";`,
      },
    ],
  });
  await api.put(`${SHARED}/samples/described-sample${ON}`, {
    id: 'described-sample',
    name: 'described-sample',
    ...pasted([{ _raw: 'ana' }]),
  });
  await goto(admin, leader, '#/build/pipelines/described/for/described-sample');
  const record = admin.getByRole('row', { name: 'record 0' });
  const described = (path: string) =>
    record.getByRole('textbox', { name: `description of ${path}` });
  await expect(record.getByText('The campus of the sensor')).toBeVisible();

  await record.getByRole('button', { name: 'describe risk_score' }).click();
  await described('risk_score').fill('Risk from 0 to 100');
  await admin.keyboard.press('Enter');
  await record.getByRole('button', { name: 'Who signed in.' }).click();
  await expect(described('user')).toHaveAttribute('placeholder', 'Who signed in.');
  await described('user').fill('The "real" user');
  await admin.keyboard.press('Enter');
  const map = [
    ['risk_score', 'Risk from 0 to 100'],
    ['user', 'The "real" user'],
  ];
  // Escape leaves the text as it was, and the pipeline open.
  await record.getByRole('button', { name: map[0][1] }).click();
  await described('risk_score').fill('not this');
  await admin.keyboard.press('Escape');
  await expect(record.getByRole('button', { name: map[0][1] })).toBeVisible();
  await saveAndWait(admin);
  const assigned = async () => {
    const saved = await api.get(`${SHARED}/pipelines/described${ON}`);
    return saved.pipeline.steps.slice(1).map((s: { assignments: unknown }) => s.assignments);
  };
  const target = (path: string) => `__destination.columnDescriptions.${path}`;
  expect(await assigned()).toEqual([
    [
      { target: target('risk_score'), expr: JSON.stringify(map[0][1]) },
      { target: target('user'), expr: JSON.stringify(map[1][1]) },
    ],
  ]);

  // Cleared, a field shows its schema's description again.
  for (const [path, text] of map) {
    await record.getByRole('button', { name: text }).click();
    await described(path).fill('');
    await admin.keyboard.press('Enter');
  }
  await expect(record.getByRole('button', { name: 'Who signed in.' })).toBeVisible();
  await record.getByRole('button', { name: 'Show step' }).click();
  await expect(admin.locator('#step-map').getByRole('textbox', { name: 'body' })).toBeVisible();

  await admin.getByRole('button', { name: 'View', exact: true }).click();
  await admin.getByText('Descriptions', { exact: true }).click();
  await expect(record.getByText('The campus of the sensor')).toHaveCount(0);
  await saveAndWait(admin);
  expect(await assigned()).toEqual([]);
});

test('an opened record describes an object, the fields in it, and a field whose key needs quotes', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`${SHARED}/pipelines/nested${ON}`, {
    id: 'nested',
    name: 'Nested',
    steps: [
      {
        type: 'code',
        id: 'map',
        disabled: false,
        filter: 'true',
        body: `$ = { user: { name: _raw, id: 7 }, labels: { "app.id": "a", tier: "web" } };
extra: variant = { key: "x", more: "y" };
__destination.columnDescriptions.extra = "Anything else";`,
      },
    ],
  });
  await api.put(`${SHARED}/samples/nested-sample${ON}`, {
    id: 'nested-sample',
    name: 'nested-sample',
    ...pasted([{ _raw: 'ana' }]),
  });
  await goto(admin, leader, '#/build/pipelines/nested/for/nested-sample');
  const record = admin.getByRole('row', { name: 'record 0' });
  await expect(record.getByText('Anything else')).toBeVisible();
  const given = [
    ['user', 'Who signed in'],
    ['user.name', 'The name'],
    ['labels.app.id', 'The app'],
  ];
  for (const [path, text] of given) {
    await record.getByRole('button', { name: `describe ${path}`, exact: true }).click();
    await record.getByRole('textbox', { name: `description of ${path}`, exact: true }).fill(text);
    await admin.keyboard.press('Enter');
    await expect(record.getByRole('button', { name: text })).toBeVisible();
  }
  // Nothing declares a field in a variant, so it makes no column.
  await expect(record.getByText('key', { exact: true })).toBeVisible();
  await expect(record.getByRole('button', { name: 'describe extra.key' })).toHaveCount(0);

  // An object's line folds from beside its name too.
  const labels = record.getByRole('button', { name: /^labels/ });
  await labels.click({ position: { x: 300, y: 5 } });
  await expect(labels).toHaveAttribute('aria-expanded', 'false');
});

test('the expressions of a step line up, under a target too long to stand beside one, and grow with their text', async ({
  admin,
  leader,
  api,
}) => {
  const long = '__destination.columnDescriptions["source.geo.location.name"]';
  await api.put(`${SHARED}/pipelines/sized${ON}`, {
    id: 'sized',
    name: 'Sized',
    steps: [
      {
        type: 'eval',
        id: 'set',
        disabled: false,
        filter: 'true',
        assignments: [
          { target: 'severity', expr: '3' },
          { target: long, expr: '"Where it is"' },
        ],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/sized');
  const step = admin.locator('#step-set');
  await step.getByRole('button').first().click();
  const targets = step.getByPlaceholder('target field');
  const exprs = step.getByPlaceholder('expression');
  await expect(targets).toHaveCount(2);
  const boxes = async (row: number) => ({
    target: (await targets.nth(row).boundingBox())!,
    expr: (await exprs.nth(row).boundingBox())!,
  });
  const [short, under] = [await boxes(0), await boxes(1)];
  expect(under.expr.x).toBeCloseTo(short.expr.x, 0);
  expect(short.expr.x).toBeGreaterThan(short.target.x + short.target.width);
  expect(under.expr.y).toBeGreaterThan(under.target.y + under.target.height);
  // The whole target shows.
  expect(await targets.nth(1).evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(true);

  await exprs.nth(0).fill(`"${'word '.repeat(15)}"`);
  await targets.nth(0).focus();
  // Left, it shows its lines colored, the string that goes on from one to the next included.
  await expect
    .poll(async () => (await boxes(0)).expr.height)
    .toBeGreaterThan(short.expr.height * 1.5);
  await expect(step.locator('.wrapview .tok-string').first()).toHaveText(/^"(word\s+)+"$/);
});

test("an assignment stays in its card, at the top and in an If step's branches, however long its expression", async ({
  admin,
  leader,
  api,
}) => {
  await admin.setViewportSize({ width: 1920, height: 1080 });
  const set = (id: string) => ({
    type: 'eval',
    id,
    disabled: false,
    filter: 'true',
    assignments: [
      { target: 'severity', expr: '3' },
      // It has no space to break at.
      { target: 'url', expr: `"https://example.com/${'a'.repeat(90)}"` },
    ],
  });
  await api.put(`${SHARED}/pipelines/branched${ON}`, {
    id: 'branched',
    name: 'Branched',
    steps: [
      set('top'),
      {
        type: 'if',
        id: 'fork',
        condition: '_raw == "a"',
        then: [set('left')],
        else: [set('right')],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/branched');
  for (const id of ['top', 'left', 'right']) {
    const step = admin.locator(`#step-${id}`);
    if ((await step.getByPlaceholder('expression').count()) === 0)
      await step.getByRole('button').first().press('Enter');
    await expect(step.getByPlaceholder('expression')).toHaveCount(2);
    const card = (await step.boundingBox())!;
    for (const row of [0, 1]) {
      const cross = step.getByRole('button', { name: 'Remove assignment' }).nth(row);
      const { x, width } = (await cross.boundingBox())!;
      expect(x + width, `${id} ${row}`).toBeLessThanOrEqual(card.x + card.width);
      const target = (await step.getByPlaceholder('target field').nth(row).boundingBox())!;
      const expr = (await step.getByPlaceholder('expression').nth(row).boundingBox())!;
      expect(expr.width, `${id} ${row}`).toBeGreaterThan(250);
      // In a branch's narrow card it is under its target, indented a little.
      if (id !== 'top') {
        expect(expr.y, `${id} ${row}`).toBeGreaterThan(target.y + target.height);
        expect(expr.x - target.x, `${id} ${row}`).toBeGreaterThan(20);
        expect(expr.x - target.x, `${id} ${row}`).toBeLessThan(60);
      }
    }
  }
});

test('descriptions show once the pipeline reaches a table that takes them', async ({
  admin,
  leader,
  api,
}) => {
  await api.put(`${SHARED}/schemas${ON}`, [
    {
      id: 'login',
      title: 'Login',
      fields: [{ field: 'user', type: 'str', description: 'Who signed in.' }],
    },
  ]);
  await api.put(`${SHARED}/pipelines/plain${ON}`, {
    id: 'plain',
    name: 'Plain',
    produces: ['login'],
    steps: [{ type: 'code', id: 'map', disabled: false, filter: 'true', body: '$.user = _raw;' }],
  });
  await api.put(`${SHARED}/samples/plain-sample${ON}`, {
    id: 'plain-sample',
    name: 'plain-sample',
    ...pasted([{ _raw: 'ana' }]),
  });
  const record = admin.getByRole('row', { name: 'record 0' });
  const open = async () => {
    await admin.goto('about:blank');
    await goto(admin, leader, '#/build/pipelines/plain/for/plain-sample');
    await expect(record.getByText('ana').first()).toBeVisible();
  };
  await open();
  await expect(record.getByText('Who signed in.')).toHaveCount(0);

  await api.put(`${SHARED}/destinations${ON}`, [
    {
      id: 'tables',
      type: 'iceberg',
      catalog: 'http://127.0.0.1:9',
      namespace: 'logs',
      table: 'logins',
    },
  ]);
  await api.put(`${SHARED}/sources-and-routes${ON}`, {
    sources: [
      { id: 'web', type: 'kafka', brokers: '127.0.0.1:9', topics: ['logins'], groupId: 'g' },
    ],
    routes: [{ id: 'web', source: 'web', pipeline: 'plain', deliver: [{ to: ['tables'] }] }],
  });
  await open();
  await expect(record.getByText('Who signed in.')).toBeVisible();
});

test('the Fields menu lists the first fifty fields, and a button under them lists the rest', async ({
  admin,
  leader,
  api,
}) => {
  const wide = Object.fromEntries(Array.from({ length: 60 }, (_, i) => [`f${i}`, i]));
  await api.put(`${SHARED}/pipelines/wide${ON}`, {
    id: 'wide',
    name: 'wide',
    steps: [{ type: 'parser', id: 'parse', input: '_raw', kind: { type: 'json' } }],
  });
  await api.put(`${SHARED}/samples/wide-sample${ON}`, {
    id: 'wide-sample',
    name: 'wide',
    ...pasted([{ _raw: JSON.stringify(wide) }]),
  });
  await goto(admin, leader, '#/build/pipelines/wide/for/wide-sample');
  await admin.getByRole('button', { name: 'Choose fields' }).click();
  const menu = admin.locator('.menu');
  await expect(menu.locator('.path')).toHaveCount(50, { timeout: 15_000 });
  const more = menu.getByRole('button', { name: /^\d+ more$/ });
  const rest = Number((await more.textContent())?.split(' ')[0]);
  await more.click();
  await expect(menu.locator('.path')).toHaveCount(50 + rest);
  await expect(more).toHaveCount(0);
});

test('a disabled link button, such as a count of no records, draws no box', async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/build/schemas');
  const border = await admin.evaluate(() => {
    const button = document.createElement('button');
    button.className = 'link';
    button.disabled = true;
    document.body.append(button);
    return getComputedStyle(button).borderTopStyle;
  });
  expect(border).toBe('none');
});

test("a field's documentation shows beside a name box's list and under a Fields menu row", async ({
  admin,
  leader,
  api,
}) => {
  await declare(api);
  await api.put(`${SHARED}/pipelines/logins${ON}`, {
    id: 'logins',
    name: 'logins',
    produces: ['login'],
    steps: [
      {
        type: 'eval',
        id: 'map',
        disabled: false,
        filter: 'true',
        assignments: [{ target: 'activity_id', expr: '1' }],
      },
    ],
  });
  await goto(admin, leader, '#/build/pipelines/logins');
  await admin.getByRole('button', { name: /^Eval activity_id/ }).click();
  await admin.getByRole('button', { name: '+ assignment' }).click();
  const target = admin.getByPlaceholder('target field').last();
  await target.click();
  await target.pressSequentially('ti');
  const doc = admin.locator('.path-doc');
  await expect(doc).toContainText('time');
  await expect(doc).toContainText('Milliseconds since the epoch.');
  await expect(doc).toContainText(/Elasticsearch type\s*long/);
  await target.blur();
  await expect(doc).toHaveCount(0);

  await admin.getByRole('button', { name: 'Choose fields' }).click();
  await admin.getByRole('button', { name: 'Not set' }).click();
  await admin.getByLabel('Find a field').fill('time');
  await admin.getByRole('button', { name: 'Show details' }).click();
  const details = admin.locator('.details');
  await expect(details).toContainText('Milliseconds since the epoch.');
  await admin.getByRole('button', { name: 'Hide details' }).click();
  await expect(details).toHaveCount(0);
});
