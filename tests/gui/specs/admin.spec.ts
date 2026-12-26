// What a system administrator does to smeltr itself: bring workers in and take them out, see what each runs,
// configure the service, and hold its credentials. Each test drives the Admin and Status pages of a fleet of
// its own; the API only arranges what a test is not about.
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { test, expect, goto, settled, withKey, type Api } from '../fleet';
import { FakeModel, MODEL_KEY, request, say, summary } from '../model';
import {
  described,
  openAdmin,
  openWorkersTab,
  startWorkerFromLines,
  workerDetail,
  workerRow,
  workerRowOf,
} from '../moves/admin';
import { conversationLink, openAgent, openConversation } from '../moves/agent';
import { fullChain } from '../moves/certificates';
import { drag } from '../moves/docs';
import { issuedFor } from '../acme';
import { openSettings, routeFrom, showExceptions } from '../moves/routes';

test('an enrollment code minted under Enrollment codes brings a worker in', async ({
  admin,
  fleet,
  leader,
}) => {
  // S1
  await openAdmin(admin, 'Workers');
  await expect(admin.getByText('No worker has ever enrolled.')).toBeVisible();

  await openWorkersTab(admin, 'Enrollment codes');
  await admin.getByRole('button', { name: '+ Add enrollment code' }).click();
  const mint = admin.getByRole('dialog', { name: 'new enrollment code' });
  await expect(mint.getByLabel(/^Group/)).toHaveValue('default');
  await mint.getByRole('button', { name: 'Mint' }).click();

  await expect(admin.getByText('Copy this enrollment code now')).toBeVisible();
  await expect(admin.getByLabel('The address this worker will reach the leader at')).toHaveValue(
    leader.url,
  );
  const lines = await admin
    .locator('pre')
    .filter({ hasText: 'SMELTR_WORKER_ENROLLMENT_CODE=' })
    .innerText();
  expect(lines).toContain('SMELTR_WORKER_ENABLED=1');
  expect(lines).toContain('SMELTR_WORKER_GROUP=default');
  await admin.getByRole('button', { name: 'Done' }).click();

  const code = admin.getByRole('row').filter({ hasText: 'permanent' });
  await expect(code.getByRole('cell', { name: '0 of 1' })).toBeVisible();

  startWorkerFromLines(fleet, 'gui-enrolled', lines);

  await openWorkersTab(admin, 'Workers');
  const row = await workerRow(admin, 'gui-enrolled', 'Heartbeating');
  await expect(row.getByRole('cell', { name: 'default', exact: true }).first()).toBeVisible();
  await openWorkersTab(admin, 'Enrollment codes');
  await expect(code.getByRole('cell', { name: /1 of 1.*gui-enrolled/ })).toBeVisible();
  await expect(code.getByRole('cell', { name: 'spent out' })).toBeVisible();
});

test('an enrollment code withdrawn under Enrollment codes is no longer offered', async ({
  admin,
}) => {
  // S1
  await openAdmin(admin, 'Workers');
  await openWorkersTab(admin, 'Enrollment codes');
  await admin.getByRole('button', { name: '+ Add enrollment code' }).click();
  await admin
    .getByRole('dialog', { name: 'new enrollment code' })
    .getByRole('button', { name: 'Mint' })
    .click();
  await admin.getByRole('button', { name: 'Done' }).click();

  const code = admin.getByRole('row').filter({ hasText: 'permanent' });
  await code.getByRole('button', { name: 'Withdraw' }).click();
  await admin
    .getByRole('dialog', { name: 'withdraw enrollment code' })
    .getByRole('button', { name: 'Withdraw' })
    .click();
  // A code withdrawn before it brought anybody in has nothing left to show.
  await expect(code).toHaveCount(0);
  await expect(
    admin.getByText('No enrollment code is waiting to be used, and none has brought a worker in.'),
  ).toBeVisible();
});

test('a revoked worker is shown revoked, and once removed it leaves the list', async ({
  admin,
  fleet,
  leader,
  api,
}) => {
  // S2
  await fleet.startWorker(leader, api, 'default', 'w-revoke');
  await openAdmin(admin, 'Workers');
  const row = await workerRow(admin, 'w-revoke', 'Heartbeating');

  // A worker that is still heartbeating is not offered for removal.
  await admin.getByRole('button', { name: 'More actions for w-revoke' }).click();
  await expect(admin.getByRole('button', { name: 'Revoke', exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Remove', exact: true })).toHaveCount(0);
  await admin.getByRole('button', { name: 'Revoke', exact: true }).click();
  await admin
    .getByRole('dialog', { name: 'revoke worker' })
    .getByRole('button', { name: 'Revoke' })
    .click();
  await expect(row.getByRole('cell', { name: 'Revoked', exact: true })).toBeVisible();

  // A revoked worker is removed at once: its last heartbeat, still recent, came before the revocation.
  await admin.getByRole('button', { name: 'More actions for w-revoke' }).click();
  await expect(admin.getByRole('button', { name: 'Remove', exact: true })).toBeVisible();
  await expect(admin.getByRole('button', { name: 'Revoke', exact: true })).toHaveCount(0);
  await admin.getByRole('button', { name: 'Remove', exact: true }).click();
  await admin
    .getByRole('dialog', { name: 'remove worker' })
    .getByRole('button', { name: 'Remove' })
    .click();
  await expect(workerRowOf(admin, 'w-revoke')).toHaveCount(0);
  await admin.reload();
  await expect(workerRowOf(admin, 'w-revoke')).toHaveCount(0);
  // The enrollment code still says whom it brought in; the worker itself is in no list.
  await openWorkersTab(admin, 'Enrollment codes');
  await expect(admin.getByRole('cell', { name: /1 of 1.*w-revoke/ })).toBeVisible();

  // On a phone a row wraps onto lines of its own, and each cell names its column.
  await admin.setViewportSize({ width: 400, height: 800 });
  const used = admin.getByRole('cell', { name: /1 of 1.*w-revoke/ });
  await expect
    .poll(() => used.evaluate((td) => getComputedStyle(td, '::before').content))
    .toContain('Used');
});

test("the Cluster page shows each worker's deployed commit and what it does offline", async ({
  admin,
  fleet,
  leader,
  api,
}) => {
  // S3
  // A deploy that moves the default group, so its workers have a commit to report.
  const branch = 'rename-default';
  await api.put(`/api/worker-groups/default?branch=${branch}`, { name: 'Default fleet' });
  await api.openChange(branch, 'Rename the default group');
  const head: string = (await api.deploy(branch)).head;

  await fleet.startWorker(leader, api, 'default', 'w-stops', {
    SMELTR_WORKER_STOP_AFTER_UNREACHABLE_SECS: '45',
  });
  await fleet.startWorker(leader, api, 'default', 'w-keeps');

  let detail = await workerDetail(admin, 'w-stops');
  await expect(described(detail, 'Offline policy')).toHaveText('45s');
  await expect(described(detail, 'Commit')).toHaveText(head.slice(0, 7), { timeout: 60_000 });
  await expect(described(detail, 'Group')).toHaveText('default');

  detail = await workerDetail(admin, 'w-keeps');
  await expect(described(detail, 'Offline policy')).toHaveText('never');
  await expect(described(detail, 'Commit')).toHaveText(head.slice(0, 7), { timeout: 60_000 });
});

test('the session deadlines are changed under System, and an impossible pair is refused', async ({
  admin,
}) => {
  // S6
  await openAdmin(admin, 'System');
  await admin.getByRole('link', { name: 'Sessions', exact: true }).click();
  const idle = admin.getByLabel('Idle timeout');
  const absolute = admin.getByLabel('Maximum session age');
  await expect(idle).toBeVisible();
  const maximum = await absolute.inputValue();

  // Longer than the maximum age, in whichever unit the form shows each.
  await idle.fill(String(Number(maximum) * 100_000));
  await expect(admin.getByRole('alert')).toHaveText(
    'An idle timeout longer than the maximum session age could never be reached.',
  );
  await expect(admin.getByRole('button', { name: 'Save sessions' })).toBeDisabled();
  await admin.getByRole('button', { name: 'Discard' }).click();

  await idle.fill('17');
  await admin.getByRole('button', { name: 'Save sessions' }).click();
  await expect(admin.getByRole('status')).toHaveText(
    'saved -- these apply to every session on the next request it makes',
  );

  await admin.reload();
  await expect(admin.getByLabel('Idle timeout')).toHaveValue('17');
});

test('log levels under System → Logging name a class, a class and a type, or a service, and Logs filters by them', async ({
  admin,
  api,
  leader,
}) => {
  await openAdmin(admin, 'System');
  await admin.getByRole('link', { name: 'Logging', exact: true }).click();
  const add = admin.getByRole('button', { name: 'Add', exact: true });
  const named = admin.getByLabel('class or service');

  await named.selectOption('class:sources');
  await add.click();
  await named.selectOption('class:store');
  await admin.getByLabel('type', { exact: true }).fill('Statement-Ran');
  await expect(add).toBeDisabled();
  await add.hover({ force: true });
  await expect(admin.locator('#why-disabled')).toHaveText(
    'A type is lower-case letters, digits and underscores.',
  );
  await admin.getByLabel('type', { exact: true }).fill('statement_ran');
  await admin.getByLabel('level', { exact: true }).selectOption('warn');
  await add.click();
  await named.selectOption('service:kafka');
  await admin.getByLabel('level', { exact: true }).selectOption('debug');
  await add.click();
  await admin.getByRole('button', { name: 'Save log levels' }).click();
  await expect(admin.getByRole('status')).toHaveText('saved');

  const saved = (await api.get('/api/settings/log-levels')).levels.overrides;
  expect(saved).toEqual([
    { class: 'sources', level: 'trace' },
    { class: 'store', type: 'statement_ran', level: 'warn' },
    { service: 'kafka', level: 'debug' },
  ]);
  await admin.reload();
  await expect(admin.getByRole('cell', { name: 'class store, type statement_ran' })).toBeVisible();
  await expect(admin.getByLabel('level for kafka')).toHaveValue('debug');

  await goto(admin, leader, '#/status/logs');
  const search = admin.getByRole('combobox', { name: 'Search the logs' });
  await search.fill('type:moved');
  await search.press('Enter');
  await expect(admin).toHaveURL(/type=moved&typeExact=true/);
  const rows = admin.getByRole('row').filter({ hasText: 'the fleet was deployed to a commit' });
  await expect(rows.first()).toBeVisible();
  await expect(
    admin.getByRole('row').filter({ hasText: 'an audited action was recorded' }),
  ).toHaveCount(0);
  // A class in the about column narrows to it too, in the box's terms.
  await rows.first().getByRole('button', { name: 'deploy', exact: true }).click();
  await expect(search).toHaveValue('class:deploy type:moved');
  await expect(admin).toHaveURL(/class=deploy/);
});

test('the leader certificate is the certificate leader in the list', async ({ admin }) => {
  // S6
  await openAdmin(admin, 'System');
  await admin
    .getByRole('navigation', { name: 'System settings' })
    .getByRole('link', { name: 'Leader certificate', exact: true })
    .click();
  await expect(admin.getByRole('heading', { name: /Current authority/ })).toBeVisible();
  await expect(admin.getByRole('link', { name: 'Download ca.pem' })).toBeVisible();
  const served = admin.getByRole('region', { name: /^Leader certificate/ });
  // The page shortens a fingerprint to its two ends, which is what a person compares, as RFC 5425 writes one.
  await expect(
    served.getByText(/^sha-256:[0-9A-F]{2}(:[0-9A-F]{2}){3}…[0-9A-F]{2}(:[0-9A-F]{2}){2}\b/),
  ).toBeVisible();

  await served.getByRole('button', { name: 'About Leader certificate' }).click();
  await expect(served).toContainText(
    'This leader issued it under the current authority and renews it on its own.',
  );
  await expect(served.getByRole('button', { name: /^Issue/ })).toHaveCount(0);

  await openAdmin(admin, 'Certificates');
  await expect(
    admin.getByRole('cell', { name: /^leader in use by the leader issued$/ }),
  ).toBeVisible();
  const row = admin
    .getByRole('row')
    .filter({ has: admin.getByRole('cell', { name: /^leader in use by the leader/ }) });
  await expect(row.getByRole('button', { name: 'Delete' })).toHaveCount(0);
});

test('System and Cluster show the build each machine runs', async ({
  admin,
  fleet,
  leader,
  api,
}) => {
  // S7
  const info = await api.get('/api/system');
  const shown: string = info.release ?? info.smeltrVersion;
  expect(shown).toBeTruthy();

  await openAdmin(admin, 'System');
  const general = admin.getByRole('form', { name: 'General' });
  await expect(general.getByRole('heading', { name: 'Version' })).toBeVisible();
  await expect(general.getByText(shown, { exact: true })).toBeVisible();

  await fleet.startWorker(leader, api, 'default', 'w-build');
  const detail = await workerDetail(admin, 'w-build');
  await expect(described(detail, 'Version')).toContainText(shown);
  await expect(described(detail, 'Disk')).toContainText('free of');
  await expect(described(detail, 'Connections')).toContainText(/^up to [\d,]+$/);
});

test('a secret is set once, checked without being shown, and never read back', async ({
  admin,
  api,
}) => {
  // S8
  const value = 'gui-secret-value-6d1f0e';
  await openAdmin(admin, 'Secrets');
  await expect(admin.getByText('No secrets declared yet.')).toBeVisible();

  await admin.getByRole('button', { name: '+ Add secret' }).click();
  const add = admin.getByRole('dialog', { name: 'new secret' });
  await add.getByRole('textbox', { name: /^Name\b/ }).fill('es-ingest-key');
  await add.getByLabel('value', { exact: true }).fill(value);
  await add.getByRole('textbox', { name: 'Description' }).fill('the ingest key');
  await add.getByRole('button', { name: 'Add' }).click();

  const row = admin.getByRole('row').filter({ hasText: 'es-ingest-key' });
  await expect(row.getByRole('cell', { name: 'v1', exact: true })).toBeVisible();
  await expect(row.getByRole('cell', { name: /^nothing/ })).toBeVisible();

  await row.getByRole('button', { name: 'Check' }).click();
  const candidate = admin.getByLabel('the value you think is stored', { exact: true });
  await candidate.fill('a-different-value');
  await admin.getByRole('button', { name: 'Check', exact: true }).last().click();
  await expect(admin.getByText('That does not match.')).toBeVisible();
  await candidate.fill(value);
  await admin.getByRole('button', { name: 'Check', exact: true }).last().click();
  await expect(admin.getByText('That matches what is stored.')).toBeVisible();

  // Neither the page nor anything the leader answers carries the value.
  await admin.reload();
  await expect(row).toBeVisible();
  expect(await admin.content()).not.toContain(value);
  expect(JSON.stringify(await api.get('/api/secrets').then((a) => a.secrets))).not.toContain(value);
});

test('rotating a secret points what uses it at the new version, and deploying it runs that', async ({
  admin,
  api,
}) => {
  // S8
  await api.post('/api/secrets', {
    name: 'es-key',
    custody: 'leader-stored',
    description: 'the ingest key',
    value: 'first-value',
  });
  const using = 'use-es-key';
  await api.put(`/api/areas/default/destinations?branch=${using}`, [
    {
      id: 'es-out',
      type: 'elasticsearch',
      url: 'http://127.0.0.1:9',
      defaultIndex: 'logs',
      auth: { secret: 'es-key', version: 1 },
    },
  ]);
  await api.openChange(using, 'Send to Elasticsearch');
  await api.deploy(using);

  await openAdmin(admin, 'Secrets');
  const row = admin.getByRole('row').filter({ hasText: 'es-key' });
  await expect(row.getByRole('cell', { name: 'v1', exact: true })).toHaveCount(2);

  await row.getByRole('button', { name: 'New value' }).click();
  await admin.getByLabel('the new value', { exact: true }).fill('second-value');
  await admin.getByRole('button', { name: 'Store', exact: true }).click();
  await expect(
    admin.getByText(
      'Stored, and pointed 1 reference across default at it. It deploys when the change does.',
    ),
  ).toBeVisible();
  // The change goes on the branch already in hand, which the page names.
  const note = await admin.getByText(/Current branch: /).innerText();
  const rotating = /Current branch:\s*(\S+)\.$/.exec(note.trim())![1];
  await expect(row.getByRole('cell', { name: 'v2', exact: true })).toBeVisible();
  await expect(row.getByText('stored, not deployed')).toBeVisible();

  // Storing the value opened the change; deploying it is the ordinary change flow, which other stories drive.
  await api.deploy(rotating);

  await admin.reload();
  await expect(row.getByRole('cell', { name: 'v2', exact: true })).toHaveCount(2);
  await expect(row.getByText('stored, not deployed')).toHaveCount(0);
});

test('a new value for a secret nothing names asks for no branch and drafts no change', async ({
  admin,
  api,
}) => {
  // S8
  await api.post('/api/secrets', {
    name: 'spare-key',
    custody: 'leader-stored',
    description: '',
    value: 'first-value',
  });
  // On main, where an edit would ask for a branch.
  await admin.evaluate(() => localStorage.setItem('smeltr-branch', 'main'));
  await openAdmin(admin, 'Secrets');
  await admin.reload();
  const row = admin.getByRole('row').filter({ hasText: 'spare-key' });

  await row.getByRole('button', { name: 'New value' }).click();
  await admin.getByLabel('the new value', { exact: true }).fill('second-value');
  await admin.getByRole('button', { name: 'Store', exact: true }).click();
  await expect(admin.getByText('Stored. Nothing references it yet.')).toBeVisible();
  await expect(row.getByRole('cell', { name: 'v2', exact: true })).toBeVisible();
  await expect(admin.getByRole('dialog', { name: 'branch required' })).toHaveCount(0);
  expect((await api.get('/api/branches')).branches).toEqual([]);
});

test('a receiver names a certificate from the list, and replacing the certificate changes no receiver', async ({
  admin,
  api,
  fleet,
  leader,
}) => {
  const pki = fleet.externalPki();
  await api.post('/api/certificates', {
    kind: 'supplied',
    name: 'receiver-tls',
    description: '',
    certificate: fullChain(pki),
    privateKey: pki.privateKey,
  });
  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [
      {
        id: 'firewalls',
        type: 'socketReceiver',
        framing: 'syslog',
        port: 6514,
        allowFrom: ['10.0.0.0/8'],
      },
    ],
  });
  const sources = async () => (await api.get('/api/areas/shared?branch=work')).config.sources;

  await goto(admin, leader, '#/build/sources');
  await openSettings(admin, 'firewalls');
  await admin.getByRole('button', { name: /^TLS\b/ }).click();
  const certificate = admin.getByRole('combobox', { name: /^server certificate/ });
  await expect(
    admin.getByText('With none, traffic is received unencrypted.', { exact: false }),
  ).toBeVisible();
  await certificate.selectOption('receiver-tls');
  await expect(admin.getByText(/localhost, 127\.0\.0\.1 · expires/)).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('receiver-certificate.png') });
  await admin.getByRole('button', { name: 'Save', exact: true }).click();
  await expect.poll(sources).toEqual([
    {
      id: 'firewalls',
      type: 'socketReceiver',
      framing: 'syslog',
      port: 6514,
      allowFrom: ['10.0.0.0/8'],
      certificate: 'receiver-tls',
    },
  ]);

  // A worker presents the newest version, so the receiver names the certificate by name alone.
  await openAdmin(admin, 'Certificates');
  const row = admin.getByRole('row').filter({ hasText: 'receiver-tls' });
  await row.getByRole('button', { name: 'Replace' }).click();
  const replace = admin.getByRole('dialog', { name: /^replace / });
  await replace.getByRole('textbox', { name: 'Certificate', exact: true }).fill(fullChain(pki));
  await replace.getByRole('textbox', { name: 'Private key' }).fill(pki.privateKey);
  await replace.getByRole('button', { name: 'Replace', exact: true }).click();
  await expect(replace).toBeHidden();
  const versions = async () =>
    (await api.get('/api/certificates').then((a) => a.certificates)).find(
      (c: { name: string }) => c.name === 'receiver-tls',
    ).versions.length;
  await expect.poll(versions).toBe(2);
  await admin.screenshot({ path: test.info().outputPath('certificate-replaced.png') });
  expect((await sources())[0].certificate).toBe('receiver-tls');
});

test('a new version without a purpose the newest has is refused', async ({ admin, api }) => {
  const server = issuedFor(['events.example.com'], 'server');
  await api.post('/api/certificates', {
    kind: 'supplied',
    name: 'events-tls',
    description: '',
    certificate: fullChain(server),
    privateKey: server.privateKey,
  });

  await openAdmin(admin, 'Certificates');
  const row = admin.getByRole('row').filter({ hasText: 'events-tls' });
  await expect(row.getByRole('cell', { name: 'Server', exact: true })).toBeVisible();
  await row.getByRole('button', { name: 'Replace' }).click();
  const replace = admin.getByRole('dialog', { name: /^replace / });
  const client = issuedFor(['events.example.com'], 'client');
  await replace.getByRole('textbox', { name: 'Certificate', exact: true }).fill(fullChain(client));
  await replace.getByRole('textbox', { name: 'Private key' }).fill(client.privateKey);
  await replace.getByRole('button', { name: 'Replace', exact: true }).click();
  await expect(
    replace.getByText('"events-tls" is usable as a server certificate, and this version is not.', {
      exact: false,
    }),
  ).toBeVisible();
  await admin.screenshot({ path: test.info().outputPath('certificate-refused.png') });
  const versions = (await api.get('/api/certificates').then((a) => a.certificates)).find(
    (c: { name: string }) => c.name === 'events-tls',
  ).versions.length;
  expect(versions).toBe(1);
});

test('the leader issues a certificate for the names given, and a receiver presents it', async ({
  admin,
  api,
  leader,
}) => {
  await goto(admin, leader, '#/admin/certificates');
  await admin.getByRole('button', { name: '+ Add certificate' }).click();
  const dialog = admin.getByRole('dialog', { name: 'new certificate' });
  await dialog.getByRole('button', { name: 'Issued by this leader' }).click();
  await dialog.getByRole('textbox', { name: 'Name' }).fill('receiver-tls');
  await dialog.getByRole('textbox', { name: 'Issued for' }).fill('receiver.example.com\n10.0.0.7');
  const validFor = dialog.getByRole('combobox', { name: /^Valid for/ });
  await expect(validFor).toHaveValue('365');
  await validFor.selectOption({ label: '2 years' });
  await admin.screenshot({ path: test.info().outputPath('certificate-issue.png') });
  await dialog.getByRole('button', { name: 'Add', exact: true }).click();

  const row = admin.getByRole('row').filter({ hasText: 'receiver-tls' });
  await expect(row.getByText('issued', { exact: true })).toBeVisible();
  await expect(row.getByText('receiver.example.com, 10.0.0.7')).toBeVisible();
  await expect(row.getByRole('cell', { name: 'Server and client', exact: true })).toBeVisible();
  await expect(row.getByRole('button', { name: 'Replace' })).toHaveCount(0);
  await admin.screenshot({ path: test.info().outputPath('certificate-issued.png') });
  const listed = (await api.get('/api/certificates').then((a) => a.certificates)) as {
    name: string;
    kept?: string;
    chain: { notBeforeMillis: number; notAfterMillis: number }[];
  }[];
  const issued = listed.find((c) => c.name === 'receiver-tls');
  expect(issued?.kept).toBe('issued');
  const leaf = issued!.chain[0];
  expect(Math.floor((leaf.notAfterMillis - leaf.notBeforeMillis) / 86_400_000)).toBe(730);

  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [{ id: 'hook', type: 'httpReceiver', port: 8088, tokens: { ci: 'HOOK_TOKEN' } }],
  });
  await goto(admin, leader, '#/build/sources');
  await openSettings(admin, 'hook');
  await admin.getByRole('button', { name: /^TLS\b/ }).click();
  await admin.getByRole('combobox', { name: /^server certificate/ }).selectOption('receiver-tls');
  await expect(admin.getByText(/receiver\.example\.com, 10\.0\.0\.7/)).toBeVisible();
});

test('the git remote form takes an http or https URL, and warns about a credential in plain text', async ({
  admin,
}) => {
  // G5
  await openAdmin(admin, 'System');
  await admin.getByRole('link', { name: 'Git remote', exact: true }).click();
  const url = admin.getByRole('textbox', { name: /^URL\b/ });
  const save = admin.getByRole('button', { name: 'Save' });

  await url.fill('git@git.example.com:team/config.git');
  await url.blur();
  await expect(admin.getByRole('alert')).toHaveText('URL needs to start with http:// or https://');
  await expect(save).toBeDisabled();

  await url.fill('http://bot:pw@git.example.com/team/config.git');
  await expect(admin.getByRole('status').filter({ hasText: 'unencrypted' })).toHaveText(
    'Its credentials will cross the network unencrypted. Put the user and password in the user and token fields instead of the URL.',
  );
  await expect(save).toBeEnabled();

  await url.fill('https://git.example.com/team/config.git');
  await expect(admin.getByText('unencrypted')).toHaveCount(0);
  await expect(save).toBeEnabled();
});

test('disconnecting the git remote asks first', async ({ admin }) => {
  await openAdmin(admin, 'System');
  await admin.getByRole('link', { name: 'Git remote', exact: true }).click();
  await admin
    .getByRole('textbox', { name: /^URL\b/ })
    .fill('https://git.example.com/team/config.git');
  await admin.getByRole('button', { name: 'Save' }).click();
  const disconnect = admin.getByRole('button', { name: 'Disconnect' });
  const dialog = admin.getByRole('dialog');

  await disconnect.click();
  await expect(dialog).toContainText('forgets its token');
  await dialog.getByRole('button', { name: 'Cancel' }).click();
  await expect(admin.getByRole('textbox', { name: /^URL\b/ })).toHaveValue(
    'https://git.example.com/team/config.git',
  );

  await disconnect.click();
  await dialog.getByRole('button', { name: 'Disconnect' }).click();
  await expect(disconnect).toHaveCount(0);
  await expect(admin.getByRole('textbox', { name: /^URL\b/ })).toHaveValue('');
});

/** A webhook on this host that answers 200 and keeps each request it takes. */
async function webhook(): Promise<{
  url: string;
  took: { headers: http.IncomingHttpHeaders; body: string }[];
  stop: () => Promise<void>;
}> {
  const took: { headers: http.IncomingHttpHeaders; body: string }[] = [];
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (chunk) => (body += chunk));
    req.on('end', () => {
      took.push({ headers: req.headers, body });
      res.writeHead(200).end();
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return {
    url: `http://127.0.0.1:${port}/hook`,
    took,
    stop: () => new Promise((resolve) => server.close(() => resolve())),
  };
}

test('a webhook added under System → Alerts takes a test, the issues ticked for it, and a mute', async ({
  admin,
  api,
}) => {
  // S13, S15, S16
  const hook = await webhook();
  try {
    await openAdmin(admin, 'System');
    await admin.getByRole('link', { name: 'Alerts', exact: true }).click();
    await admin.getByRole('button', { name: '+ Webhook' }).click();
    const dialog = admin.getByRole('dialog', { name: 'Add a webhook' });
    await dialog.getByRole('textbox', { name: /^Name\b/ }).fill('Paging');
    const url = dialog.getByRole('textbox', { name: /^URL\b/ });
    await url.fill('localhost:8000');
    await url.blur();
    await expect(dialog.getByText('URL needs to start with http:// or https://')).toBeVisible();
    await expect(dialog.getByRole('button', { name: 'Add' })).toBeDisabled();
    await url.fill(hook.url);
    await dialog.getByRole('textbox', { name: 'Header name' }).fill('X-Hook-Secret');
    await dialog.getByRole('textbox', { name: 'header value' }).fill('s3cr3t');
    await dialog.getByRole('button', { name: 'Send test' }).click();
    await expect(dialog.getByRole('status')).toHaveText('✓ Test sent. 127.0.0.1 answered 200.');
    expect(hook.took[0].headers['x-hook-secret']).toBe('s3cr3t');
    expect(JSON.parse(hook.took[0].body).status).toBe('test');
    await dialog.getByRole('button', { name: 'Add' }).click();
    await expect(dialog).toBeHidden();

    // Only the column heads are uppercase; the issue names down the side are row heads and stay in body text.
    const ticks = admin.getByRole('form', { name: 'What each channel gets' });
    await expect(ticks.getByRole('columnheader', { name: 'Issue' })).toHaveCSS(
      'text-transform',
      'uppercase',
    );
    await expect(ticks.getByRole('rowheader', { name: 'Worker silent' })).toHaveCSS(
      'text-transform',
      'none',
    );
    await admin.getByRole('checkbox', { name: 'Paging: Worker silent' }).check();
    await expect(admin.getByRole('checkbox', { name: 'Paging: Workers' })).toHaveJSProperty(
      'indeterminate',
      true,
    );
    await admin.getByRole('checkbox', { name: 'Paging: Pipelines' }).check();
    await expect(
      admin.getByRole('checkbox', { name: 'Paging: Field no longer arriving' }),
    ).toBeChecked();
    await admin
      .getByRole('form', { name: 'What each channel gets' })
      .getByRole('button', { name: 'Save' })
      .click();
    await expect
      .poll(async () => (await api.get('/api/settings/alerts')).settings.channels[0].conditions)
      .toEqual([
        'workerSilent',
        'deployFailsTests',
        'deployBreaksSchemas',
        'declaredFieldFailing',
        'declaredFieldGone',
      ]);
    const saved = (await api.get('/api/settings/alerts')).settings.channels[0];
    expect(saved.secretSet).toBe(true);
    expect(JSON.stringify(saved)).not.toContain('s3cr3t');

    await admin.getByRole('button', { name: 'Mute…' }).click();
    const mute = admin.getByRole('dialog', { name: 'Mute Paging' });
    await mute.getByRole('radio', { name: '1 hour' }).check();
    await mute.getByRole('button', { name: 'Mute', exact: true }).click();
    await expect(admin.getByText(/^Muted until /)).toBeVisible();
    await admin.getByRole('button', { name: 'Unmute' }).click();
    await expect(admin.getByText(/^Muted until /)).toHaveCount(0);
  } finally {
    await hook.stop();
  }
});

// S10
test.fixme('System → License shows the bytes this leader read this year', async () => {
  // The yearly total is not built yet.
});

/** Turn AI agents on over the API, for a test that is not about it, against `model`: one in this process the
 * test keeps running, or one that answers only this. */
async function agentsOn(api: Api, model?: FakeModel) {
  const endpoint = model ?? (await FakeModel.start());
  try {
    await api.put('/api/settings/agent', {
      enabled: true,
      provider: 'anthropic',
      endpoint: endpoint.base,
      model: 'claude-opus-5-5',
      apiKey: MODEL_KEY,
    });
  } finally {
    if (!model) await endpoint.stop();
  }
}

test('a field a person tabs to stops above the Save bar riding on the agent panel', async ({
  admin,
  api,
  leader,
}) => {
  await agentsOn(api);
  await api.put('/api/areas/shared/sources-and-routes?branch=work', {
    sources: [{ id: 'own-metrics', type: 'metrics', bucketSeconds: 1 }],
  });
  await goto(admin, leader, '#/build/routes');
  await admin.reload();
  await admin.getByRole('button', { name: 'Agent panel', exact: true }).click();
  await expect(admin.getByRole('complementary', { name: 'Agent' })).toBeVisible();
  await admin.setViewportSize({ width: 390, height: 844 });
  await routeFrom(admin, 'own-metrics');
  await expect(admin.getByText('a route from own-metrics names no pipeline')).toBeVisible();
  await showExceptions(admin, admin.locator('.box.pipe'));
  await admin.evaluate(() => window.scrollTo(0, 0));
  const exceptions = admin.getByRole('button', { name: /^Exceptions/ });
  // Brought only as far into view as it takes, as a person tabbing down the page brings it.
  await exceptions.evaluate((e) => e.scrollIntoView({ block: 'nearest' }));
  // The bar is held over the panel, so the field stops above both: within the pixel a whole-pixel scroll rounds off.
  const field = (await exceptions.boundingBox())!;
  const bar = (await admin.locator('.save-bar').boundingBox())!;
  expect(field.y + field.height).toBeLessThan(bar.y + 1);
});

test('a list of conversations that answers late leaves the one just started open in the agent panel', async ({
  admin,
  api,
  leader,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    // The first list is read before the conversation starts, and answers after it.
    let answer = () => {};
    let read = () => {};
    const held = new Promise<void>((done) => (read = done));
    const started = new Promise<void>((done) => (answer = done));
    await admin.route(
      '**/api/agent/conversations',
      async (route) => {
        const listed = await route.fetch();
        read();
        await started;
        await route.fulfill({ response: listed });
      },
      { times: 1 },
    );
    await goto(admin, leader, '#/admin/secrets');
    await admin.reload();
    await admin.getByRole('button', { name: 'Agent panel', exact: true }).click();
    const agent = admin.getByRole('complementary', { name: 'Agent' });
    model.answer([say('Three are deployed.')]);
    const box = agent.getByRole('textbox', { name: 'Message' });
    await box.fill('Which sources are deployed?');
    await held;
    await box.press('Enter');
    await expect(agent.getByText('Three are deployed.')).toBeVisible();
    const late = admin.waitForEvent('requestfinished', (r) =>
      r.url().endsWith('/api/agent/conversations'),
    );
    answer();
    await late;
    await settled(admin);
    await expect(agent.getByText('Three are deployed.')).toBeVisible();
    await expect(agent.getByRole('combobox', { name: 'Conversation' })).not.toHaveValue('');
  } finally {
    await model.stop();
  }
});

test('beneath the docs on a narrow window, the agent panel answers and says why a button is off', async ({
  admin,
  api,
  leader,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    await admin.setViewportSize({ width: 800, height: 1000 });
    await goto(admin, leader, '#/admin/secrets');
    await admin.reload();
    await admin.getByRole('button', { name: 'Agent panel', exact: true }).click();
    await admin.getByRole('button', { name: 'Docs', exact: true }).click();
    await expect(admin.getByRole('button', { name: /^Branch: / })).toBeHidden();
    const agent = admin.getByRole('complementary', { name: 'Agent' });
    const box = agent.getByRole('textbox', { name: 'Message' });
    model.answer([say('Three are deployed.')]);
    await box.fill('Which sources are deployed?');
    await box.press('Enter');
    await expect(agent.getByText('Three are deployed.')).toBeVisible();

    const answer = model.hold(1);
    await box.fill('And destinations?');
    await box.press('Enter');
    await agent.getByRole('button', { name: /^Context / }).click();
    const summarize = agent.getByRole('button', { name: 'Summarize now' });
    await expect(summarize).toBeDisabled();
    await summarize.hover();
    await expect(admin.locator('#why-disabled')).toBeVisible();
    answer();
  } finally {
    await model.stop();
  }
});

test('the agent panel drags taller within limits, and keeps its height', async ({
  admin,
  api,
  leader,
}) => {
  await agentsOn(api);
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

test("Single sign-on's Issuer URL says what is wrong once it is left", async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin/accounts/oidc');
  const issuer = admin.getByRole('textbox', { name: /^Issuer URL\b/ });
  const noScheme = admin.getByText('Issuer URL needs to start with http:// or https://');
  await issuer.fill('idp.example.com');
  // Still being written in, the field says nothing.
  await expect(noScheme).toBeHidden();
  await issuer.blur();
  await expect(noScheme).toBeVisible();
  await issuer.fill('https://idp.example.com');
  await expect(noScheme).toBeHidden();
});

test('AI agents turned on under System offer the agent screens', async ({ admin }) => {
  // S12
  const model = await FakeModel.start();
  try {
    await admin.getByRole('button', { name: /^signed in as / }).click();
    await expect(admin.getByRole('button', { name: 'Sign out' })).toBeVisible();
    await expect(admin.getByRole('button', { name: 'My agent' })).toHaveCount(0);
    await admin.keyboard.press('Escape');

    await openAdmin(admin, 'System');
    await admin.getByRole('link', { name: 'AI agents', exact: true }).click();
    await admin.getByRole('switch', { name: 'AI agents enabled' }).check();
    await expect(admin.getByRole('alert')).toHaveText('Turning AI agents on needs: API key.');
    const endpoint = admin.getByRole('textbox', { name: /^Endpoint URL\b/ });
    const noScheme = admin.getByText('Endpoint URL needs to start with http:// or https://');
    await endpoint.fill('localhost:8000');
    // Still being written in, the field says nothing.
    await expect(noScheme).toBeHidden();
    await endpoint.blur();
    await expect(noScheme).toBeVisible();
    await endpoint.fill(model.base);
    await expect(noScheme).toBeHidden();
    await admin.getByRole('textbox', { name: 'API key', exact: true }).fill('sk-wrong');
    await expect(admin.getByText('Saving asks the endpoint for a short answer')).toBeVisible();
    await admin.getByRole('button', { name: 'Save', exact: true }).click();
    await expect(admin.getByRole('alert')).toContainText('answered 401: invalid x-api-key');

    await admin.getByRole('textbox', { name: 'API key', exact: true }).fill(MODEL_KEY);
    await admin.getByRole('button', { name: 'Save', exact: true }).click();
    await expect(admin.getByRole('button', { name: 'replace the API key' })).toBeVisible();

    await admin.getByRole('button', { name: /^signed in as / }).click();
    await expect(admin.getByRole('button', { name: 'My agent' })).toBeVisible();
    await expect(admin.getByRole('button', { name: 'Agent', exact: true })).toHaveCount(0);
  } finally {
    await model.stop();
  }
});

test('a key account made under Accounts calls with its key until the key is revoked', async ({
  admin,
  api,
  leader,
}) => {
  // S5
  await api.put('/api/roles/smeltr-readers', { areas: { shared: 'viewer' } });
  await openAdmin(admin, 'Accounts');

  await admin.getByRole('button', { name: '+ Add account' }).click();
  const dialog = admin.getByRole('dialog', { name: 'new account' });
  await dialog.getByRole('button', { name: 'Key' }).click();
  await dialog.getByRole('textbox', { name: /^Display name\b/ }).fill('nightly export');
  await dialog.getByRole('checkbox', { name: 'smeltr-readers' }).check();
  await dialog.getByRole('button', { name: 'Add' }).click();
  const row = admin.getByRole('row').filter({ hasText: 'nightly export' });
  await expect(row.getByText('smeltr-readers')).toBeVisible();
  await expect(row.getByRole('cell', { name: 'Key', exact: true })).toBeVisible();

  await admin.getByRole('button', { name: '+ New key' }).click();
  await admin.getByRole('textbox', { name: /^Label\b/ }).fill('ci');
  await admin.getByRole('button', { name: 'Create key' }).click();
  const handover = admin.locator('section.handover');
  await expect(handover.getByText('Copy the key below now: it is shown only once.')).toBeVisible();
  const key = (await handover.locator('.secret code').innerText()).trim();
  const wide = admin.viewportSize()!;
  await admin.setViewportSize({ width: 390, height: 844 });
  const overrun = await handover.evaluate((panel) => panel.scrollWidth - panel.clientWidth);
  expect(overrun).toBe(0);
  await admin.setViewportSize(wide);
  await handover.getByRole('button', { name: 'Done' }).click();
  await expect(handover).toHaveCount(0);

  expect(await withKey(leader, key, 'GET', '/api/areas/shared')).toBe(200);
  expect(await withKey(leader, key, 'GET', '/api/accounts')).toBe(403);
  await admin.reload();
  await admin
    .getByRole('row')
    .filter({ hasText: 'nightly export' })
    .getByRole('button', { name: 'Manage' })
    .click();
  const keyRow = admin
    .getByRole('table', { name: 'Keys' })
    .getByRole('row')
    .filter({ hasText: 'ci' });
  // Expires, then Last used.
  await expect(keyRow.getByRole('cell').nth(2)).toHaveText(/^in (3 months|89 days)$/);
  await expect(keyRow.getByRole('cell').nth(3)).toHaveText(/ago$/);

  await keyRow.getByRole('button', { name: 'Revoke' }).click();
  await admin
    .getByRole('dialog', { name: 'revoke key' })
    .getByRole('button', { name: 'Revoke key' })
    .click();
  await expect(admin.getByRole('status')).toHaveText('key revoked');
  await expect(admin.getByText('No keys.')).toBeVisible();
  expect(await withKey(leader, key, 'GET', '/api/areas/shared')).toBe(403);
});

test('a disabled account deleted under Accounts is gone, and its key with it', async ({
  admin,
  api,
  leader,
}) => {
  const made = await api.post('/api/accounts', { authSource: 'key', displayName: 'old export' });
  const { key } = await api.post(`/api/accounts/${made.id}/keys`, { label: 'ci' });
  await api.post('/api/accounts', { authSource: 'key', displayName: 'nightly export' });
  await api.call('PATCH', `/api/accounts/${made.id}`, { enabled: false });
  await openAdmin(admin, 'Accounts');

  const state = admin.getByRole('group', { name: 'Filter accounts by state' });
  await state.getByRole('button', { name: /^Disabled/ }).click();
  await expect(admin.getByRole('row').filter({ hasText: 'nightly export' })).toHaveCount(0);
  const row = admin.getByRole('row').filter({ hasText: 'old export' });
  await row.getByRole('button', { name: 'Manage' }).click();
  await admin.getByRole('button', { name: 'Delete account' }).click();
  const confirm = admin.getByRole('dialog', { name: 'delete account' });
  await expect(confirm).toContainText('This cannot be undone.');
  await confirm.getByRole('button', { name: 'Delete account' }).click();
  await expect(admin.getByRole('status')).toHaveText('account deleted');
  await expect(row).toHaveCount(0);

  await state.getByRole('button', { name: /^All/ }).click();
  await expect(admin.getByRole('row').filter({ hasText: 'nightly export' })).toBeVisible();
  const { accounts } = await api.get('/api/accounts');
  expect(accounts.some((a: { id: string }) => a.id === made.id)).toBe(false);
  expect(await withKey(leader, key, 'GET', '/api/areas/shared')).toBe(401);
});

test('a person sets what their agent may use from their name', async ({ admin, api }) => {
  // P8
  await agentsOn(api);
  await admin.reload();
  await admin.getByRole('button', { name: /^signed in as / }).click();
  await admin.getByRole('button', { name: 'My agent' }).click();
  await expect(admin.getByRole('heading', { name: 'My agent' })).toBeVisible();
  const permissions = admin.getByRole('form', { name: /^Permissions\b/ });
  await expect(admin.getByRole('combobox', { name: /^Every area\b/ })).toHaveValue('viewer');

  const save = permissions.getByRole('button', { name: 'Save', exact: true });
  await expect(save).toHaveCount(0);
  await admin.getByRole('combobox', { name: 'shared level' }).selectOption('editor');
  await save.click();
  await expect(save).toHaveCount(0);
  expect(await api.get('/api/me/agent-permissions')).toEqual({
    ok: true,
    errors: [],
    administrator: false,
    default: 'viewer',
    areas: { shared: 'editor' },
  });

  await admin.getByRole('checkbox', { name: 'Your agent is an administrator' }).check();
  await expect(admin.getByRole('combobox', { name: /^Every area\b/ })).toHaveCount(0);
  await save.click();
  await expect(save).toHaveCount(0);
  expect(await api.get('/api/me/agent-permissions')).toEqual({
    ok: true,
    errors: [],
    administrator: true,
    default: 'viewer',
    areas: { shared: 'editor' },
  });
});

test('an administrator lists the sites agents may read', async ({ admin, api, leader }) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    await goto(admin, leader, '#/admin/system/agents');
    await admin.reload();
    const sites = admin.getByRole('group', { name: /^Sites agents may read\b/ });
    const site = sites.getByRole('textbox', { name: 'site' });
    const save = admin.getByRole('button', { name: 'Save', exact: true });
    await sites.getByRole('button', { name: '+ site' }).click();
    await site.fill('https://docs.example.com/logs');
    await expect(admin.getByText('is not a valid host name')).toBeVisible();
    await expect(save).toBeDisabled();
    await sites.getByRole('button', { name: 'remove' }).click();
    await expect(site).toHaveCount(0);
    for (const name of ['Docs.Example.com', 'wiki']) {
      await sites.getByRole('button', { name: '+ site' }).click();
      await site.last().fill(name);
    }
    await save.click();
    await expect(save).toBeDisabled();
    await expect(site.first()).toHaveValue('docs.example.com');
    expect((await api.get('/api/settings/agent')).settings.sites).toEqual([
      'docs.example.com',
      'wiki',
    ]);
  } finally {
    await model.stop();
  }
});

test('an administrator instructs every agent, and a person adds instructions for their own', async ({
  admin,
  api,
  leader,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    await goto(admin, leader, '#/admin/system/agents');
    await admin.reload();
    const everyAgents = admin.getByRole('textbox', { name: /^For every agent\b/ });
    await everyAgents.fill('Map every source to ECS.');
    await admin.getByRole('button', { name: 'Save', exact: true }).click();
    // Discard is off while it saves too, so the page does not tell when the leader has them.
    await expect
      .poll(async () => (await api.get('/api/settings/agent')).settings.instructions)
      .toBe('Map every source to ECS.');

    await admin.getByRole('button', { name: /^signed in as / }).click();
    await admin.getByRole('button', { name: 'My agent' }).click();
    const instructions = admin.getByRole('form', { name: 'Instructions' });
    await expect(instructions.getByText('Map every source to ECS.')).toBeVisible();
    const save = instructions.getByRole('button', { name: 'Save', exact: true });
    await expect(save).toHaveCount(0);
    const own = instructions.getByRole('textbox', { name: /^Yours\b/ });
    await own.fill('é'.repeat(8 * 1024 + 1));
    await expect(instructions.getByText('16 KiB or less')).toBeVisible();
    await expect(save).toBeDisabled();
    await own.fill('Answer in French.');
    await save.click();
    await expect(save).toHaveCount(0);
    expect(await api.get('/api/me/agent-instructions')).toEqual({
      ok: true,
      errors: [],
      instructions: 'Answer in French.',
      administratorInstructions: 'Map every source to ECS.',
    });
  } finally {
    await model.stop();
  }
});

test('a summary the model writes part way through a turn is shown, and the agent carries on from it', async ({
  admin,
  api,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer(
      [request('GET', '/api/areas/shared/pipelines')],
      [summary('They asked what runs in shared.')],
      [say('Nothing runs in shared yet.')],
    );
    await admin.reload();
    await openAgent(admin);
    await admin.getByRole('textbox', { name: 'Message' }).fill('What runs in shared?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(admin.getByText('Nothing runs in shared yet.')).toBeVisible();
    await expect(admin.getByText(/^Summarized\./)).toBeVisible();
    // The summary stands in for what was said, and the last answer and its call's result are read after it.
    const [said, answered, result] = model.asked.at(-1)?.messages ?? [];
    expect(JSON.stringify(said)).toContain('They asked what runs in shared.');
    expect(JSON.stringify(said)).not.toContain('What runs in shared?');
    expect(JSON.stringify(answered)).toContain('tool_use');
    expect(JSON.stringify(result)).toContain('tool_result');
  } finally {
    await model.stop();
  }
});

test('while the agent answers, the page reads only the turns it does not hold yet', async ({
  admin,
  api,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer([request('GET', '/api/areas/shared/pipelines')], [say('Done looking.')]);
    // The first round's turns are kept while the second waits on the model.
    const release = model.hold(2);
    const since: number[] = [];
    admin.on('request', (r) => {
      const url = new URL(r.url());
      if (/^\/api\/agent\/conversations\/[^/]+$/.test(url.pathname))
        since.push(Number(url.searchParams.get('since')));
    });
    await admin.reload();
    await openAgent(admin);

    await admin.getByRole('textbox', { name: 'Message' }).fill('What pipelines do I have?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    const call = admin.getByRole('button', { name: /GET \/api\/areas\/shared\/pipelines/ });
    await expect(call).toContainText('200');
    // A read is made only once the one before it is answered, so the first slice read has landed.
    await expect.poll(() => since.filter((n) => n > 0).length).toBeGreaterThan(1);
    // The slice holds no answer, so the context the first round filled stays.
    await expect(admin.getByLabel(/^Context \d+% full$/)).toBeVisible();

    release();
    await expect(admin.getByText('Done looking.')).toBeVisible();
    // Each turn is shown once, however many reads it took.
    await expect(call).toHaveCount(1);
    await expect(admin.getByText('Done looking.')).toHaveCount(1);
  } finally {
    await model.stop();
  }
});

test('a read that a newer one overtook does not hide the turn the person just started', async ({
  admin,
  api,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer([say('First.')], [say('Second.')]);
    // The whole read made once the first turn ended waits until the second turn is shown running.
    let stale: (() => void) | undefined;
    let sliced = false;
    await admin.route('**/api/agent/conversations/*?since=*', async (route) => {
      const since = Number(new URL(route.request().url()).searchParams.get('since'));
      const answer = await route.fetch();
      if (since > 0) sliced = true;
      else if (sliced && !stale && !(await answer.json()).conversation.running) {
        await new Promise<void>((r) => (stale = r));
      }
      await route.fulfill({ response: answer });
    });
    await admin.reload();
    await openAgent(admin);

    const box = admin.getByRole('textbox', { name: 'Message' });
    const first = model.hold(1);
    await box.fill('One?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect.poll(() => sliced).toBe(true);
    first();
    await expect(admin.getByText('First.', { exact: true })).toBeVisible();
    await expect.poll(() => !!stale).toBe(true);

    const release = model.hold(1);
    await box.fill('Two?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(admin.getByRole('button', { name: 'Stop', exact: true })).toBeVisible();
    stale!();
    release();
    await expect(admin.getByText('Second.', { exact: true })).toBeVisible();
  } finally {
    await model.stop();
  }
});

test('a conversation that answers late leaves the new one started since open to a message', async ({
  admin,
  api,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer([say('First.')]);
    await admin.reload();
    await openAgent(admin);
    const box = admin.getByRole('textbox', { name: 'Message' });
    const release = model.hold(1);
    await box.fill('One?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(admin.getByRole('button', { name: 'Stop', exact: true })).toBeVisible();

    let answer = () => {};
    let read = () => {};
    const held = new Promise<void>((done) => (read = done));
    const started = new Promise<void>((done) => (answer = done));
    await admin.route('**/api/agent/conversations/*?since=*', async (route) => {
      const response = await route.fetch();
      read();
      await started;
      await route.fulfill({ response });
    });
    await held;
    await admin.getByRole('link', { name: 'New conversation' }).click();
    await expect(admin).toHaveURL(/#\/me\/agent$/);
    const late = admin.waitForEvent('requestfinished', (r) => r.url().includes('?since='));
    answer();
    await late;
    await settled(admin);
    await expect(box).toBeEnabled();
    release();
  } finally {
    await model.stop();
  }
});

test('a conversation opened from the list takes what is typed in it', async ({ admin, api }) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer([say('First.')]);
    // The page follows a new hash only once a box takes focus, or after a second. So a box filled right after a
    // conversation's link is clicked is the new conversation's, which the read then replaces, as on a slow page.
    await admin.addInitScript(() => {
      const add = window.addEventListener.bind(window);
      window.addEventListener = ((type: string, fn: EventListener, options?: never) => {
        if (type !== 'hashchange') return add(type, fn, options);
        add('hashchange', (e) => {
          let taken = false;
          const take = () => {
            if (taken) return;
            taken = true;
            fn(e);
          };
          add('focusin', take, { once: true });
          setTimeout(take, 1000);
        });
      }) as typeof window.addEventListener;
    });
    await admin.reload();
    await openAgent(admin);
    const box = admin.getByRole('textbox', { name: 'Message' });
    await box.fill('First question');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(admin.getByText('First.', { exact: true })).toBeVisible();
    await openAgent(admin);

    await openConversation(admin, 'First question');
    await box.fill('And then?');
    await expect(admin.getByRole('button', { name: 'Send', exact: true })).toBeEnabled();
  } finally {
    await model.stop();
  }
});

test('the agent is told the page a person asks from, and the conversation shows it', async ({
  admin,
  api,
  leader,
}) => {
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer([say('Nothing is failing.')]);
    await goto(admin, leader, '#/build/destinations');
    await admin.reload();
    await admin.getByRole('button', { name: 'Agent panel', exact: true }).click();
    const panel = admin.getByRole('complementary', { name: 'Agent' });
    const box = panel.getByRole('textbox', { name: 'Message' });
    await box.fill('Why is this failing?');
    await box.press('Enter');
    await expect(panel.getByText('Nothing is failing.')).toBeVisible();
    const said = JSON.stringify(model.asked.at(-1)?.messages[0].content);
    expect(said).toContain(
      'I am on this page of Smeltr: Build › Destinations (`#/build/destinations`)',
    );
    expect(said).toContain('Why is this failing?');

    await panel.getByRole('link', { name: 'Open on the Agent page' }).click();
    await expect(admin.getByRole('heading', { name: 'Agent', exact: true })).toBeVisible();
    await expect(admin.getByText('Build › Destinations', { exact: true })).toBeVisible();
  } finally {
    await model.stop();
  }
});

test('a person asks their agent, sees what it asked the leader, and deletes the conversation', async ({
  admin,
  api,
}) => {
  // P9
  const model = await FakeModel.start();
  try {
    await agentsOn(api, model);
    model.answer(
      [request('GET', '/api/areas/shared/pipelines')],
      [say('You have **no pipelines** yet.')],
    );
    await admin.reload();
    await openAgent(admin);
    await expect(admin.getByText('No conversations yet.')).toBeVisible();

    await admin.getByRole('textbox', { name: 'Message' }).fill('What pipelines do I have?');
    await admin.getByRole('button', { name: 'Send', exact: true }).click();
    await expect(admin.getByText('You have no pipelines yet.')).toBeVisible();
    // The answer's Markdown is rendered, not shown as typed.
    await expect(admin.locator('strong', { hasText: 'no pipelines' })).toBeVisible();
    await expect(conversationLink(admin, 'What pipelines do I have')).toBeVisible();

    const call = admin.getByRole('button', { name: /GET \/api\/areas\/shared\/pipelines/ });
    await expect(call).toContainText('200');
    await call.click();
    await expect(admin.getByRole('heading', { name: 'Answered' })).toBeVisible();
    // The leader's answer went back to the model as the call's result.
    expect(JSON.stringify(model.asked.at(-1)?.messages.at(-1))).toContain('tool_result');
    // Asked from the Agent page, the message carries no page.
    expect(JSON.stringify(model.asked.at(-1)?.messages[0])).not.toContain('I am on this page');

    await admin.getByRole('button', { name: 'Delete conversation' }).click();
    await admin
      .getByRole('dialog', { name: 'delete conversation' })
      .getByRole('button', { name: 'Delete', exact: true })
      .click();
    await expect(admin.getByText('No conversations yet.')).toBeVisible();
    expect((await api.get('/api/agent/conversations')).conversations).toEqual([]);
  } finally {
    await model.stop();
  }
});

test("a group's color follows a drag on the wheel, with the text of the page selected", async ({
  admin,
  leader,
}) => {
  await goto(admin, leader, '#/admin');
  await admin.getByRole('link', { name: 'Worker groups' }).click();
  await admin
    .getByRole('row', { name: /^Shared/ })
    .getByRole('button', { name: /°$/ })
    .click();
  const wheel = admin.getByRole('slider', { name: 'Shared hue' });
  const box = (await wheel.boundingBox())!;
  const middle = { x: box.x + box.width / 2, y: box.y + box.height / 2 };

  // The browser may drag selected text instead of the wheel's hand.
  await admin.keyboard.press('ControlOrMeta+a');
  await admin.mouse.move(middle.x + 30, middle.y);
  await admin.mouse.down();
  await expect(wheel).toHaveAttribute('aria-valuenow', '90');
  await admin.mouse.move(middle.x, middle.y + 30, { steps: 5 });
  await admin.mouse.up();
  // Once let go, the hand stays where it is.
  await admin.mouse.move(middle.x - 30, middle.y, { steps: 5 });
  await expect(wheel).toHaveAttribute('aria-valuenow', '180');
});
