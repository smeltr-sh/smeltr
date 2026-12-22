// The leader's authority rotated under a running worker, with the cutover left to the heartbeat that finds the
// fleet holding the incoming root. Afterwards the leader presents what its disk holds, and the worker is handed
// the bundle without the root that was rotated away.
import fs from 'node:fs';
import path from 'node:path';
import {
  test,
  expect,
  claimAdmin,
  signInThroughGui,
  watchRequests,
  ADMIN_PASSWORD,
  goto,
} from '../fleet';
import { openCertificates } from '../moves/certificates';
import { historyRow } from '../moves/change';

const roots = (pem: string) => pem.split('-----BEGIN CERTIFICATE-----').length - 1;

test('a rotation the fleet finishes leaves the leader presenting what is on disk', async ({
  fleet,
}) => {
  // S6
  test.setTimeout(120_000);
  const leader = await fleet.startLeader();
  const api = await claimAdmin(leader);
  const worker = await fleet.startWorker(leader, api, 'default', 'w-rotates');
  const pinned = path.join(worker.dir, 'smeltr-worker-data', 'pinned-ca.pem');
  await expect.poll(() => fs.existsSync(pinned), { timeout: 30_000 }).toBe(true);
  const before = await api.get('/api/settings/tls');

  const begun = await api.post('/api/settings/tls/rotation', { waitHours: 1 });
  expect(begun.rotation).not.toBeNull();
  // The worker takes the overlap bundle on a beat, and the beat after cuts the rotation over.
  await expect
    .poll(async () => (await api.get('/api/settings/tls')).rotation, { timeout: 60_000 })
    .toBeNull();

  const after = await api.get('/api/settings/tls');
  expect(after.authority.fingerprint).not.toBe(before.authority.fingerprint);
  expect(after.restartRequired).toBe(false);
  // What a worker pins and an operator downloads: refused while the socket presents a certificate other than
  // the one on disk, which a cutover must not leave behind.
  const handed = await api.ctx.get('/api/worker/authority');
  expect(handed.status(), await handed.text()).toBe(200);
  expect(roots(await handed.text())).toBe(1);
  // The outgoing root leaves the worker's trust by its absence from the bundle handed whole on the next beat.
  await expect.poll(() => roots(fs.readFileSync(pinned, 'utf8')), { timeout: 30_000 }).toBe(1);
  await api.ctx.dispose();
});

test('a fleet rotated onto an ML-DSA-87 authority keeps heartbeating and takes the next deploy', async ({
  fleet,
  page,
}) => {
  // S6
  test.setTimeout(180_000);
  const leader = await fleet.startLeader();
  const api = await claimAdmin(leader);
  const worker = await fleet.startWorker(leader, api, 'default', 'w-ml-dsa');
  const pinned = path.join(worker.dir, 'smeltr-worker-data', 'pinned-ca.pem');
  await expect.poll(() => fs.existsSync(pinned), { timeout: 30_000 }).toBe(true);
  const before = await api.get('/api/settings/tls');
  watchRequests(page);
  await page.goto(leader.url);
  await signInThroughGui(page, leader.username, ADMIN_PASSWORD);

  const served = await openCertificates(page);
  await served.getByText('Rotate authority').click();
  await served.getByRole('combobox', { name: 'Key type' }).selectOption({ label: 'ML-DSA-87' });
  await served.getByRole('button', { name: 'Start rotation' }).click();
  // The worker takes the overlap bundle on a beat, and the beat after cuts the rotation over.
  await expect
    .poll(async () => (await api.get('/api/settings/tls')).rotation, { timeout: 60_000 })
    .toBeNull();
  expect((await api.get('/api/settings/tls')).authority.fingerprint).not.toBe(
    before.authority.fingerprint,
  );
  await expect.poll(() => roots(fs.readFileSync(pinned, 'utf8')), { timeout: 30_000 }).toBe(1);

  // A deploy is a git fetch over TLS under the new authority: running it means the worker verified it.
  const table = { id: 'colors', type: 'inline', headers: ['key', 'value'], rows: [['red', '1']] };
  await api.put('/api/areas/shared/lookups?branch=ml-dsa', [table]);
  await api.openChange('ml-dsa', 'Add the colors table');
  await api.deploy('ml-dsa');
  await goto(page, leader, '#/changes/history');
  await expect(historyRow(page, 'Add the colors table')).toContainText('running now', {
    timeout: 60_000,
  });
  await api.ctx.dispose();
});

test('a cutover pressed on a rotation that was abandoned and begun again is refused', async ({
  fleet,
  page,
}) => {
  // S6
  test.setTimeout(120_000);
  const leader = await fleet.startLeader();
  const api = await claimAdmin(leader);
  // A worker gone quiet without the incoming root holds each rotation open.
  const worker = await fleet.startWorker(leader, api, 'default', 'w-away');
  // Its credential is saved once the leader has it on the roster; a worker pins its authority before that.
  const enrolled = path.join(worker.dir, 'smeltr-worker-data', 'credential.token');
  await expect.poll(() => fs.existsSync(enrolled), { timeout: 30_000 }).toBe(true);
  await fleet.stopWorker('w-away');
  const before = await api.get('/api/settings/tls');
  const shown = await api.post('/api/settings/tls/rotation', { waitHours: 1 });

  watchRequests(page);
  await page.goto(leader.url);
  await signInThroughGui(page, leader.username, ADMIN_PASSWORD);
  const served = await openCertificates(page);
  await expect(
    served.getByRole('heading', { name: /^Authority rotation in progress/ }),
  ).toBeVisible();
  await served.getByRole('button', { name: 'Cut over now' }).click();

  // Another administrator abandons the rotation on the page and begins another while the dialog is open.
  const incoming = shown.rotation.incoming.fingerprint;
  await api.call('DELETE', '/api/settings/tls/rotation', { incoming });
  const open = await api.post('/api/settings/tls/rotation', { waitHours: 1 });
  expect(open.rotation.incoming.fingerprint).not.toBe(incoming);

  await page
    .getByRole('dialog', { name: 'cut over' })
    .getByRole('button', { name: 'Cut over now' })
    .click();
  await expect(page.getByRole('alert')).toContainText(
    'not rotating to the authority this request names',
  );
  const after = await api.get('/api/settings/tls');
  expect(after.rotation.incoming.fingerprint).toBe(open.rotation.incoming.fingerprint);
  expect(after.authority.fingerprint).toBe(before.authority.fingerprint);
  await api.ctx.dispose();
});
