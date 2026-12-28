// A source against its normal, and its senders against theirs: a week of history written into the leader's registry,
// the last of it a drop, and what the Status page, the Issues page and the map's panel make of it. The history is
// written straight into `registry.db`, as `examples/demo-traffic.rs history` writes the demo fleet's, since a week
// cannot be waited for.
import type { Page } from '@playwright/test';
import { DatabaseSync } from 'node:sqlite';
import path from 'node:path';
import { test as base, expect, goto, type Api, type Leader } from '../fleet';
import { freePort } from '../ports';
import { FakeElasticsearch } from '../sinks';

const test = base.extend<{ es: FakeElasticsearch }>({
  es: async ({}, use) => {
    const es = await FakeElasticsearch.start('accept');
    await use(es);
    await es.stop();
  },
  fleet: async ({ es, fleet }, use) => {
    void es;
    await use(fleet);
    await fleet.stop();
  },
});

const FIVE = 5 * 60_000;
const DAY = 24 * 60 * 60_000;
/** The five-minute tier's number in the registry (`series::Tier::FiveMinutes`). */
const FIVE_MINUTE_TIER = 2;
/** Where screenshots go, when asked for. */
const SHOTS = process.env.SMELTR_SHOTS;

/** The group's sources, each its worker's own metrics once a minute, delivered to `url`: a row or two a second,
 * which the history written below dwarfs. `idle` is a syslog receiver nothing sends to, where one is named. */
async function deploy(api: Api, url: string, metrics: string[], idle?: string) {
  const sources: Record<string, unknown>[] = metrics.map((id) => ({
    id,
    type: 'metrics',
    bucketSeconds: 60,
  }));
  if (idle) {
    const port = await freePort();
    sources.push({
      id: idle,
      type: 'socketReceiver',
      framing: 'syslog',
      port,
      allowFrom: ['127.0.0.1'],
    });
  }
  const q = new URLSearchParams({ branch: 'normal' }).toString();
  await api.post(`/api/worker-groups?${q}`, { id: 'edge', name: 'edge', hue: null });
  const at = '/api/areas/edge';
  await api.put(`${at}/destinations?${q}`, [
    { id: 'search', type: 'elasticsearch', url, defaultIndex: 'metrics' },
  ]);
  await api.put(`${at}/pipelines/pass?${q}`, { id: 'pass', name: 'pass', steps: [] });
  await api.put(`${at}/sources-and-routes?${q}`, {
    sources,
  });
  await api.put(`${at}/sources-and-routes?${q}`, {
    routes: sources.map(({ id }) => ({
      id,
      source: id,
      pipeline: 'pass',
      deliver: [{ to: ['search'] }],
    })),
  });
  await api.openChange('normal', 'normal');
  await api.deploy('normal');
}

/** A seeded draw in [-1, 1], so every run writes the same week. */
function noise(seed: number): number {
  const x = Math.sin(seed * 12.9898) * 43758.5453;
  return 2 * (x - Math.floor(x)) - 1;
}

/** Writes `days` days of `source`'s rows read into the leader's registry, five minutes at a time: `perSecond(at)` rows a
 * second, each bucket up to 5% off. The leader then reads the source's quiet spells again from the first of them. */
function history(
  leader: Leader,
  source: string,
  perSecond: (at: number) => number,
  days: number = 8,
) {
  const db = new DatabaseSync(path.join(leader.proc.dir, 'smeltr-leader-data', 'registry.db'));
  db.exec('PRAGMA busy_timeout = 10000');
  const series = db
    .prepare(
      `SELECT id FROM series WHERE metric = 'smeltr_rows_polled_total' AND labels_json LIKE ?`,
    )
    .get(`%"source","${source}"%`) as { id: number } | undefined;
  expect(series, `the leader has heard ${source} read`).toBeDefined();
  const now = Math.floor(Date.now() / FIVE) * FIVE;
  const write = db.prepare(
    `INSERT OR REPLACE INTO series_points (series_id, tier, bucket_ms, value) VALUES (?, ?, ?, ?)`,
  );
  db.exec('BEGIN');
  db.exec('DELETE FROM silence_watch');
  // Two buckets on past now too, so the window the leader judges after the next bucket starts is still written.
  for (let at = now - days * DAY; at < now + 2 * FIVE; at += FIVE) {
    const rows = perSecond(at) * 300 * (1 + 0.05 * noise(at / FIVE));
    write.run(series!.id, FIVE_MINUTE_TIER, at, Math.round(rows));
  }
  db.exec('COMMIT');
  db.close();
}

/** Writes `days` days of what each of `values` of `source`'s `field` sent, as the leader writes a bucket once it ends
 * (`leader::senders`): a day row of the five-minute buckets the field was counted in, and for each value a day row of
 * the buckets it held a row in and the rows it held in each. The field is not counted where a value has no rate. */
function sent(
  leader: Leader,
  source: string,
  field: string,
  values: Record<string, (at: number) => number | null>,
  days: number = 8,
) {
  const db = new DatabaseSync(path.join(leader.proc.dir, 'smeltr-leader-data', 'registry.db'));
  db.exec('PRAGMA busy_timeout = 10000');
  const valueDay = db.prepare(
    `INSERT OR REPLACE INTO sender_values (group_id, source, field, value, day_ms, sent, rows)
     VALUES ('edge', ?, ?, ?, ?, ?, ?)`,
  );
  const fieldDay = db.prepare(
    `INSERT OR REPLACE INTO sender_fields (group_id, source, field, day_ms, counted, over) VALUES ('edge', ?, ?, ?, ?, 0)`,
  );
  /** Each day's buckets, a bit each, by the day's start. */
  const mark = (days: Map<number, Uint8Array>, at: number) => {
    const day = Math.floor(at / DAY) * DAY;
    const buckets = days.get(day) ?? new Uint8Array(DAY / FIVE / 8);
    const i = (at - day) / FIVE;
    buckets[i >> 3] |= 1 << (i & 7);
    days.set(day, buckets);
  };
  /** A day's rows in each bucket, from its first, a LEB128 varint each. */
  const varints = (counts: number[]) => {
    const out: number[] = [];
    for (let n of counts) {
      for (; n >= 0x80; n = Math.floor(n / 0x80)) out.push((n & 0x7f) | 0x80);
      out.push(n);
    }
    return Uint8Array.from(out);
  };
  const now = Math.floor(Date.now() / FIVE) * FIVE;
  const counted = new Map<number, Uint8Array>();
  db.exec('BEGIN');
  for (const [value, perSecond] of Object.entries(values)) {
    const held = new Map<number, Uint8Array>();
    const kept = new Map<number, number[]>();
    for (let at = now - days * DAY; at < now + 2 * FIVE; at += FIVE) {
      const rate = perSecond(at);
      if (rate === null) continue;
      const rows = Math.round(rate * 300 * (1 + 0.05 * noise(at / FIVE + value.length)));
      if (rows > 0) {
        mark(held, at);
        const day = Math.floor(at / DAY) * DAY;
        const counts = kept.get(day) ?? [];
        while (counts.length < (at - day) / FIVE) counts.push(0);
        counts.push(rows);
        kept.set(day, counts);
      }
      mark(counted, at);
    }
    for (const [day, buckets] of held)
      valueDay.run(source, field, value, day, buckets, varints(kept.get(day)!));
  }
  for (const [day, buckets] of counted) fieldDay.run(source, field, day, buckets);
  db.exec('COMMIT');
  db.close();
}

async function shoot(page: Page, name: string) {
  if (!SHOTS) return;
  await page.setViewportSize({ width: 1920, height: 1080 });
  for (const scheme of ['light', 'dark'] as const) {
    await page.emulateMedia({ colorScheme: scheme });
    await page.screenshot({ path: path.join(SHOTS, `${name}-${scheme}.png`) });
  }
  await page.emulateMedia({ colorScheme: 'light' });
}

test('a source that drops below its normal is ranked and warned of, and an editor answers what it was or resets its history', async ({
  admin,
  api,
  fleet,
  leader,
  es,
}) => {
  test.setTimeout(900_000);
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await deploy(api, es.url, ['firewall-syslog', 'nginx-access', 'linux-auth']);
  await fleet.startWorker(leader, api, 'edge', 'edge-1');
  await expect
    .poll(
      async () =>
        (await api.get('/api/series?metric=smeltr_rows_polled_total&by=source&windowMinutes=5'))
          .series.length,
      {
        timeout: 60_000,
      },
    )
    .toBe(3);

  // About 30 rows a second for a week, then about 5 for the last 45 minutes: longer than the source's Balanced preset
  // and its senders' Quiet one wait.
  const dropped = Date.now() - 45 * 60_000;
  history(leader, 'firewall-syslog', (at) => (at >= dropped ? 5 : 30));
  sent(leader, 'firewall-syslog', 'devname', {
    'fw-01': () => 5,
    'fw-02': (at) => (at >= dropped ? 0 : 25),
  });
  history(leader, 'nginx-access', () => 120);
  history(leader, 'linux-auth', () => 60);

  await goto(admin, leader, '#/status');
  const ranked = admin.locator('section.ranked');
  // The leader judges each source once a five-minute bucket, so what it judged before the history is held until the
  // next.
  await expect(ranked.getByRole('row').nth(1)).toContainText('firewall-syslog', {
    timeout: 420_000,
  });
  await ranked.scrollIntoViewIfNeeded();
  await shoot(admin, '1-furthest-from-normal');
  await ranked.getByRole('button', { name: 'About Furthest from normal' }).click();
  await expect(admin.getByText('learned from its past weeks')).toBeVisible();
  await shoot(admin, '1b-furthest-from-normal-help');
  await admin.keyboard.press('Escape');

  await goto(admin, leader, '#/status/issues');
  const row = admin
    .getByRole('list', { name: 'Rows below normal', exact: true })
    .getByRole('listitem')
    .filter({ hasText: 'firewall-syslog' });
  await expect(row).toBeVisible({ timeout: 60_000 });
  await shoot(admin, '2-issue');

  // The Senders tab shows which sender the drop came from, though only the source warns of it.
  await goto(admin, leader, '#/map?group=edge&kind=source&id=firewall-syslog&panel=senders');
  const senders = admin
    .getByRole('complementary', { name: 'firewall-syslog', exact: true })
    .getByRole('row')
    .filter({ hasText: /fw-\d/ });
  const cells = (row: number) => senders.nth(row).getByRole('cell');
  await expect(cells(0).nth(0)).toContainText('fw-02');
  await expect(cells(0).getByRole('img', { name: 'below normal' })).toBeVisible();
  await expect(cells(0).nth(1)).toHaveText('0');
  await expect(cells(0).nth(2)).toHaveText(/\d to \d/);
  await expect(cells(1).nth(0)).toContainText('fw-01');
  await expect(cells(1).getByRole('img', { name: 'below normal' })).toHaveCount(0);
  await expect(cells(1).nth(1)).toHaveText(/^[45]/);
  // Each value is under its column's head, which alone names it.
  const heads = admin.getByRole('complementary').getByRole('columnheader');
  for (const [column, name] of [
    [1, 'Rows/s'],
    [2, 'Expected'],
  ] as const) {
    const head = (await heads.filter({ hasText: name }).boundingBox())!;
    for (const row of [0, 1]) {
      const value = (await cells(row).nth(column).boundingBox())!;
      expect(value.x + value.width).toBeCloseTo(head.x + head.width, 0);
      // The sender's name has the line above to itself.
      const named = (await cells(row).nth(0).boundingBox())!;
      expect(named.y + named.height).toBeLessThanOrEqual(value.y);
    }
  }
  await shoot(admin, '2a-senders-of-the-issue');
  const warned = await api.get(
    '/api/areas/edge/sources/firewall-syslog/senders/past?field=devname&value=fw-02',
  );
  expect(warned.warnings).toEqual([]);
  await goto(admin, leader, '#/status/issues');

  // A warning nobody answered stays a warning, with neither answer pressed. Outage turns it into info.
  const was = row.getByRole('group', { name: 'firewall-syslog: the warning that is up' });
  await expect(was.getByRole('button', { name: 'Outage' })).toHaveAttribute(
    'aria-pressed',
    'false',
  );
  await expect(was.getByRole('button', { name: 'Normal' })).toHaveAttribute(
    'aria-pressed',
    'false',
  );
  await was.getByRole('button', { name: 'Outage' }).click();
  await expect(admin.getByRole('dialog')).toBeVisible();
  await shoot(admin, '3-ask-outage');
  await admin.getByRole('dialog').getByRole('button', { name: 'Mark Outage' }).click();
  await expect(row).toContainText('marked Outage by');
  await expect(was.getByRole('button', { name: 'Outage' })).toHaveAttribute('aria-pressed', 'true');
  await shoot(admin, '3-outage');

  // The warning keeps why it began: the width that read below, against that width's range. The leader keeps it at its
  // next look after the warning began.
  await expect
    .poll(
      async () =>
        (await api.get('/api/areas/edge/sources/firewall-syslog/past')).warnings[0]?.reason?.kind,
      { timeout: 60_000 },
    )
    .toBe('width');

  // History charts the source against its range and lists the warning that is up, which opens on the rows around it
  // at the width that warned.
  await goto(
    admin,
    leader,
    '#/map?group=edge&kind=source&id=firewall-syslog&panel=history&range=24h',
  );
  const panel = admin.getByRole('complementary', { name: 'firewall-syslog', exact: true });
  await expect(panel.getByText('Rows per second, over the last 24 hours')).toBeVisible();
  // Pointing at the warning on the chart says why it began, and draws that width's rows and range over the chart.
  const chart = panel.getByRole('img', { name: 'rows/s' }).first();
  const mark = (await chart.locator('rect.mark').first().boundingBox())!;
  const box = (await chart.boundingBox())!;
  await admin.mouse.move(mark.x + mark.width / 2, box.y + box.height / 2);
  const why =
    /Rows below normal, since \d\d:\d\d:\s+[\d.]+ rows\/s over \d+ minutes, expected [\d.]+–[\d.]+/;
  const legend = chart.locator('xpath=..').locator('.legend');
  await expect(legend).toContainText(why);
  await expect(chart.locator('path.overlay-line')).toHaveAttribute('d', /M/);
  await expect(legend).toContainText(/rows\/s over \d+ minutes: [\d.]+\s*expected: /);
  await shoot(admin, '3a-history-why');
  await admin.mouse.move(0, 0);
  const up = panel
    .getByRole('listitem')
    .filter({ has: admin.getByRole('img', { name: 'up now' }) });
  await expect(up).toContainText('Marked by');
  await up.getByRole('button', { expanded: false }).click();
  await expect(up.getByText('24 hours ago')).toBeVisible({ timeout: 30_000 });
  await expect(up.getByText(/rows\/s over \d+ minutes: /)).toBeVisible();
  await shoot(admin, '3b-history-warning');

  // Said Normal on the Issues page, it is Normal on History too: the source learns the level it reads now.
  await goto(admin, leader, '#/status/issues');
  await was.getByRole('button', { name: 'Normal' }).click();
  await expect(admin.getByRole('dialog')).toBeVisible();
  await shoot(admin, '3c-ask-normal');
  await admin.getByRole('dialog').getByRole('button', { name: 'Mark Normal' }).click();
  await expect(was.getByRole('button', { name: 'Normal' })).toHaveAttribute('aria-pressed', 'true');
  const past = await api.get('/api/areas/edge/sources/firewall-syslog/past');
  expect(past.warnings[0]).toMatchObject({ holds: true, learned: true });
  await shoot(admin, '3c-said-normal');

  await row.getByRole('button', { name: 'Reset history' }).click();
  const dialog = admin.getByRole('dialog');
  await expect(dialog).toBeVisible();
  await shoot(admin, '4-reset-history');
  await dialog.getByRole('button', { name: 'Reset history' }).click();
  await expect(row).toHaveCount(0, { timeout: 30_000 });
  await shoot(admin, '5-reset');
});

test('History lists the quiet spells a sparse source learned, and an editor picks its preset', async ({
  admin,
  api,
  fleet,
  leader,
  es,
}) => {
  test.setTimeout(600_000);
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await deploy(api, es.url, ['audit-log']);
  await fleet.startWorker(leader, api, 'edge', 'edge-1');
  await expect
    .poll(
      async () =>
        (await api.get('/api/series?metric=smeltr_rows_polled_total&by=source&windowMinutes=5'))
          .series.length,
      {
        timeout: 60_000,
      },
    )
    .toBe(1);

  // A row every three hours for four weeks, but for one quiet spell of nine hours two weeks ago.
  const HOURS = 60 * 60_000;
  const long = Math.floor((Date.now() - 14 * DAY) / (3 * HOURS)) * 3 * HOURS;
  history(
    leader,
    'audit-log',
    (at) => (at % (3 * HOURS) === 0 && !(at >= long && at < long + 6 * HOURS) ? 1 / 300 : 0),
    29,
  );
  const past = '/api/areas/edge/sources/audit-log/past';
  // The leader reads the quiet spells at its next reading, once a five-minute bucket.
  await expect
    .poll(async () => (await api.get(past)).silences.length, { timeout: 420_000 })
    .toBeGreaterThan(0);
  const [longest] = (await api.get(past)).silences;
  expect(longest.toMillis - longest.fromMillis).toBe(9 * HOURS - FIVE);
  expect(longest.learned).toBe(true);

  await goto(admin, leader, '#/map');
  await admin
    .getByRole('region', { name: 'edge', exact: true })
    .getByRole('link', { name: /audit-log/ })
    .click();
  const panel = admin.getByRole('complementary', { name: 'audit-log', exact: true });
  await panel.getByRole('link', { name: 'History' }).click();
  // Eight hours and 55 minutes, in whole hours.
  const spell = panel.getByRole('listitem').filter({ hasText: '8 hours' });
  await expect(spell).toContainText('Normal');
  await expect(spell.getByRole('button')).toHaveCount(0);
  await shoot(admin, '6-history');

  // An editor picks the preset the source is judged at: Balanced until one is picked.
  const preset = panel.getByRole('group', { name: 'Preset', exact: true });
  await expect(preset.getByRole('button', { name: 'Balanced' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  await preset.getByRole('button', { name: 'Fast' }).click();
  await expect(admin.getByRole('dialog')).toBeVisible();
  await shoot(admin, '7a-ask-preset');
  await admin.getByRole('dialog').getByRole('button', { name: 'Change to Fast' }).click();
  await expect(preset.getByRole('button', { name: 'Fast' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  expect((await api.get(past)).preset).toBe('fast');
  await panel.getByRole('button', { name: 'About Preset' }).click();
  await expect(admin.getByText('brief dips almost never do')).toBeVisible();
  await shoot(admin, '7b-preset-help');
  await admin.keyboard.press('Escape');
  // At Off the source never warns, so no quiet spell has a limit to show.
  const limit = panel.getByText(/^Warns after .* without a row\.$/);
  await expect(limit).toBeVisible();
  await preset.getByRole('button', { name: 'Off' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Change to Off' }).click();
  await expect(preset.getByRole('button', { name: 'Off' })).toHaveAttribute('aria-pressed', 'true');
  expect((await api.get(past)).preset).toBe('off');
  await expect(limit).toBeHidden();
  await shoot(admin, '7c-off');

  // Widened, the panel takes the map's place on the same tab; Escape gives the map back.
  const band = admin.getByRole('region', { name: 'edge', exact: true });
  await panel.getByRole('link', { name: 'Widen' }).click();
  await expect(band).toBeHidden();
  await expect(spell).toContainText('Normal');
  await shoot(admin, '8-history-wide');
  // Escape declines the confirm dialog and leaves the panel wide.
  await preset.getByRole('button', { name: 'Quiet' }).click();
  await admin.keyboard.press('Escape');
  await expect(admin.getByRole('dialog')).toBeHidden();
  await expect(band).toBeHidden();
  await admin.keyboard.press('Escape');
  await expect(band).toBeVisible();
  await expect(panel.getByRole('link', { name: 'Widen' })).toBeVisible();
});

test('senders that stop while their source stays within its normal are warned of, and an editor marks one and edits the fields', async ({
  admin,
  api,
  fleet,
  leader,
  es,
}) => {
  test.setTimeout(900_000);
  await admin.setViewportSize({ width: 1920, height: 1080 });
  await deploy(api, es.url, ['fortigate-firewalls'], 'meraki-syslog');
  await fleet.startWorker(leader, api, 'edge', 'edge-1');
  await expect
    .poll(
      async () =>
        (await api.get('/api/series?metric=smeltr_rows_polled_total&by=source&windowMinutes=5'))
          .series.length,
      {
        timeout: 60_000,
      },
    )
    .toBe(2);

  // Ten firewalls of about 3 rows a second each for a week, then two of them stop for the last 45 minutes, longer
  // than the senders' Quiet preset waits: the source reads a fifth less, still within its normal.
  const stopped = Date.now() - 45 * 60_000;
  const firewalls = Object.fromEntries(
    Array.from({ length: 10 }, (_, i) => {
      const name = `fw-${String(i + 1).padStart(2, '0')}`;
      const stops = name === 'fw-01' || name === 'fw-07';
      return [name, (at: number) => (stops && at >= stopped ? 0 : 3)];
    }),
  );
  history(leader, 'fortigate-firewalls', (at) => (at >= stopped ? 24 : 30));
  sent(leader, 'fortigate-firewalls', 'devname', firewalls);
  sent(leader, 'fortigate-firewalls', 'action', { deny: () => 30 });
  // Another source stops altogether, so no worker counts its senders any more.
  history(leader, 'meraki-syslog', (at) => (at >= stopped ? 0 : 10));
  const meraki = (at: number) => (at >= stopped ? null : 5);
  sent(leader, 'meraki-syslog', 'host', { 'mx-01': meraki, 'mx-02': meraki });

  await goto(admin, leader, '#/status/issues');
  const row = admin
    .getByRole('list', { name: 'Senders below normal', exact: true })
    .getByRole('listitem')
    .filter({ hasText: 'fortigate-firewalls' });
  // The leader picks and judges senders at its next reading, once a five-minute bucket.
  await expect(row).toContainText('2 of 10 senders below normal, devname fw-01 and fw-07', {
    timeout: 420_000,
  });
  await shoot(admin, '9-senders-issue');

  // Each sender of the source that stopped shows 0 rows against its range, and only the source warns.
  await goto(admin, leader, '#/map?group=edge&kind=source&id=meraki-syslog&panel=senders');
  const meraki1 = admin
    .getByRole('complementary', { name: 'meraki-syslog', exact: true })
    .getByRole('row')
    .filter({ hasText: 'mx-01' });
  await expect(meraki1.getByRole('img', { name: 'below normal' })).toBeVisible();
  await expect(meraki1.getByRole('cell').nth(1)).toHaveText('0');
  await expect(meraki1.getByRole('cell').nth(2)).toHaveText(/\d to \d/);
  await expect(meraki1).not.toContainText('in 30 days');
  await shoot(admin, '9a-senders-of-a-stopped-source');

  await goto(admin, leader, '#/map');
  await admin
    .getByRole('region', { name: 'edge', exact: true })
    .getByRole('link', { name: /fortigate-firewalls/ })
    .click();
  const panel = admin.getByRole('complementary', { name: 'fortigate-firewalls', exact: true });
  await panel.getByRole('link', { name: 'Senders' }).click();
  // A field with a sender below normal opens on its senders, those below first.
  const senders = panel.getByRole('row').filter({ hasText: /fw-\d/ });
  await expect(senders.nth(0)).toContainText('fw-01');
  await expect(senders.nth(1)).toContainText('fw-07');
  await expect(panel.getByRole('listitem').filter({ hasText: 'action' })).toContainText(
    'One value',
  );
  await shoot(admin, '10-senders');
  await panel.getByRole('link', { name: 'Widen' }).click();
  await shoot(admin, '11-senders-wide');

  const fw01 = senders.filter({ hasText: 'fw-01' });
  await expect(fw01).toContainText('1 in 30 days');
  const fw01was = fw01.getByRole('group', { name: 'devname fw-01: the warning that is up' });
  await fw01was.getByRole('button', { name: 'Outage' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Mark Outage' }).click();
  await expect(fw01).toContainText('Marked by');

  // A sender's warning is marked as a source's is, and only that sender's: fw-07's Normal leaves fw-01 an outage.
  const fw07 = senders.filter({ hasText: 'fw-07' });
  const fw07was = fw07.getByRole('group', { name: 'devname fw-07: the warning that is up' });
  await expect(fw07was.getByRole('button', { name: 'Outage' })).toHaveAttribute(
    'aria-pressed',
    'false',
  );
  await fw07was.getByRole('button', { name: 'Normal' }).click();
  await admin.getByRole('dialog').getByRole('button', { name: 'Mark Normal' }).click();
  await expect(fw07was.getByRole('button', { name: 'Normal' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  const sender = (value: string) =>
    api.get(
      `/api/areas/edge/sources/fortigate-firewalls/senders/past?field=devname&value=${value}`,
    );
  expect((await sender('fw-07')).warnings[0]).toMatchObject({ holds: true, learned: true });
  expect((await sender('fw-01')).warnings[0]).toMatchObject({ holds: true, learned: false });

  // A sender opens on its own chart and warnings, as History shows a source.
  await fw01.getByRole('button', { name: 'fw-01' }).click();
  await expect(panel.getByText('devname fw-01', { exact: true })).toBeVisible();
  await expect(panel.getByText(/Rows per second, over the last/)).toBeVisible();
  const warning = panel.getByRole('listitem').filter({ hasText: 'Marked by' });
  await expect(warning.getByRole('button', { name: 'Outage' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  await warning.getByRole('button', { expanded: false }).click();
  await expect(warning.getByText('24 hours ago')).toBeVisible({ timeout: 30_000 });
  await shoot(admin, '11b-sender');
  await panel.getByRole('button', { name: 'Senders', exact: true }).click();
  await expect(fw01).toBeVisible();

  // An editor stops watching a field, and adds one the pick cannot offer, then removes it.
  const field = (name: string) =>
    panel
      .getByRole('listitem')
      .filter({ has: admin.getByRole('checkbox', { name: `Watch ${name}`, exact: true }) });
  await field('action').getByRole('checkbox').uncheck();
  await expect(field('action')).toContainText('Not watched');
  await panel.getByRole('textbox', { name: 'Field' }).fill('policyid');
  await panel.getByRole('button', { name: 'Add field' }).click();
  await expect(field('policyid')).toContainText('No values yet');
  await shoot(admin, '12-senders-edited');
  const edits = await api.get('/api/areas/edge/sources/fortigate-firewalls/senders');
  expect(
    edits.fields
      .filter((f: { checked: boolean; added: boolean }) => !f.checked || f.added)
      .map((f: { field: string }) => f.field)
      .sort(),
  ).toEqual(['action', 'policyid']);
  await field('policyid').getByRole('button', { name: 'Remove' }).click();
  await expect(field('policyid')).toHaveCount(0);

  // An editor stops watching new fields: those watched now stay watched, and one that comes later is new, and
  // watched only once checked.
  const read = () => api.get('/api/areas/edge/sources/fortigate-firewalls/senders');
  const watchNew = panel.getByRole('checkbox', { name: 'Watch new fields' });
  await watchNew.uncheck();
  await expect.poll(async () => (await read()).watchesNew).toBe(false);
  const kept = (await read()).fields
    .filter((f: { checked: boolean }) => f.checked)
    .map((f: { field: string }) => f.field);
  expect(kept).toContain('devname');
  expect(kept).not.toContain('action');
  // Stop watching new fields, keeping the fields listed in `locked`; `_raw` is not listed, so it is new.
  await api.put('/api/areas/edge/sources/fortigate-firewalls/senders/fields', {
    unchecked: ['action'],
    added: [],
    locked: kept.filter((f: string) => f !== '_raw'),
  });
  await admin.reload();
  await expect(field('_raw')).toContainText('New');
  await expect(field('_raw').getByRole('checkbox')).not.toBeChecked();
  await shoot(admin, '13-senders-new-field');
  await field('_raw').getByRole('checkbox').check();
  await expect(field('_raw').getByRole('checkbox')).toBeChecked();
  await expect(field('_raw')).not.toContainText('New');
  await watchNew.check();
  await expect.poll(async () => (await read()).watchesNew).toBe(true);

  // An editor picks the preset the senders are judged at: Quiet until one is picked. The tab takes one edit at a time,
  // so the last is read back first.
  await expect(watchNew).toBeEnabled();
  const preset = panel.getByRole('group', { name: "Senders' preset", exact: true });
  await expect(preset.getByRole('button', { name: 'Quiet' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  await preset.getByRole('button', { name: 'Sensitive' }).click();
  await expect(admin.getByRole('dialog')).toBeVisible();
  await shoot(admin, '13a-ask-senders-preset');
  await admin.getByRole('dialog').getByRole('button', { name: 'Change to Sensitive' }).click();
  await expect(preset.getByRole('button', { name: 'Sensitive' })).toHaveAttribute(
    'aria-pressed',
    'true',
  );
  expect((await read()).preset).toBe('sensitive');
  await shoot(admin, '14-senders-preset');
});
