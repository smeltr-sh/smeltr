import { afterEach, describe, expect, it } from 'vitest';
import {
  expiringSoon,
  ago,
  clockTime,
  count,
  countdown,
  dateTime,
  isPipelinePath,
  lasted,
  pathParts,
  shortCommit,
  shortPath,
  expiry,
  toLocalInput,
  fromLocalInput,
  utcOffset,
  utcTime,
} from './time';

const NOW = 1_700_000_000_000;
const then = (secondsBack: number) => NOW / 1000 - secondsBack;

describe('ago', () => {
  it('steps up a unit only once the smaller one is full', () => {
    expect(ago(then(0), NOW)).toBe('0s ago');
    expect(ago(then(59), NOW)).toBe('59s ago');
    expect(ago(then(60), NOW)).toBe('1m ago');
    expect(ago(then(59 * 60), NOW)).toBe('59m ago');
    expect(ago(then(60 * 60), NOW)).toBe('1h ago');
    expect(ago(then(23 * 3600), NOW)).toBe('23h ago');
    expect(ago(then(24 * 3600), NOW)).toBe('1d ago');
    expect(ago(then(400 * 24 * 3600), NOW)).toBe('400d ago');
  });

  it('reads a time in the future as now, rather than as a negative age', () => {
    expect(ago(then(-90), NOW)).toBe('0s ago');
  });
});

describe('dateTime', () => {
  it('names the month and day, then the local clock', () => {
    expect(dateTime(new Date(2024, 9, 17, 22, 40).getTime() / 1000)).toBe('Oct 17, 22:40');
    expect(dateTime(new Date(2024, 0, 3, 8, 5).getTime() / 1000)).toBe('Jan 3, 08:05');
  });
});

describe('countdown', () => {
  it('ticks to the second, with days once there is a day left', () => {
    expect(countdown(NOW + 59_000, NOW)).toBe('00:00:59');
    expect(countdown(NOW + (6 * 3600 + 22 * 60 + 51) * 1000, NOW)).toBe('06:22:51');
    expect(countdown(NOW + (86_400 + 6 * 3600 + 22 * 60 + 51) * 1000, NOW)).toBe('1 day 06:22:51');
    expect(countdown(NOW + 2 * 86_400_000, NOW)).toBe('2 days 00:00:00');
  });

  it('stops at zero once the moment passes', () => {
    expect(countdown(NOW - 5_000, NOW)).toBe('00:00:00');
  });
});

describe('lasted', () => {
  it('words a span in whole minutes, hours or days, as the leader does', () => {
    expect(lasted(55 * 60_000)).toBe('55 minutes');
    expect(lasted(119 * 60_000)).toBe('119 minutes');
    expect(lasted(9 * 3_600_000 + 55 * 60_000)).toBe('9 hours');
    expect(lasted(3 * 86_400_000)).toBe('3 days');
  });
});

describe('clockTime', () => {
  it('pads to two digits, in local time', () => {
    expect(clockTime(new Date(2024, 0, 1, 9, 5).getTime())).toBe('09:05');
    expect(clockTime(new Date(2024, 0, 1, 23, 59).getTime())).toBe('23:59');
    expect(clockTime(new Date(2024, 0, 1, 0, 0).getTime())).toBe('00:00');
  });
});

describe('a picked time', () => {
  const zone = process.env.TZ;
  const inZone = (tz: string) => (process.env.TZ = tz);
  afterEach(() => {
    if (zone === undefined) delete process.env.TZ;
    else process.env.TZ = zone;
  });
  const said = (local: string) => {
    const millis = fromLocalInput(local)!;
    expect(toLocalInput(millis)).toBe(local);
    return `${utcOffset(millis)} · ${utcTime(millis)}`;
  };

  it('names the zone on the day picked and the same moment in UTC', () => {
    inZone('America/New_York');
    expect(said('2026-12-01T09:00')).toBe('UTC-5 · 14:00 UTC');
    expect(said('2026-07-01T09:00')).toBe('UTC-4 · 13:00 UTC');
  });

  it('dates the UTC time where it falls on another day', () => {
    inZone('America/New_York');
    expect(said('2026-12-31T21:00')).toBe('UTC-5 · Jan 1, 02:00 UTC');
    inZone('Asia/Tokyo');
    expect(said('2026-12-01T08:30')).toBe('UTC+9 · Nov 30, 23:30 UTC');
  });

  it('holds a year half typed as it was typed', () => {
    inZone('America/New_York');
    expect(toLocalInput(fromLocalInput('0002-12-01T09:00')!)).toBe('0002-12-01T09:00');
  });

  it('names an offset that is not a whole hour, and UTC itself', () => {
    inZone('Asia/Kolkata');
    expect(said('2026-12-01T09:00')).toBe('UTC+5:30 · 03:30 UTC');
    inZone('America/St_Johns');
    expect(said('2026-12-01T09:00')).toBe('UTC-3:30 · 12:30 UTC');
    inZone('UTC');
    expect(said('2026-12-01T09:00')).toBe('UTC · 09:00 UTC');
  });
});

describe('count', () => {
  it('pluralizes everything but one', () => {
    expect(count(0, 'commit')).toBe('0 commits');
    expect(count(1, 'commit')).toBe('1 commit');
    expect(count(2, 'file')).toBe('2 files');
  });
});

describe('shortCommit', () => {
  it('keeps enough of a sha to name one', () => {
    expect(shortCommit('a41f0c2e9b7d4a1c8f30')).toBe('a41f0c2');
    expect(shortCommit('abc')).toBe('abc');
  });
});

describe('shortPath', () => {
  it('drops the group prefix and the extension, leaving the object', () => {
    expect(shortPath('groups/west/sources.json')).toBe('sources');
    expect(shortPath('shared/pipelines/orders-normalize.json')).toBe('pipelines/orders-normalize');
    expect(shortPath('samples/orders.json')).toBe('samples/orders');
  });

  it('leaves a path it recognizes nothing in alone', () => {
    expect(shortPath('lookups/geo-cities.csv')).toBe('lookups/geo-cities.csv');
  });
});

describe('pathParts', () => {
  it('names the first few and counts the rest', () => {
    expect(pathParts([])).toEqual({ text: '—', more: 0 });
    expect(pathParts(['groups/west/sources.json'])).toEqual({ text: 'sources', more: 0 });
    expect(pathParts(['a.json', 'b.json', 'c.json'])).toEqual({ text: 'a · b · c', more: 0 });
    expect(pathParts(['a.json', 'b.json', 'c.json', 'd.json'])).toEqual({
      text: 'a · b · c',
      more: 1,
    });
  });

  it('names a pipeline file by its kind, never by the id its stem is', () => {
    expect(pathParts(['groups/west/pipelines/pipeline-x7k2m9q1.json']).text).toBe('pipeline');
    expect(
      pathParts([
        'groups/west/sources.json',
        'groups/west/pipelines/pipeline-x7k2m9q1.json',
        'shared/pipelines/pipeline-a1b2c3d4.json',
        'groups/west/routes.json',
      ]),
    ).toEqual({ text: 'sources · 2 pipelines · routes', more: 0 });
  });

  it('counts the files behind the entries it does not show', () => {
    expect(
      pathParts([
        'a.json',
        'b.json',
        'c.json',
        'pipelines/pipeline-1.json',
        'pipelines/pipeline-2.json',
      ]),
    ).toEqual({ text: 'a · b · c', more: 2 });
  });

  it('names a path the way `label` does, where it does', () => {
    const label = (path: string) =>
      path === 'groups/west/pipelines/pipeline-x7k2m9q1.json' ? 'pipeline orders' : undefined;
    expect(
      pathParts(
        [
          'groups/west/pipelines/pipeline-x7k2m9q1.json',
          'groups/west/pipelines/pipeline-a1b2c3d4.json',
          'groups/west/sources.json',
        ],
        label,
      ),
    ).toEqual({ text: 'pipeline orders · pipeline · sources', more: 0 });
  });
});

describe('isPipelinePath', () => {
  it('knows a pipeline file in a group, in shared and in a bare bundle', () => {
    expect(isPipelinePath('groups/west/pipelines/pipeline-x7k2m9q1.json')).toBe(true);
    expect(isPipelinePath('shared/pipelines/pipeline-x7k2m9q1.json')).toBe(true);
    expect(isPipelinePath('pipelines/pipeline-x7k2m9q1.json')).toBe(true);
    expect(isPipelinePath('groups/west/sources.json')).toBe(false);
    expect(isPipelinePath('groups/west/pipelines/notes.txt')).toBe(false);
  });
});

describe('expiringSoon', () => {
  const DAY = 86_400_000;
  it('gives a certificate the last tenth of its life', () => {
    const cert = { notBeforeMillis: 0, notAfterMillis: 90 * DAY };
    expect(expiringSoon(cert, 80 * DAY)).toBe(false);
    expect(expiringSoon(cert, 81 * DAY)).toBe(true);
  });
});

describe('expiry', () => {
  const NOW = 1_700_000_000_000;
  const MINUTE = 60_000;
  const HOUR = 60 * MINUTE;
  const DAY = 24 * HOUR;

  it('says what to do about a deadline rather than when it is', () => {
    expect(expiry(NOW + 30 * MINUTE, NOW)).toBe('expires in 30 minutes');
    expect(expiry(NOW + 3 * HOUR, NOW)).toBe('expires in 3 hours');
    expect(expiry(NOW + 10 * DAY, NOW)).toBe('expires in 10 days');
    expect(expiry(NOW + 200 * DAY, NOW)).toBe('expires in 7 months');
    expect(expiry(NOW + 3650 * DAY, NOW)).toBe('expires in 10 years');
  });

  it('pluralizes by what is actually left', () => {
    expect(expiry(NOW + MINUTE, NOW)).toBe('expires in 1 minute');
    expect(expiry(NOW + HOUR, NOW)).toBe('expires in 1 hour');
  });

  // A page showing "expires in 0 minutes" reads as a deadline still to come.
  it('says expired once it has, including exactly on the boundary', () => {
    expect(expiry(NOW, NOW)).toBe('expired');
    expect(expiry(NOW - DAY, NOW)).toBe('expired');
  });
});
