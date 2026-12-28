// Times from the leader arrive as unix seconds. Everything that shows one
// shows how long ago it was, because "40m ago" is the question being asked
// and a timestamp is not.

/** How long ago `unixSeconds` was, at the coarsest unit that still says
 * something: seconds under a minute, then minutes, hours and days. */
export function ago(unixSeconds: number, now: number = Date.now()): string {
  const s = Math.max(0, Math.floor(now / 1000 - unixSeconds));
  if (s < 60) return `${s}s ago`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.floor(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.floor(h / 24)}d ago`;
}

/** When `unixMillis` runs out, as a whole phrase, at the coarsest unit that
 * still says something. For a deadline somebody is deciding whether to act
 * on: a certificate to replace, an enrollment code to spend before it lapses.
 * Says "in 12 days" rather than a date, because the date is not the question. */
export function expiry(unixMillis: number, now: number = Date.now()): string {
  const left = unixMillis - now;
  if (left <= 0) return 'expired';
  const minutes = Math.floor(left / 60_000);
  if (minutes < 60) return `expires in ${count(minutes, 'minute')}`;
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return `expires in ${count(hours, 'hour')}`;
  const days = Math.floor(hours / 24);
  if (days < 90) return `expires in ${count(days, 'day')}`;
  const months = Math.round(days / 30);
  if (months < 24) return `expires in ${count(months, 'month')}`;
  return `expires in ${count(Math.round(days / 365), 'year')}`;
}

const DAY = 86_400_000;

/** Whether a certificate is running out, by the leader's rule for its warning
 * (`leader::warnings::notice_millis`): within the last tenth of its life. */
export function expiringSoon(
  cert: { notBeforeMillis: number; notAfterMillis: number },
  now: number = Date.now(),
): boolean {
  const notice = (cert.notAfterMillis - cert.notBeforeMillis) / 10;
  return cert.notAfterMillis - now <= notice;
}

/** Time left until `unixMillis`, to the second, such as `1 day 06:22:51`: for a moment somebody is
 * watching arrive, where the page ticks it each second. */
export function countdown(unixMillis: number, now: number = Date.now()): string {
  const left = Math.max(0, Math.floor((unixMillis - now) / 1000));
  const days = Math.floor(left / 86_400);
  const pad = (n: number) => String(n).padStart(2, '0');
  const clock = `${pad(Math.floor(left / 3600) % 24)}:${pad(Math.floor(left / 60) % 60)}:${pad(left % 60)}`;
  return days > 0 ? `${count(days, 'day')} ${clock}` : clock;
}

/** Wall-clock `HH:MM`, local time -- the axis under a chart spanning real time, where "how
 * long ago" is the wrong question because both ends are on screen at once. */
export function clockTime(unixMillis: number): string {
  const d = new Date(unixMillis);
  return `${String(d.getHours()).padStart(2, '0')}:${String(d.getMinutes()).padStart(2, '0')}`;
}

/** A month, day and local `HH:MM`, such as `Oct 17, 22:40` -- for a list sorted by when its rows were made,
 * where the rows are read against each other rather than against now. */
export function dateTime(unixSeconds: number): string {
  const d = new Date(unixSeconds * 1000);
  const day = d.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  return `${day}, ${clockTime(unixSeconds * 1000)}`;
}

/** A date and its local time of day, such as `Oct 25, 2026, 1:59 AM`: for a moment somebody is waiting on,
 * where the year can differ from this one. */
export function localDateTime(unixMillis: number): string {
  return new Date(unixMillis).toLocaleString(undefined, {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    hour: 'numeric',
    minute: '2-digit',
  });
}

/** Milliseconds as a `datetime-local` input takes them: the operator's own
 * clock, since that is the clock they read a time off. */
export function toLocalInput(millis: number): string {
  const d = new Date(millis);
  const pad = (n: number, width = 2) => String(n).padStart(width, '0');
  // Read off the local clock, not worked out from `getTimezoneOffset`: that drops the seconds an old offset had, so a
  // year half typed, such as 0002, would come back a minute off and overwrite what is being typed.
  return `${pad(d.getFullYear(), 4)}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${clockTime(millis)}`;
}

/** The browser's offset from UTC at `millis`, such as `UTC-5` or `UTC+5:30`, and `UTC` for none. */
export function utcOffset(millis: number): string {
  const east = -new Date(millis).getTimezoneOffset();
  if (east === 0) return 'UTC';
  const minutes = Math.abs(east) % 60;
  const hours = Math.floor(Math.abs(east) / 60);
  return `UTC${east < 0 ? '-' : '+'}${hours}${minutes ? `:${String(minutes).padStart(2, '0')}` : ''}`;
}

/** `millis` on UTC's clock, such as `14:00 UTC`, with its date when that differs from the browser's
 * date: `Dec 2, 02:00 UTC`. */
export function utcTime(millis: number): string {
  const utc = new Date(millis);
  const clock = `${utc.toISOString().slice(-13, -8)} UTC`;
  if (utc.getUTCDate() === utc.getDate()) return clock;
  const day = utc.toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });
  return `${day}, ${clock}`;
}

/** What a `datetime-local` input holds, as milliseconds; `undefined` while it holds no whole time. */
export function fromLocalInput(text: string): number | undefined {
  const millis = new Date(text).getTime();
  return Number.isNaN(millis) ? undefined : millis;
}

/** How long a span of `millis` lasted, cut to whole minutes under two hours, whole hours under two
 * days and whole days past that, such as `55 minutes` or `9 hours`: the leader words a span so
 * (`warnings::humanize_secs`). */
export function lasted(millis: number): string {
  const minutes = Math.floor(millis / 60_000);
  if (minutes < 120) return count(minutes, 'minute');
  const hours = Math.floor(minutes / 60);
  if (hours < 48) return count(hours, 'hour');
  return count(Math.floor(hours / 24), 'day');
}

/** `n` with its noun, thousands separated, the noun pluralized by adding an s unless `plural` gives its plural. */
export function count(n: number, what: string, plural = `${what}s`): string {
  return `${n.toLocaleString()} ${n === 1 ? what : plural}`;
}

/** `a`, `a or b`, `a, b or c`. */
export function listed(names: string[], word: string): string {
  return names.length < 2
    ? names.join('')
    : `${names.slice(0, -1).join(', ')} ${word} ${names[names.length - 1]}`;
}

/** A commit, short enough to read and long enough to name one. */
export function shortCommit(commit: string): string {
  return commit.slice(0, 7);
}

/** A bundle path as the object it holds: `groups/west/sources.json` is
 * `sources`. The prefix says which group, which the page showing it already
 * said. */
export function shortPath(path: string): string {
  return path
    .replace(/^groups\/[^/]+\//, '')
    .replace(/^shared\//, '')
    .replace(/\.json$/, '');
}

/** Whether `path` holds one pipeline, in a group or in `shared/`. Its stem is the pipeline's id, a key no
 * reader chose, so it is never shown as a name. */
export function isPipelinePath(path: string): boolean {
  return /^(?:groups\/[^/]+\/|shared\/)?pipelines\/[^/]+\.json$/.test(path);
}

/** The first `limit` of `paths`, named as objects, and how many files it leaves out. `label` names a path
 * when it can -- a pipeline file by its pipeline's name, on a page that holds the names -- and a path it
 * does not name is its `shortPath`, except that every unnamed pipeline file is one entry, `pipeline` or
 * `2 pipelines`, where the first of them stood. */
export function pathParts(
  paths: string[],
  label: (path: string) => string | undefined = () => undefined,
  limit = 3,
): { text: string; more: number } {
  if (paths.length === 0) return { text: '—', more: 0 };
  const entries: { text: string; files: number }[] = [];
  let pipelines: { text: string; files: number } | null = null;
  for (const path of paths) {
    const named = label(path);
    if (named !== undefined) {
      entries.push({ text: named, files: 1 });
    } else if (isPipelinePath(path)) {
      if (!pipelines) entries.push((pipelines = { text: '', files: 0 }));
      pipelines.files += 1;
      pipelines.text = pipelines.files === 1 ? 'pipeline' : count(pipelines.files, 'pipeline');
    } else {
      entries.push({ text: shortPath(path), files: 1 });
    }
  }
  const shown = entries.slice(0, limit);
  const rest = entries.slice(limit).reduce((n, e) => n + e.files, 0);
  return { text: shown.map((e) => e.text).join(' · '), more: rest };
}
