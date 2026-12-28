import { error } from '@sveltejs/kit';
import { reference, unreleased, type Reference } from '#lib/api-reference.ts';
import { newestFirst } from '#lib/release.ts';

const recorded = import.meta.glob<Reference>('/src/lib/api-releases/*.json', {
  import: 'default',
});
const releases = Object.keys(recorded)
  .map((file) => file.replace(/^.*\/|\.json$/g, ''))
  .sort(newestFirst);
const choices = [...releases, unreleased];

export const entries = () => [{}, ...choices.map((release) => ({ release }))];

async function kept(release: string) {
  return release === unreleased ? reference : recorded[`/src/lib/api-releases/${release}.json`]();
}

// The leader's docs panel and the site's search read the page that names no release, so that page shows this commit's
// API. On the site, it opens the newest release.
export async function load({ params: { release } }: { params: { release?: string } }) {
  if (release && !choices.includes(release)) error(404, 'No API reference for this release');
  return {
    release,
    choices,
    ...(await kept(release ?? unreleased)),
    newest: await kept(choices[0]),
    nav: '/docs/api/routes',
    openapi: `/docs/api/${release ?? unreleased}/openapi.json`,
  };
}
