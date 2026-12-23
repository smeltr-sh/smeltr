/** The kinds of page the index holds. A page names its kind with `data-pagefind-filter="kind:…"`. */
export type Kind = 'docs' | 'video';

export type SectionResult = {
  title: string;
  url: string;
  excerpt: string;
  /** Each match in the section, and how much it counts. */
  weighted_locations: { balanced_score: number }[];
};
export type Result = {
  url: string;
  meta: { title: string };
  /** Text around the match. Pagefind escapes the page's text before it adds its `<mark>`s. */
  excerpt: string;
  /** The page's sections that match, best match first. */
  sub_results: SectionResult[];
};
type Pagefind = {
  search: (
    query: string,
    options: { filters: { kind: Kind } },
  ) => Promise<{ results: { data: () => Promise<Result> }[] }>;
};

const score = (section: SectionResult) =>
  section.weighted_locations.reduce((sum, match) => sum + match.balanced_score, 0);

/** The pages of one kind that match `query`, best match first. Throws when the index can't load, which is always on
 * the website under `vite dev`: Pagefind writes its index after the build. */
export async function search(query: string, kind: Kind): Promise<Result[]> {
  // Pagefind writes this module after prerendering. It must remain a runtime import.
  const bundle = '/pagefind/pagefind.js';
  const pagefind: Pagefind = await import(/* @vite-ignore */ bundle);
  const found = await pagefind.search(query, { filters: { kind } });
  const pages = await Promise.all(found.results.map((result) => result.data()));
  // Pagefind gives a page's sections in page order.
  for (const page of pages) page.sub_results.sort((a, b) => score(b) - score(a));
  return pages;
}
