// The docs panel's state (`DocsPanel.svelte`), and which docs page each part of the GUI opens in it.

import { destinations, sources } from '../../website/src/lib/docs-nav/connections';
import { docsGroups, pagesOf, type Group } from '../../website/src/lib/docs-nav/nav';
import type { DocsPageDto, DocsSectionDto } from './api';
import type { Route } from './nav';

/** Where the docs are published. A docs link holds its address there, so it also opens in a tab of its own. */
export const SITE = 'https://smeltr.sh';

/** A place in the docs: a page, and a section of it by id. Coming back to one restores how far it was scrolled,
 * and unfolds On this page (`toc`) if it was unfolded. */
type Place = { path: string; section: string; scroll?: number; toc?: boolean };

/** What the panel shows. It lives here rather than in the panel because the panel is drawn afresh when a dialog opens
 * over the page: everything outside an open dialog is inert, so the dialog draws the panel itself. */
class Docs {
  /** What is being read, or null while the panel is closed. */
  at = $state.raw<Place | null>(null);
  /** The places read before `at`, the last one last. */
  trail = $state.raw<Place[]>([]);
  /** The page `at` names, once read. */
  page = $state.raw<DocsPageDto | null>(null);
  query = $state('');
  contents = $state(false);
  /** Whether the panel is to take the focus, as it does when a place opens, but not when a dialog draws it afresh. */
  focus = $state(false);
  /** The open dialogs, the topmost last. */
  dialogs = $state.raw<string[]>([]);

  /** Opens `to`, `/docs/<page>` or `/docs/<page>#<section>`. */
  open(to: string) {
    if (this.at) this.trail = [...this.trail, this.at];
    const [path, section = ''] = to.split('#');
    this.show({ path, section });
  }

  /** Closes the panel if it shows `to`. Otherwise opens `to`. */
  toggle(to: string) {
    const { path, section } = this.at ?? {};
    if ([path, section].filter(Boolean).join('#') === to) this.close();
    else this.open(to);
  }

  back() {
    const last = this.trail.at(-1);
    if (!last) return;
    this.trail = this.trail.slice(0, -1);
    this.show(last);
  }

  close() {
    this.trail = [];
    this.show(null);
  }

  private show(place: Place | null) {
    this.at = place;
    this.query = '';
    this.contents = false;
    this.focus = place !== null;
  }
}

export const docs = new Docs();

/** What a click on a docs link does: the page opens in the panel, unless the click asks for a tab. */
export function follow(e: MouseEvent) {
  const link = (e.target as Element).closest('a')?.href ?? '';
  if (!link.startsWith(`${SITE}/docs`) || e.ctrlKey || e.metaKey || e.shiftKey) return;
  e.preventDefault();
  docs.open(link.slice(SITE.length));
}

/** The sidebar group that holds the page at `path`. */
export function groupOf(path: string): Group | undefined {
  return docsGroups.find((g) => pagesOf(g).some((l) => l.href === path));
}

/** A section's Markdown as the panel shows it: under a title of the panel's own, without the images, which only the
 * website has, or the caption that follows each, and with each docs link as its address there. */
export function sectionText(path: string, section: DocsSectionDto): string {
  const text = section.level === 1 ? section.text.replace(/^[^]*?^# .*$/m, '') : section.text;
  return text
    .replace(/(?:^[ \t]*!\[.*\s*)+.*$/gm, '')
    .replaceAll('](/', `](${SITE}/`)
    .replaceAll('](#', `](${SITE}${path}#`);
}

/** A search hit's snippet, which is cut from Markdown, as plain text. Its heading is left out: the hit shows it. */
export function snippetText(snippet: string): string {
  return snippet
    .replace(/^#+ .*$/gm, '')
    .replace(/!?\[([^\]]*)\]\([^)]*\)?/g, '$1')
    .replace(/[*`|]|-{3,}|\\(?=[^\w\s])/g, '')
    .replace(/\s+/g, ' ')
    .trim();
}

/** The docs of each page of the GUI, or of each tab of a page that has them. */
const PAGE_DOCS: {
  [P in Route['page']]: Extract<Route, { page: P }> extends { section: infer S extends string }
    ? Record<S, string>
    : string;
} = {
  status: '/docs/operations',
  issues: '/docs/troubleshooting',
  metrics: '/docs/logs-metrics',
  logs: '/docs/logs-metrics',
  graph: '/docs',
  destinations: '/docs/destinations',
  samples: '/docs/capture-sample',
  tests: '/docs/steps#verify',
  pipelines: '/docs/steps',
  pipeline: '/docs/steps',
  lookups: '/docs/steps/lookup#lookup-tables',
  grok: '/docs/steps/parser#custom-grok-patterns',
  schemas: '/docs/schemas',
  routes: '/docs/routing/records',
  file: '/docs/git/configuration',
  changes: '/docs/review',
  review: '/docs/review',
  history: '/docs/review#rollback',
  workers: { workers: '/docs/operations', enrollment: '/docs/enroll-worker/host' },
  groups: '/docs/operations',
  secrets: { secrets: '/docs/secrets', key: '/docs/secrets#encryption-key' },
  certificates: '/docs/certificates',
  accounts: {
    accounts: '/docs/accounts',
    roles: '/docs/accounts#roles',
    oidc: '/docs/accounts#oidc',
  },
  system: {
    general: '/docs/upgrade#new-release',
    sessions: '/docs/accounts#sessions',
    certificates: '/docs/certificates#source',
    git: '/docs/git/external-host',
    agents: '/docs',
    license: '/docs',
    alerts: '/docs/operations#alerts',
    logging: '/docs/operations#logs',
  },
  'agent-permissions': '/docs',
  agent: '/docs',
};

/** The docs of a page of the GUI. */
export function docsFor(route: Route): string {
  const to: string | Record<string, string> = PAGE_DOCS[route.page];
  return typeof to === 'string' ? to : to[(route as { section: string }).section];
}

/** The docs of an object's type, by the GUI's name for the type, or of its `noun` where the type has no page. */
export function docsOfType(noun: string, type: string): string {
  const kind =
    noun === 'source'
      ? sources.find((k) => k.id === type)
      : destinations.find((k) => k.type === type);
  return kind?.href ?? `/docs/${noun}s`;
}
