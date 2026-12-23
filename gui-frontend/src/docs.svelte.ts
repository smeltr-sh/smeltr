// The docs panel's state (`DocsPanel.svelte`), and which docs page each part of the GUI opens in it.

import { getContext, setContext } from 'svelte';
import { destinations, sources } from '../../website/src/lib/docs-nav/connections';
import { docsGroups, pagesOf, type Group } from '../../website/src/lib/docs-nav/nav';
import type { DocsPageDto, DocsSectionDto } from './api';
import type { Route } from './nav';
import { store, stored } from './stored';

/** Where the docs are published. A docs link holds its address there, so it also opens in a tab of its own. */
export const SITE = 'https://smeltr.sh';

const WIDTH_KEY = 'smeltr-docs-panel-width';

/** A place in the docs: a page, and a section of it by id, or a setting of it by its name in the file. Where the page
 * has no entry for the setting, the place is the section. Coming back to one restores how far it was scrolled, and
 * unfolds On this page (`toc`) if it was unfolded. */
type Place = { path: string; section: string; setting?: string; scroll?: number; toc?: boolean };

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
  /** The width a person dragged the panel to, remembered in this browser, or null before that. The panel keeps it
   * within limits. */
  width = $state(stored(WIDTH_KEY));

  /** Opens `to`, `/docs/<page>` or `/docs/<page>#<section>`, at its entry for `setting` where it has one. */
  open(to: string, setting?: string) {
    if (this.at) this.trail = [...this.trail, this.at];
    const [path, section = ''] = to.split('#');
    this.show({ path, section, setting });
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

  resize(px: number) {
    this.width = `${px}px`;
    store(WIDTH_KEY, this.width);
  }

  private show(place: Place | null) {
    this.at = place;
    this.query = '';
    this.contents = false;
    this.focus = place !== null;
  }
}

export const docs = new Docs();

/** What a click on a docs link does: the page opens in the panel, at its entry for `setting` where one is given,
 * unless the click asks for a tab. */
export function follow(e: MouseEvent, setting?: string) {
  const link = (e.target as Element).closest('a')?.href ?? '';
  if (!link.startsWith(`${SITE}/docs`) || e.ctrlKey || e.metaKey || e.shiftKey) return;
  e.preventDefault();
  docs.open(link.slice(SITE.length), setting);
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

/** The id in the panel of the entry for `setting`, which no heading has. A setting inside another, `outer.inner`, is
 * described in the outer setting's entry. */
export function settingId(setting: string): string {
  return `setting:${setting.split('.')[0]}`;
}

/** What the panel can open at: each section, and in one that lists settings, each setting. A setting's entry starts
 * with its name as code (`SettingsTable.svelte`, by way of `docs-markdown.js`). Two spaces follow the name, or for a
 * startup setting, `env` and its environment variable. A startup setting's name is its entry's id, which docs links
 * use. */
export function partsOf(page: DocsPageDto): { id: string; text: string }[] {
  return page.sections.flatMap((s) => {
    const [opening, ...settings] = sectionText(page.path, s).split(/^(?=`[^`\n]+` (?: |env ))/m);
    return [
      { id: s.id, text: opening },
      ...settings.map((text) => {
        const [, name, after] = text.split('`');
        return { id: after === ' env ' ? name : settingId(name), text };
      }),
    ];
  });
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
  graph: '/docs/map',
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
    agents: '/docs/agent#turn-on',
    license: '/docs',
    alerts: '/docs/operations#alerts',
    logging: '/docs/operations#logs',
  },
  'agent-permissions': '/docs/agent#instructions',
  agent: '/docs/agent#ask',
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

const PATH = Symbol('docs path');

/** Makes `path` the docs of everything drawn inside this component. While `path` is undefined, the surrounding
 * component's docs apply. */
export function provideDocs(path: () => string | undefined) {
  const around = docsHere();
  setContext(PATH, () => path() ?? around());
}

/** The docs of where this component is drawn, or undefined where the panel cannot open. */
export function docsHere(): () => string | undefined {
  return getContext<(() => string | undefined) | undefined>(PATH) ?? (() => undefined);
}
