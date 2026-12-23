import { byCategory, destinations, sourceGroups, sources, type Connection } from './connections.ts';

export type Link = { href: string; title: string };
/** A sidebar entry: a page, or a heading over its pages. */
export type Entry = Link | { title: string; links: Link[] };
/** A sidebar group. It starts folded, except on its own pages, and folds or opens on a click. */
export type Group = { title: string; links: Entry[] };

/** The pages a sidebar group or entry holds. */
export function pagesOf(at: Group | Entry): Link[] {
  return 'href' in at ? [at] : at.links.flatMap(pagesOf);
}

/** The Pipeline reference pages, one per step type, in order of title. */
export const stepPages = [
  { href: '/docs/steps/call', title: 'Call' },
  { href: '/docs/steps/code', title: 'Code' },
  { href: '/docs/steps/comment', title: 'Comment' },
  { href: '/docs/steps/drop', title: 'Drop' },
  { href: '/docs/steps/eval', title: 'Eval' },
  { href: '/docs/steps/if', title: 'If' },
  { href: '/docs/steps/lookup', title: 'Lookup' },
  { href: '/docs/steps/parser', title: 'Parser' },
  { href: '/docs/steps/remove', title: 'Remove' },
  { href: '/docs/steps/rename', title: 'Rename' },
  { href: '/docs/steps/unroll', title: 'Unroll' },
];

function categoryLinks(kinds: Connection[], order?: string[]): Entry[] {
  return byCategory(kinds, order).map(({ category, kinds }) => ({
    title: category,
    links: kinds.map(({ href, name }) => ({ href, title: name })),
  }));
}

/** The docs sidebar's groups, on the website and in the GUI's docs panel. */
export const docsGroups: Group[] = [
  {
    title: 'Getting started',
    links: [
      { href: '/docs/what-is-smeltr', title: 'What is Smeltr?' },
      { href: '/docs/getting-started', title: 'Set up Smeltr' },
      {
        title: 'Install a leader',
        links: [
          { href: '/docs/install-leader/binary', title: 'Binary' },
          { href: '/docs/install-leader/container', title: 'Container' },
          { href: '/docs/install-leader/kubernetes', title: 'Kubernetes' },
        ],
      },
      { href: '/docs/first-login', title: 'First login' },
      { href: '/docs/https', title: 'HTTPS' },
      {
        title: 'Enroll a worker',
        links: [
          { href: '/docs/enroll-worker/host', title: 'On a host' },
          { href: '/docs/enroll-worker/kubernetes', title: 'On Kubernetes' },
          { href: '/docs/enroll-worker/sizing', title: 'Size a worker' },
        ],
      },
    ],
  },
  {
    title: 'Build and deploy',
    links: [
      { href: '/docs/first-pipeline', title: 'Build your first pipeline' },
      { href: '/docs/review', title: 'Review & deploy' },
      { href: '/docs/move-pipeline', title: 'Move a pipeline' },
      {
        title: 'Git & configuration',
        links: [
          { href: '/docs/git/configuration', title: 'How Git is used' },
          { href: '/docs/git/external-host', title: 'External Git host' },
        ],
      },
      { href: '/docs/capture-sample', title: 'Capture a sample' },
      { href: '/docs/schemas', title: 'Schemas' },
      { href: '/docs/find-a-value', title: 'Find a value in every table' },
      {
        title: 'Routing',
        links: [
          { href: '/docs/routing/records', title: 'Routing records' },
          { href: '/docs/routing/exceptions', title: 'Exceptions' },
        ],
      },
    ],
  },
  {
    title: 'Administration',
    links: [
      { href: '/docs/certificates', title: 'Certificates & TLS' },
      { href: '/docs/accounts', title: 'Accounts & access' },
      { href: '/docs/secrets', title: 'Secrets & credentials' },
      { href: '/docs/agent', title: 'AI agent' },
      { href: '/docs/reference', title: 'Administrator settings' },
    ],
  },
  {
    title: 'API',
    links: [
      { href: '/docs/api', title: 'Get started' },
      { href: '/docs/api/access', title: 'Authentication and errors' },
      { href: '/docs/api/configuration', title: 'Areas and pipelines' },
      { href: '/docs/api/preview', title: 'Captures and previews' },
      { href: '/docs/api/deployment', title: 'Review and deployment' },
      { href: '/docs/api/monitoring', title: 'Workers, logs and metrics' },
      { href: '/docs/api/admin', title: 'Keys, secrets and enrollment' },
      { href: '/docs/api/docs', title: 'Documentation and agents' },
      { href: '/docs/api/routes', title: 'API reference' },
    ],
  },
  {
    title: 'Operations',
    links: [
      { href: '/docs/operations', title: 'Operate the fleet' },
      { href: '/docs/map', title: 'Map' },
      { href: '/docs/upgrade', title: 'Upgrade' },
      { href: '/docs/release-extras', title: 'Release extras' },
      { href: '/docs/logs-metrics', title: 'Logs & metrics' },
      { href: '/docs/delivery', title: 'Delivery' },
      { href: '/docs/backup-recovery', title: 'Backup & recovery' },
      { href: '/docs/troubleshooting', title: 'Troubleshooting' },
    ],
  },
  {
    title: 'Smeltr language',
    links: [{ href: '/docs/code-reference', title: 'Language reference' }],
  },
  {
    title: 'Pipeline steps',
    links: [{ href: '/docs/steps', title: 'Overview' }, ...stepPages],
  },
  {
    title: 'Sources',
    links: [
      { href: '/docs/sources', title: 'Overview' },
      ...categoryLinks(
        sources,
        sourceGroups.map((g) => g.category),
      ),
    ],
  },
  {
    title: 'Destinations',
    links: [{ href: '/docs/destinations', title: 'Overview' }, ...categoryLinks(destinations)],
  },
];
