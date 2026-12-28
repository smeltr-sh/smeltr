import { ICONS } from './icons';
import type { Glyph } from './stepGlyphs';
import { SYSTEM_GLYPHS } from './systemGlyphs';

/** The sign each rail item carries (STYLE_GUIDE.md, Glyphs), keyed by the item's label in `nav.ts`. */
export const RAIL_GLYPHS: Record<string, Glyph> = {
  // A pulse: the fleet is running.
  Status: { d: 'M6 31 H18 L27 10 L37 39 L42 31 H58 V37 H46 L37 57 L27 26 L22 37 H6 Z' },
  // A mark in a disc: something wants attention.
  Issues: {
    d: 'M8 32 A24 24 0 1 0 56 32 A24 24 0 1 0 8 32 Z M29 16 H35 V37 H29 Z M29 42 H35 V48 H29 Z',
    evenodd: true,
  },
  // smeltr's own logs, the same droplet the map draws for them.
  Logs: SYSTEM_GLYPHS.logs,
  // The droplet smeltr's own metrics leave by on the map.
  Metrics: SYSTEM_GLYPHS.metrics,
  // Leaving an edge: where rows enter the fleet.
  Sources: { d: 'M8 12 H15 V52 H8 Z M20 29 H42 V18 L58 32 L42 46 V35 H20 Z' },
  // An arrow through a block: rows worked on inside it.
  Pipelines: {
    d: 'M16 10 H48 A8 8 0 0 1 56 18 V46 A8 8 0 0 1 48 54 H16 A8 8 0 0 1 8 46 V18 A8 8 0 0 1 16 10 Z M18 17 A3 3 0 0 0 15 20 V44 A3 3 0 0 0 18 47 H46 A3 3 0 0 0 49 44 V20 A3 3 0 0 0 46 17 Z M19 29 H32 V21 L44 32 L32 43 V35 H19 Z',
    evenodd: true,
  },
  // Arriving at an edge: where rows leave the fleet.
  Destinations: { d: 'M6 29 H28 V18 L44 32 L28 46 V35 H6 Z M49 12 H56 V52 H49 Z' },
  // One line splitting in two: which rows go where.
  Routes: {
    d: 'M6 29 H26 L40 15 H48 V7 L60 18 L48 29 V21 H43 L32 32 L43 43 H48 V35 L60 46 L48 57 V49 H40 L26 35 H6 Z',
  },
  // A stack of records: samples, lookup tables, grok patterns.
  Resources: {
    d: 'M10 14 A22 7 0 0 1 54 14 A22 7 0 0 1 10 14 Z M10 22 A22 7 0 0 0 54 22 V30 A22 7 0 0 1 10 30 Z M10 38 A22 7 0 0 0 54 38 V46 A22 7 0 0 1 10 46 Z',
  },
  // A line forking off a line.
  Branches: {
    d: 'M18 14 H25 V50 H18 Z M25 40 C38 40 44 34 44 24 V14 H51 V24 C51 38 41 47 25 47 Z M15 12 A6.5 6.5 0 1 1 28 12 A6.5 6.5 0 1 1 15 12 Z M15 52 A6.5 6.5 0 1 1 28 52 A6.5 6.5 0 1 1 15 52 Z M41 12 A6.5 6.5 0 1 1 54 12 A6.5 6.5 0 1 1 41 12 Z',
  },
  // A commit log: the Branches line, unforked, each commit a row.
  History: {
    d: 'M12.5 14 H19.5 V50 H12.5 Z M9.5 14 A6.5 6.5 0 1 1 22.5 14 A6.5 6.5 0 1 1 9.5 14 Z M28 10 H52 L55 18 H25 Z M9.5 32 A6.5 6.5 0 1 1 22.5 32 A6.5 6.5 0 1 1 9.5 32 Z M28 28 H52 L55 36 H25 Z M9.5 50 A6.5 6.5 0 1 1 22.5 50 A6.5 6.5 0 1 1 9.5 50 Z M28 46 H52 L55 54 H25 Z',
  },
  // A host: two rack units.
  Workers: {
    d: 'M16 16 H48 L52 30 H12 Z M20 20 H28 V26 H20 Z M16 36 H48 L52 50 H12 Z M20 40 H28 V46 H20 Z',
    evenodd: true,
  },
  'Worker groups': ICONS.workerGroup,
  Secrets: ICONS.credential,
  // A card with its text lines and a seal under it.
  Certificates: {
    d: 'M8 8 H56 V38 H8 Z M13 13 V33 H51 V13 Z M19 18 H45 V22 H19 Z M19 25 H37 V29 H19 Z M32 39 A8 8 0 1 1 32 55 A8 8 0 1 1 32 39 Z',
    evenodd: true,
  },
  Accounts: ICONS.person,
  // Something about this leader an administrator chooses: two sliders.
  System: {
    d: 'M10 20 H46 L50 27 H6 Z M32 13 H42 V34 H32 Z M10 39 H46 L50 46 H6 Z M16 32 H26 V53 H16 Z',
  },
};
