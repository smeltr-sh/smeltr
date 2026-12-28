import type { Glyph } from './stepGlyphs';

/** The signs the pages draw beside a name or in place of one (STYLE_GUIDE.md, Glyphs). */
export const ICONS = {
  // A speech bubble: the agent is someone to talk to.
  agent: {
    d: 'M14 14 H50 A6 6 0 0 1 56 20 V40 A6 6 0 0 1 50 46 H30 L18 56 V46 H14 A6 6 0 0 1 8 40 V20 A6 6 0 0 1 14 14 Z',
  },
  // How far back a chart reaches: a clock face.
  timeRange: {
    d: 'M32 5 A27 27 0 1 0 32.01 5 Z M32 11 A21 21 0 1 1 31.99 11 Z M29 17 H35 V30 H44 L47 36 H29 Z',
    evenodd: true,
  },
  // Take a step out of play while it stays in the pipeline: a ring struck through.
  disable: {
    d: 'M32 6 A26 26 0 1 1 32 58 A26 26 0 1 1 32 6 Z M32 11 A21 21 0 1 0 32 53 A21 21 0 1 0 32 11 Z M18.21 14.67 L49.33 45.79 L45.79 49.33 L14.67 18.21 Z',
  },
  // How the records are drawn: a gear.
  view: {
    d: 'M32.0 11.0 L37.5 4.5 L42.7 6.1 L43.7 14.5 L46.8 17.2 L55.3 16.4 L57.9 21.3 L52.6 27.9 L53.0 32.0 L59.5 37.5 L57.9 42.7 L49.5 43.7 L46.8 46.8 L47.6 55.3 L42.7 57.9 L36.1 52.6 L32.0 53.0 L26.5 59.5 L21.3 57.9 L20.3 49.5 L17.2 46.8 L8.7 47.6 L6.1 42.7 L11.4 36.1 L11.0 32.0 L4.5 26.5 L6.1 21.3 L14.5 20.3 L17.2 17.2 L16.4 8.7 L21.3 6.1 L27.9 11.4 Z M32 22 A10 10 0 1 0 32 42 A10 10 0 1 0 32 22 Z',
    evenodd: true,
  },
  // A credential, wherever one is offered or guarded: a padlock.
  credential: {
    d: 'M20 30 V22 A12 12 0 0 1 44 22 V30 H38 V22 A6 6 0 0 0 26 22 V30 Z M14 30 H50 V54 H14 Z',
    evenodd: true,
  },
  // Open the Logs page narrowed to an object: lines of text, each led by a mark.
  logs: {
    d: 'M8 12 H16 V20 H8 Z M22 13 H56 V19 H22 Z M8 28 H16 V36 H8 Z M22 29 H48 V35 H22 Z M8 44 H16 V52 H8 Z M22 45 H52 V51 H22 Z',
  },
  // Open a menu, or fold the section rail open: three bars.
  menu: { d: 'M14 14 H50 L54 22 H10 Z M14 28 H50 L54 36 H10 Z M14 42 H50 L54 50 H10 Z' },
  // The actions a row carries beyond its visible ones: three squares.
  more: { d: 'M10 26 H22 V38 H10 Z M26 26 H38 V38 H26 Z M42 26 H54 V38 H42 Z', evenodd: true },
  // Open an object's editor, or edit its name in place: a pencil over the line it writes.
  edit: {
    d: 'M16 46 L18 36 L42 12 L50 20 L26 44 Z M21 40 L23 35 L27 39 L22 41 Z M13 52 H49 L53 59 H9 Z',
    evenodd: true,
  },
  // Who is signed in: a head and shoulders.
  person: { d: 'M24 22 A8 8 0 1 1 40 22 A8 8 0 1 1 24 22 Z M18 52 C18 38 46 38 46 52 Z' },
  // A stack of records, the front one whole.
  sample: {
    d: 'M7 28 H41 V57 H7 Z M14 17 H48 V46 H45 V21 H14 Z M21 6 H55 V35 H52 V10 H21 Z',
    evenodd: true,
  },
  // A clipboard with a check.
  test: {
    d: 'M24 5 H40 L42 13 H22 Z M12 13 H52 V59 H12 Z M18 19 V53 H46 V19 Z M22 36 L27 31 L31 35 L40 26 L45 31 L31 45 Z',
    evenodd: true,
  },
  // The worker's rack three times over.
  workerGroup: {
    d: 'M21.6 4.0 L42.4 4.0 L45.0 13.1 L19.0 13.1 Z M24.2 6.6 L29.4 6.6 L29.4 10.5 L24.2 10.5 Z M21.6 17.0 L42.4 17.0 L45.0 26.1 L19.0 26.1 Z M24.2 19.6 L29.4 19.6 L29.4 23.5 L24.2 23.5 Z M5.6 36.0 L26.4 36.0 L29.0 45.1 L3.0 45.1 Z M8.2 38.6 L13.4 38.6 L13.4 42.5 L8.2 42.5 Z M5.6 49.0 L26.4 49.0 L29.0 58.1 L3.0 58.1 Z M8.2 51.6 L13.4 51.6 L13.4 55.5 L8.2 55.5 Z M37.6 36.0 L58.4 36.0 L61.0 45.1 L35.0 45.1 Z M40.2 38.6 L45.4 38.6 L45.4 42.5 L40.2 42.5 Z M37.6 49.0 L58.4 49.0 L61.0 58.1 L35.0 58.1 Z M40.2 51.6 L45.4 51.6 L45.4 55.5 L40.2 55.5 Z',
    evenodd: true,
  },
} satisfies Record<string, Glyph>;
