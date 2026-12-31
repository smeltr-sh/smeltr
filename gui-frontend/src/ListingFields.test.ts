import { describe, expect, it } from 'vitest';
import type { ListingSettings } from './api/types';
import { LISTED } from './sources';
import { render } from 'svelte/server';
import ListingFields, {
  listingModified,
  setAfterCommit,
  readWhenOrder,
  setReadWhen,
  setStart,
} from './ListingFields.svelte';

describe('what a listing source does after commit', () => {
  it('writes nothing for keep, the default', () => {
    const d: ListingSettings = { afterCommit: 'delete' };
    setAfterCommit(d, 'keep');
    expect(d).toEqual({});
  });

  it('drops the move prefix with anything but move', () => {
    const d: ListingSettings = { afterCommit: 'move', movePrefix: 'done/' };
    setAfterCommit(d, 'delete');
    expect(d).toEqual({ afterCommit: 'delete' });
  });

  it('keeps a start at new objects whatever happens after commit', () => {
    const d: ListingSettings = {};
    setStart(d, 'new');
    setAfterCommit(d, 'delete');
    expect(d).toEqual({ start: 'new', afterCommit: 'delete' });
    const { body } = render(ListingFields, {
      props: {
        value: d,
        noun: 'object',
        within: 'bucket',
        readWhen: 'immediately',
        inRanges: true,
        show: 'main',
      },
    });
    expect(body).not.toMatch(/<option value="new" disabled/);
  });

  it('offers move only beside a prefix, since every key is under an empty one', () => {
    const offered = (value: ListingSettings) => {
      const { body } = render(ListingFields, {
        props: {
          value,
          noun: 'object',
          within: 'bucket',
          readWhen: 'immediately',
          inRanges: true,
          show: 'main',
        },
      });
      return !/<option value="move" disabled/.test(body);
    };
    expect(offered({})).toBe(false);
    expect(offered({ prefix: '/' })).toBe(false);
    expect(offered({ prefix: 'incoming/' })).toBe(true);
  });

  it('writes nothing for a start at everything, the default', () => {
    const d: ListingSettings = { start: 'new' };
    setStart(d, 'everything');
    expect(d).toEqual({});
  });
});

describe('when a listing source reads what it lists', () => {
  it("writes nothing for the kind's own", () => {
    const d: ListingSettings = { readWhen: 'settled' };
    setReadWhen(d, 'unchanged', 'unchanged');
    expect(d).toEqual({});
    setReadWhen(d, 'immediately', 'unchanged');
    expect(d).toEqual({ readWhen: 'immediately' });
  });

  it("shows the kind's own when none is set", () => {
    const shown = (value: ListingSettings, readWhen: 'immediately' | 'unchanged') => {
      const { body } = render(ListingFields, {
        props: {
          value,
          noun: 'blob',
          within: 'container',
          readWhen,
          inRanges: false,
          show: 'advanced',
        },
      });
      return /<select[^>]*>[\s\S]*?<option value="(\w+)" selected/.exec(body)?.[1];
    };
    expect(shown({}, 'unchanged')).toBe('unchanged');
    expect(shown({}, 'immediately')).toBe('immediately');
    expect(shown({ readWhen: 'settled' }, 'unchanged')).toBe('settled');
  });
});

describe('the listing Advanced marker', () => {
  it("is on only for a poll interval, list connections or a read when off the kind's own", () => {
    expect(listingModified({}, 'immediately')).toBe(false);
    expect(listingModified({ pollIntervalSecs: 60 }, 'immediately')).toBe(false);
    expect(listingModified({ pollIntervalSecs: 300 }, 'immediately')).toBe(true);
    expect(listingModified({ listConnections: 1 }, 'immediately')).toBe(false);
    expect(listingModified({ listConnections: 16 }, 'immediately')).toBe(true);
    expect(listingModified({ afterCommit: 'delete', prefix: 'app/' }, 'immediately')).toBe(false);
    expect(listingModified({ readWhen: 'unchanged' }, 'unchanged')).toBe(false);
    expect(listingModified({ readWhen: 'settled' }, 'unchanged')).toBe(true);
    expect(listingModified({ readWhen: 'unchanged' }, 'immediately')).toBe(true);
  });
});

describe("each listing source's default read when", () => {
  it('is the one the load gives it (`load::shared::files::to_list`)', () => {
    expect(LISTED.s3List.readWhen).toBe('immediately');
    expect(LISTED.gcsList.readWhen).toBe('immediately');
    expect(LISTED.azureBlobList.readWhen).toBe('unchanged');
    expect(LISTED.sftp.readWhen).toBe('unchanged');
  });
});

describe('list connections', () => {
  it('is offered only for the kinds whose load takes it (`load::source::objects`)', () => {
    const offered = (['s3List', 'gcsList', 'azureBlobList', 'sftp'] as const).filter((type) => {
      const props = { value: {}, show: 'advanced' as const, ...LISTED[type] };
      return render(ListingFields, { props }).body.includes('list connections');
    });
    expect(offered).toEqual(['s3List', 'gcsList']);
  });
});

describe('the read when choices', () => {
  it("offer the kind's default first", () => {
    expect(readWhenOrder('unchanged')).toEqual(['unchanged', 'immediately', 'settled']);
    expect(readWhenOrder('immediately')).toEqual(['immediately', 'unchanged', 'settled']);
    const { body } = render(ListingFields, {
      props: {
        value: {},
        noun: 'file',
        within: 'directory',
        readWhen: 'unchanged',
        inRanges: false,
        show: 'advanced',
      },
    });
    const options = [...body.matchAll(/<option value="(\w+)"/g)].map((m) => m[1]);
    expect(options.slice(-3)).toEqual(['unchanged', 'immediately', 'settled']);
    const help = body.replace(/<[^>]+>/g, '');
    expect(help.indexOf('unchanged fits')).toBeLessThan(help.indexOf('immediately fits'));
    expect(help).toMatch(/the same\.\s+immediately fits/);
  });
});
