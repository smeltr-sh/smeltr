import { describe, expect, it } from 'vitest';
import type { ListingSettings } from './api';
import { LISTED } from './sources';
import { render } from 'svelte/server';
import ListingFields, {
  listingModified,
  setAfterCommit,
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
      props: { value: d, noun: 'object', within: 'bucket', readWhen: 'immediately', show: 'main' },
    });
    expect(body).not.toMatch(/<option value="new" disabled/);
  });

  it('offers move only beside a prefix, since every key is under an empty one', () => {
    const offered = (value: ListingSettings) => {
      const { body } = render(ListingFields, {
        props: { value, noun: 'object', within: 'bucket', readWhen: 'immediately', show: 'main' },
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
        props: { value, noun: 'blob', within: 'container', readWhen, show: 'advanced' },
      });
      return /<select[^>]*>[\s\S]*?<option value="(\w+)" selected/.exec(body)?.[1];
    };
    expect(shown({}, 'unchanged')).toBe('unchanged');
    expect(shown({}, 'immediately')).toBe('immediately');
    expect(shown({ readWhen: 'settled' }, 'unchanged')).toBe('settled');
  });
});

describe('the listing Advanced marker', () => {
  it("is on only for a poll interval or a read when off the kind's own", () => {
    expect(listingModified({}, 'immediately')).toBe(false);
    expect(listingModified({ pollIntervalSecs: 60 }, 'immediately')).toBe(false);
    expect(listingModified({ pollIntervalSecs: 300 }, 'immediately')).toBe(true);
    expect(listingModified({ afterCommit: 'delete', prefix: 'app/' }, 'immediately')).toBe(false);
    expect(listingModified({ readWhen: 'unchanged' }, 'unchanged')).toBe(false);
    expect(listingModified({ readWhen: 'settled' }, 'unchanged')).toBe(true);
    expect(listingModified({ readWhen: 'unchanged' }, 'immediately')).toBe(true);
  });
});

describe("each listing source's default read when", () => {
  it('is the one the load gives it (`load::shared::to_list`)', () => {
    expect(LISTED.s3List.readWhen).toBe('immediately');
    expect(LISTED.gcsList.readWhen).toBe('immediately');
    expect(LISTED.azureBlobList.readWhen).toBe('unchanged');
    expect(LISTED.sftp.readWhen).toBe('unchanged');
  });
});
