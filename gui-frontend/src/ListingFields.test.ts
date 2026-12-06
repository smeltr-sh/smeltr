import { describe, expect, it } from 'vitest';
import type { ListingSettings } from './api';
import { render } from 'svelte/server';
import ListingFields, { listingModified, setAfterCommit, setStart } from './ListingFields.svelte';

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
      props: { value: d, noun: 'object', within: 'bucket', show: 'main' },
    });
    expect(body).not.toMatch(/<option value="new" disabled/);
  });

  it('offers move only beside a prefix, since every key is under an empty one', () => {
    const offered = (value: ListingSettings) => {
      const { body } = render(ListingFields, {
        props: { value, noun: 'object', within: 'bucket', show: 'main' },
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

describe('the listing Advanced marker', () => {
  it('is on only for a poll interval off its default', () => {
    expect(listingModified({})).toBe(false);
    expect(listingModified({ pollIntervalSecs: 60 })).toBe(false);
    expect(listingModified({ pollIntervalSecs: 300 })).toBe(true);
    expect(listingModified({ afterCommit: 'delete', prefix: 'app/' })).toBe(false);
  });
});
