// @vitest-environment happy-dom
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { flushSync, mount, unmount } from 'svelte';
import LimitedInput from './LimitedInput.svelte';
import type { ByteCount } from './bytes';

const MIB = 1024 * 1024;

let field: ReturnType<typeof mount> | undefined;
let target: HTMLDivElement;
const held = $state<{ value: ByteCount | undefined }>({ value: undefined });

type Limit = { min: number; max?: number; default?: number };

function show(
  limit: Limit = { min: 2048, default: 64 * MIB },
  { bytes = true, required = false } = {},
) {
  field = mount(LimitedInput<boolean>, {
    target,
    props: {
      get value() {
        return held.value;
      },
      limit,
      bytes,
      required,
      onchange: (n: number | undefined) => (held.value = n),
    },
  });
  flushSync();
  return target.querySelector('input')!;
}

function type(input: HTMLInputElement, text: string) {
  input.value = text;
  input.dispatchEvent(new Event('input', { bubbles: true }));
  flushSync();
}

beforeEach(() => {
  target = document.createElement('div');
  document.body.append(target);
  held.value = undefined;
});

afterEach(() => {
  if (field) unmount(field);
  field = undefined;
  target.remove();
});

describe('a byte field', () => {
  it('shows an unset value as an empty box with the default as its hint', () => {
    const input = show();
    expect(input.value).toBe('');
    expect(input.placeholder).toBe('64 MiB');
  });

  it('writes nothing until typed in, and unsets again when emptied', () => {
    const input = show();
    expect(held.value).toBeUndefined();
    type(input, '128 MiB');
    expect(held.value).toBe(128 * MIB);
    type(input, '');
    expect(held.value).toBeUndefined();
    expect(input.value).toBe('');
  });

  it('refuses what is not a size, saying what empty means', () => {
    const input = show();
    type(input, 'lots');
    const refused = target.querySelector('.refused')?.textContent?.replace(/\s+/g, ' ');
    expect(refused).toContain('Empty is the default.');
    type(input, 'auto');
    expect(target.querySelector('.refused')).not.toBeNull();
  });

  it('stores a size outside its limit as shown, saying the limit', () => {
    const input = show({ min: 64 * 1024, max: 64 * MIB, default: 8 * MIB });
    type(input, '10 KiB');
    expect(held.value).toBe(10 * 1024);
    expect(input.getAttribute('aria-invalid')).toBe('true');
    expect(target.querySelector('.refused')?.textContent).toBe('From 64 KiB to 64 MiB.');
    type(input, '64 MiB');
    expect(held.value).toBe(64 * MIB);
    expect(target.querySelector('.refused')).toBeNull();
  });

  it('says only the least where the limit has no most', () => {
    const input = show();
    type(input, '1 KiB');
    expect(target.querySelector('.refused')?.textContent).toBe('At least 2 KiB.');
  });

  it('shows a stated value, and follows the store when it moves', () => {
    held.value = 32 * MIB;
    const input = show();
    expect(input.value).toBe('32 MiB');
    held.value = undefined;
    flushSync();
    expect(input.value).toBe('');
    held.value = 256 * MIB;
    flushSync();
    expect(input.value).toBe('256 MiB');
  });
});

describe('a count field', () => {
  const ports = { min: 1, max: 65535, default: 22 };
  const refusal = () => target.querySelector('.refused')?.textContent;

  it('stores a count outside its limit as shown, and keeps a fraction out, saying why', () => {
    const input = show(ports, { bytes: false });
    // A browser reads `1e20` as a number but happy-dom calls it bad input, so the test tells the input it is valid.
    Object.defineProperty(input, 'validity', { value: { badInput: false } });
    type(input, '2222');
    expect(held.value).toBe(2222);
    type(input, '70000');
    expect(refusal()).toBe('From 1 to 65535.');
    expect(held.value).toBe(70000);
    type(input, '1e20');
    expect(refusal()).toBe('From 1 to 65535.');
    type(input, '22.5');
    expect(refusal()).toBe('Not a whole number.');
    expect(held.value).toBe(1e20);
  });

  it('stores the default as absent, and keeps typing past it', () => {
    held.value = 3000;
    const input = show(ports, { bytes: false });
    for (const text of ['2', '22', '222', '2222']) {
      type(input, text);
      expect(input.value).toBe(text);
      if (text === '22') expect(held.value).toBeUndefined();
    }
    expect(held.value).toBe(2222);
  });

  it('says a number past the most a number holds exactly is too large, where the limit has no most', () => {
    const input = show({ min: 1 }, { bytes: false });
    // A browser reads `1e20` as a number but happy-dom calls it bad input, so the test tells the input it is valid.
    Object.defineProperty(input, 'validity', { value: { badInput: false } });
    type(input, '1e20');
    expect(refusal()).toBe('Too large.');
    type(input, '0');
    expect(refusal()).toBe('At least 1.');
  });

  it('writes nothing for text a number input cannot read', () => {
    held.value = 30;
    const input = show({ min: 0, max: 100, default: 30 }, { bytes: false });
    Object.defineProperty(input, 'validity', { value: { badInput: true } });
    type(input, '');
    expect(held.value).toBe(30);
    expect(refusal()).toBe('Not a whole number.');
  });

  it('puts an emptied optional count back to the default', () => {
    held.value = 2222;
    const input = show(ports, { bytes: false });
    type(input, '');
    expect(held.value).toBeUndefined();
    expect(refusal()).toBeUndefined();
  });

  it('refuses to empty a required count, keeping what it held', () => {
    held.value = 2222;
    const input = show(ports, { bytes: false, required: true });
    type(input, '');
    expect(held.value).toBe(2222);
    expect(refusal()).toBe('Required.');
  });
});
