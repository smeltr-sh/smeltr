// @vitest-environment happy-dom
import { describe, expect, it } from 'vitest';
import { wholeNumber } from './page';

/** A number input holding `text`, as typed. */
function typed(text: string): HTMLInputElement {
  const input = document.createElement('input');
  input.type = 'number';
  input.value = text;
  return input;
}

const STALL = { min: 1, max: 3600 };

describe('a whole-number field', () => {
  it('keeps a whole number within its limit as typed', () => {
    const input = typed('30');
    expect(wholeNumber(input, STALL)).toBe(30);
    expect(input.value).toBe('30');
  });

  it('holds a number outside its limit to the nearest bound, and shows it', () => {
    const high = typed('5000');
    expect(wholeNumber(high, STALL)).toBe(3600);
    expect(high.value).toBe('3600');
    const low = typed('2');
    expect(wholeNumber(low, { min: 5, max: 3600 })).toBe(5);
    expect(low.value).toBe('5');
  });

  it('rounds a fraction, which the save cannot read, to a whole number', () => {
    const input = typed('2.5');
    expect(wholeNumber(input, STALL)).toBe(3);
    expect(input.value).toBe('3');
  });

  it('is unset when emptied', () => {
    expect(wholeNumber(typed(''), STALL)).toBeUndefined();
  });
});
