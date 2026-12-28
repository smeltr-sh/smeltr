import { render } from 'svelte/server';
import { describe, expect, it } from 'vitest';
import GlyphMark from './GlyphMark.svelte';
import { ICONS } from './icons';

describe('GlyphMark', () => {
  it('draws the shape at 18px, hidden from a screen reader', () => {
    const { body } = render(GlyphMark, { props: { glyph: ICONS.menu } });
    expect(body).toContain('width="18" height="18" aria-hidden="true"');
    expect(body).toContain(`d="${ICONS.menu.d}"`);
    expect(body).toContain('fill-rule="nonzero"');
  });

  it('cuts holes in a shape that has them, and takes a size and a style', () => {
    const { body } = render(GlyphMark, {
      props: { glyph: ICONS.credential, size: '1em', style: 'vertical-align: -0.1em' },
    });
    expect(body).toContain('fill-rule="evenodd"');
    expect(body).toContain('width="1em" height="1em"');
    expect(body).toContain('vertical-align: -0.1em');
  });
});
