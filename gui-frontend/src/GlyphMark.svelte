<!-- Draws a glyph (STYLE_GUIDE.md, Glyphs): one path on the logo's 64-unit grid, in the color of the text around it. -->
<script lang="ts">
  import type { SVGAttributes } from 'svelte/elements';
  import type { Glyph } from './stepGlyphs';

  let {
    glyph,
    size = 18,
    ...rest
  }: { glyph: Glyph; size?: number | string } & SVGAttributes<SVGSVGElement> = $props();
</script>

<svg viewBox="0 0 64 64" width={size} height={size} aria-hidden="true" {...rest}>
  <path d={glyph.d} fill="currentColor" fill-rule={glyph.evenodd ? 'evenodd' : 'nonzero'} />
</svg>
