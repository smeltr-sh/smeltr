<!--
  Remove or close: take this item out of the list it is in, or close what is on screen (STYLE_GUIDE.md, Glyphs) --
  the logo's 64-unit grid, one path, `currentColor`. It is 1em, so it takes the size of the text it stands in, and
  sits on that text's line where it stands in a run of text, as in "✕ Close".
-->
<script lang="ts">
  import GlyphMark from './GlyphMark.svelte';
  import { STEP_GLYPHS } from './stepGlyphs';
</script>

<GlyphMark glyph={STEP_GLYPHS.remove} size="1em" style="vertical-align: -0.125em" />
