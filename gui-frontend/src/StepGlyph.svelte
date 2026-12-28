<!-- A step type's sign (`stepGlyphs.ts`), the size of the text around it. -->
<script lang="ts">
  import GlyphMark from './GlyphMark.svelte';
  import type { StepType } from './pipeline';
  import { STEP_GLYPHS } from './stepGlyphs';

  let { type }: { type: StepType } = $props();
</script>

<GlyphMark glyph={STEP_GLYPHS[type]} size="0.9em" style="vertical-align: -0.1em" />
