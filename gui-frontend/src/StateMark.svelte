<!--
  A state's sign (`stateGlyphs.ts`), in the state's own color, which says again what the shape says.

  Give `label` where nothing beside the mark says the state in words; without it the mark is hidden from a screen
  reader.
-->
<script lang="ts">
  import GlyphMark from './GlyphMark.svelte';
  import { STATE_GLYPHS, type State } from './stateGlyphs';

  let { state, size = 14, label }: { state: State; size?: number; label?: string } = $props();
</script>

<GlyphMark
  glyph={STATE_GLYPHS[state]}
  {size}
  class="state-mark {state}"
  role={label ? 'img' : undefined}
  aria-label={label}
  aria-hidden={label ? undefined : 'true'}
/>

<style>
  :global(.state-mark) {
    flex: none;
    vertical-align: -0.15em;
  }

  :global(.state-mark.info) {
    color: var(--dim);
  }

  :global(.state-mark.ok) {
    color: var(--added);
  }

  :global(.state-mark.warning) {
    color: var(--warn);
  }

  :global(.state-mark.error) {
    color: var(--error);
  }
</style>
