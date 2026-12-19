<!--
  What is being dragged (`heldDrag`), shown beside the pointer.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';
  import { scale } from 'svelte/transition';
  import { lessMotion } from './glide';
  import type { Point } from './heldDrag';

  let { at, children }: { at: Point; children: Snippet } = $props();
</script>

<div
  class="carried-chip"
  in:scale={{ start: 0.9, duration: lessMotion() ? 0 : 150 }}
  style:left="{at.x + 12}px"
  style:top="{at.y + 12}px"
>
  {@render children()}
</div>

<style>
  .carried-chip {
    position: fixed;
    z-index: 100;
    pointer-events: none;
    display: flex;
    gap: 0.4rem;
    align-items: center;
    max-width: 20rem;
    padding: 0.3rem 0.6rem;
    background: var(--field);
    border: 1px solid var(--accent);
    border-radius: var(--radius);
    box-shadow: 0 6px 18px oklch(0% 0 0 / 0.18);
    font-size: var(--text-label);
  }
</style>
