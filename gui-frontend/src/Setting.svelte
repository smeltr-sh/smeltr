<!--
  A setting in a settings panel: its name on the left, its fields on the right, and a line between it and the next
  setting.
-->
<script lang="ts">
  import type { Snippet } from 'svelte';

  let { name, children }: { name: Snippet | string; children: Snippet } = $props();
</script>

<div class="setting">
  <div>
    <h3>
      {#if typeof name === 'string'}{name}{:else}{@render name()}{/if}
    </h3>
  </div>
  <div class="fields">
    {@render children()}
  </div>
</div>

<style>
  .setting {
    display: grid;
    grid-template-columns: minmax(10rem, 1fr) minmax(13rem, 1.3fr);
    gap: 1.6rem;
    padding-bottom: 0.9rem;
    border-bottom: 1px solid var(--border);
  }

  .setting:not(:has(+ :global(.setting))) {
    border-bottom: 0;
  }

  h3 {
    font-size: var(--text-body);
    font-weight: 600;
    margin: 0 0 0.25rem;
  }

  .fields {
    display: grid;
    gap: 0.9rem;
  }

  @media (max-width: 720px) {
    .setting {
      grid-template-columns: 1fr;
      gap: 0.8rem;
    }
  }
</style>
