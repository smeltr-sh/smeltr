<!--
  A line that a person drags to resize what is on either side of it. `onmove` gets each move of the pointer while the
  line is held. The line is upright, unless `level`. `grip` marks the line with a ↔.
-->
<script lang="ts">
  import type { HTMLAttributes } from 'svelte/elements';

  let {
    label,
    level = false,
    grip = false,
    onmove,
    ...rest
  }: {
    label: string;
    level?: boolean;
    grip?: boolean;
    onmove: (e: PointerEvent & { currentTarget: HTMLElement }) => void;
  } & HTMLAttributes<HTMLElement> = $props();
</script>

<!-- A press on the line must not start the browser's drag of selected text, which would end the drag of the line. -->
<!-- svelte-ignore a11y_no_noninteractive_element_interactions -->
<div
  class="divider"
  class:level
  role="separator"
  aria-orientation={level ? 'horizontal' : 'vertical'}
  aria-label={label}
  onpointerdown={(e) => e.currentTarget.setPointerCapture(e.pointerId)}
  onmousedown={(e) => e.preventDefault()}
  onpointermove={(e) => {
    if (e.currentTarget.hasPointerCapture(e.pointerId)) onmove(e);
  }}
  {...rest}
>
  {#if grip}<span class="grip" aria-hidden="true">&#8596;</span>{/if}
</div>

<style>
  .divider {
    cursor: col-resize;
    justify-self: center;
    display: flex;
    justify-content: center;
    width: 11px;
    height: 100%;
    min-height: 4rem;
    background: linear-gradient(var(--border), var(--border)) center / 1px 100% no-repeat;
    touch-action: none;
    user-select: none;
  }

  .divider:hover {
    background: linear-gradient(var(--accent), var(--accent)) center / 3px 100% no-repeat;
  }

  .divider.level {
    cursor: ns-resize;
    width: 100%;
    height: 5px;
    min-height: 0;
    background: none;
  }

  .divider.level:hover {
    background: var(--border);
  }

  /* A line nobody knows to pull is a line. The mark says which way it goes,
     faintly, and follows the page down so it is there wherever the reader is
     in a long pipeline. */
  .grip {
    position: sticky;
    top: 1.25rem;
    align-self: flex-start;
    display: flex;
    align-items: center;
    justify-content: center;
    width: 15px;
    height: 22px;
    margin-left: -2px;
    border: 1px solid var(--border);
    border-radius: var(--radius);
    background: var(--bg);
    color: var(--dim);
    font-size: var(--text-micro);
    line-height: 1;
  }

  .divider:hover .grip {
    border-color: var(--ink);
    color: var(--ink);
  }
</style>
