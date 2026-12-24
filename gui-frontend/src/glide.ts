import { flip } from 'svelte/animate';
import type { AnimationConfig } from 'svelte/animate';

/** Whether the reader asked for less motion. */
export const lessMotion = () => matchMedia('(prefers-reduced-motion: reduce)').matches;

/** How long a row glides to its new place when its list reorders, so the eye follows a move; none where the reader
 * asked for less motion. */
export const glide = () => (lessMotion() ? 0 : 250);

/** Lets `row` take clicks only once it has landed. While it glides, clicks go to what is under it.
 *
 * After its glides end, sets its transform and clears it again: Chromium can leave a glided row's hit-testing where the
 * glide had it, so clicks on the row pass through to the list behind it until its transform next changes. */
function clickableOnceLanded(row: HTMLElement) {
  row.animate({ pointerEvents: ['none', 'none'] }, glide());
  // Svelte starts a glide's animation after the frame it is asked for in.
  requestAnimationFrame(() =>
    Promise.all(row.getAnimations().map((a) => a.finished)).then(
      () => {
        const transform = row.style.transform;
        row.style.transform = 'none';
        void row.offsetHeight;
        row.style.transform = transform;
      },
      // Cut short by another glide, which does this when the row lands.
      () => {},
    ),
  );
}

/** `animate:flip` at `glide`'s pace, for a row of a keyed `{#each}`. A row marked `still` takes its new place at once,
 * for a move whose cards glide themselves (`glideCards`). */
export function glideTo(
  node: Element,
  fromTo: { from: DOMRect; to: DOMRect },
  params?: { still?: boolean },
): AnimationConfig {
  const config = flip(node, fromTo, { duration: params?.still ? 0 : glide() });
  if (!params?.still) clickableOnceLanded(node as HTMLElement);
  return config;
}

/** Glides each element from where it was to where it now is, fading in from its `opacity`. One that is `above` is
 * drawn over the other elements, and unfolds from its old height if it was shorter. This is for elements drawn anew
 * in another place, which `glideTo` cannot follow. An element inside another that glides moves with it, so it glides
 * only by how far it moved within that one. */
export function glideCards(
  cards: Map<HTMLElement, { from: DOMRect; opacity?: number; above?: boolean }>,
) {
  if (lessMotion()) return;
  const by = new Map<HTMLElement, { x: number; y: number; folded: number }>();
  for (const [card, { from }] of cards) {
    const to = card.getBoundingClientRect();
    by.set(card, {
      x: from.left - to.left,
      y: from.top - to.top,
      folded: Math.max(0, to.height - from.height),
    });
  }
  for (const [card, { opacity = 1, above }] of cards) {
    let { x, y, folded } = by.get(card)!;
    let outer = card.parentElement;
    while (outer && !by.has(outer)) outer = outer.parentElement;
    if (outer) {
      x -= by.get(outer)!.x;
      y -= by.get(outer)!.y;
    }
    if (Math.abs(x) < 0.5 && Math.abs(y) < 0.5 && opacity === 1) continue;
    const unfold = above && folded > 0;
    const gliding = card.animate(
      [
        {
          transform: `translate(${x}px, ${y}px)`,
          opacity,
          ...(unfold && { clipPath: `inset(0 0 ${folded}px 0)` }),
        },
        { transform: 'none', opacity: 1, ...(unfold && { clipPath: 'inset(0)' }) },
      ],
      { duration: glide(), easing: 'cubic-bezier(0.33, 1, 0.68, 1)' },
    );
    if (above) {
      card.style.position = 'relative';
      card.style.zIndex = '1';
      const settle = () => {
        card.style.position = '';
        card.style.zIndex = '';
      };
      gliding.finished.then(settle, settle);
    }
    clickableOnceLanded(card);
  }
}
