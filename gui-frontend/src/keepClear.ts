import type { Attachment } from 'svelte/attachments';

/** A bar held over the page at its `edge`, its height published as `--clear-top` or `--clear-bottom`. The page
 * (`app.css`) leaves that much room at its foot and scrolls what it brings into view out from under the bar, and a
 * pane that fits itself to the window reads it too. */
export function keepClear(edge: 'top' | 'bottom'): Attachment<HTMLElement> {
  return (bar) => {
    const root = document.documentElement.style;
    const height = `--clear-${edge}`;
    const observer = new ResizeObserver(() => root.setProperty(height, `${bar.offsetHeight}px`));
    observer.observe(bar);
    return () => {
      observer.disconnect();
      root.removeProperty(height);
    };
  };
}
