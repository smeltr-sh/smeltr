// The rule a page-wide Escape handler follows: stand aside when a field, dialog or popover has the
// key, so one Escape never does both the page's work and that element's.

/** Whether something else holds this Escape: the field it was typed in, or an open dialog or
 * popover, which takes Escape for itself. */
export function escapeTaken(e: KeyboardEvent): boolean {
  const field = (e.target as Element).closest('input, textarea, select, [contenteditable]');
  return field !== null || document.querySelector('dialog[open], :popover-open') !== null;
}
