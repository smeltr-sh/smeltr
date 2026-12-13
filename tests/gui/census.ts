// What a person can exercise on screen, each control by a key that says where it is and what it is, so a fuzzer can
// aim at what no step has reached yet and its coverage can name every option the GUI offers.
import type { Page } from '@playwright/test';
import { CLICKABLE, TYPEABLE } from './onscreen';

/** One thing to exercise: a control to click or type into, an option of a dropdown, or a suggestion of a listbox.
 * `selector` and `index` find it (`page.locator(selector).nth(index)`), and `option` is the dropdown's option. */
export type Control = {
  key: string;
  kind: 'click' | 'type' | 'choose' | 'suggestion';
  selector: string;
  index: number;
  option?: number;
};

/** A listbox's suggestions, which a click chooses. */
const SUGGESTION = '[role="listbox"] [role="option"]';

/** The controls of the layer a person can reach now -- an open dialog or popover if there is one, else the page --
 * that are drawn, enabled, not under something else, and stay in the GUI. A key is the route, or `shell` for what the app's own header and
 * navigation hold on every page, then the kind and the control's name, and a choice's option. Digits are `#`, so
 * the same control over other data is the same key. */
export async function onScreenControls(page: Page): Promise<Control[]> {
  return page.evaluate(
    ([clickable, typeable, suggestion]) => {
      // What is open lies above the page, the last opened on top: the layer is what is open and not under
      // something else, a popover before the dialog it may have opened in.
      const layer = [
        ...[...document.querySelectorAll('[popover]')].filter((p) => p.matches(':popover-open')),
        ...document.querySelectorAll('dialog[open]'),
      ].find((l) => {
        const r = l.getBoundingClientRect();
        const hit = document.elementFromPoint(r.x + r.width / 2, r.y + r.height / 2);
        return hit !== null && l.contains(hit);
      });
      const usable = (el: Element) => {
        const e = el as HTMLElement & { disabled?: boolean; readOnly?: boolean };
        if (layer && !layer.contains(e)) return false;
        if (e.disabled || e.matches(':disabled') || e.readOnly || e.closest('[inert]'))
          return false;
        // What a closed <details> holds is laid out but not drawn.
        if (e.closest('details:not([open]) > :not(summary)')) return false;
        if (e.getAttribute('aria-disabled') === 'true') return false;
        const r = e.getBoundingClientRect();
        if (r.width < 2 || r.height < 2 || getComputedStyle(e).visibility !== 'visible')
          return false;
        // In view, it is the one a click there lands on: not under a menu the person opened, which they close first.
        const [x, y] = [r.left + r.width / 2, r.top + r.height / 2];
        if (x >= 0 && y >= 0 && x < innerWidth && y < innerHeight) {
          const hit = document.elementFromPoint(x, y);
          const labels = [...((e as HTMLInputElement).labels ?? [])];
          if (hit && hit !== e && !e.contains(hit) && !labels.some((l) => l.contains(hit)))
            return false;
        }
        // A link out of the GUI leaves what is being fuzzed.
        const href = e.getAttribute('href');
        if (href && !href.startsWith('#') && !href.startsWith('/api/auth/')) return false;
        return !e.hasAttribute('download') && e.getAttribute('target') !== '_blank';
      };
      // A label's own words, without the options of the control it wraps.
      const words = (e: Element) => {
        const copy = e.cloneNode(true) as Element;
        copy.querySelectorAll('select, textarea, input').forEach((c) => c.remove());
        return copy.textContent ?? '';
      };
      const named = (e: Element) => {
        const label = (e as HTMLInputElement).labels?.[0];
        return (
          e.getAttribute('aria-label') ??
          (label ? words(label) : null) ??
          e.getAttribute('placeholder') ??
          e.getAttribute('name') ??
          words(e)
        )
          .replace(/\d+/g, '#')
          .replace(/\s+/g, ' ')
          .trim()
          .slice(0, 60);
      };
      const route = location.hash.split('?')[0] || '#/';
      const where = (e: Element) => (e.closest('nav, header') ? 'shell' : route);
      // A link in the shell is the page it opens, whatever it reads at this width.
      const said = (e: Element) => {
        const href = e.getAttribute('href');
        return where(e) === 'shell' && href?.startsWith('#') ? href.split('?')[0] : named(e);
      };
      const out: {
        key: string;
        kind: 'click' | 'type' | 'choose' | 'suggestion';
        selector: string;
        index: number;
        option?: number;
      }[] = [];
      const each = (selector: string, f: (e: Element, index: number) => void) =>
        document.querySelectorAll(selector).forEach((e, i) => usable(e) && f(e, i));
      each(clickable, (e, index) =>
        out.push({
          key: `${where(e)} click "${said(e)}"`,
          kind: 'click',
          selector: clickable,
          index,
        }),
      );
      each(typeable, (e, index) =>
        out.push({
          key: `${where(e)} type "${named(e)}"`,
          kind: 'type',
          selector: typeable,
          index,
        }),
      );
      each('select', (e, index) =>
        [...(e as HTMLSelectElement).options].forEach((o, option) => {
          if (!o.disabled)
            out.push({
              key: `${where(e)} choose "${named(e)}" "${named(o)}"`,
              kind: 'choose',
              selector: 'select',
              index,
              option,
            });
        }),
      );
      each(suggestion, (e, index) =>
        out.push({
          key: `${where(e)} choose "${named(e.closest('[role="listbox"]')!)}" "${named(e)}"`,
          kind: 'suggestion',
          selector: suggestion,
          index,
        }),
      );
      return out;
    },
    [CLICKABLE, TYPEABLE, SUGGESTION],
  );
}

/** The route a key belongs to, or `shell`. */
export function routeOf(key: string): string {
  return key.split(' ')[0];
}
