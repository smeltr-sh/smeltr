/**
 * Dragging by press and hold, as a pipeline's steps (`stepMoves`) and a list's rows into its folders (`ObjectList`)
 * use it. A press held still for `HOLD_MS` picks the thing up; from then the pointer drags it until release drops it
 * or Esc puts it back.
 */

import { lessMotion } from './glide';

/** How long a press holds a thing before it picks it up, so a click or a slip of the mouse never moves one. */
const HOLD_MS = 400;
/** How far the pointer may wander during the hold before the press is a click or a scroll instead. */
const SLOP_PX = 5;
/** How near the edge of its scrolling box the pointer must be for the drag to scroll the box. */
const EDGE_PX = 48;

export type Point = { x: number; y: number };

/** What a drag does to the thing it moves. */
export type Drag = {
  /** The hold is over: the thing is picked up, at `at`. */
  lift: (at: Point) => void;
  /** The pointer is at `at`: find where the thing would drop. Called on each move and each frame, since what is
   * under a still pointer moves as the page scrolls. */
  aim: (at: Point) => void;
  /** The drag is over: `drop` is true when the thing drops where it was last aimed, false when it goes back. */
  land: (drop: boolean) => void;
};

/** The box that scrolls `el`: its nearest ancestor that scrolls up and down, or the page. */
function scroller(el: Element | null): Element {
  for (let at = el?.parentElement; at; at = at.parentElement)
    if (/auto|scroll/.test(getComputedStyle(at).overflowY) && at.scrollHeight > at.clientHeight)
      return at;
  return document.scrollingElement ?? document.documentElement;
}

/** Starts a hold from the press `e` on `pressed`, which presses in as the hold runs and springs back if the press
 * ends first. A press on a control (`skip`) or with another button holds nothing. */
export function hold(e: PointerEvent, pressed: Element | null, skip: string, drag: Drag) {
  if (e.button !== 0 || (e.target as Element).closest(skip)) return;
  const start = { x: e.clientX, y: e.clientY };
  const pressing = lessMotion()
    ? null
    : pressed?.animate([{ transform: 'none' }, { transform: 'scale(0.98)' }], {
        duration: HOLD_MS,
        easing: 'ease-in',
      });
  const timer = setTimeout(() => {
    pressing?.cancel();
    pickUp(start, drag);
  }, HOLD_MS);
  const wander = (m: PointerEvent) => {
    if (Math.hypot(m.clientX - start.x, m.clientY - start.y) > SLOP_PX) quit();
  };
  // A long touch opens no menu while it holds or drags the thing.
  const menu = (c: Event) => c.preventDefault();
  const quit = () => {
    if (pressing?.playState === 'running') pressing.reverse();
    clearTimeout(timer);
    removeEventListener('pointermove', wander);
    removeEventListener('pointerup', quit);
    removeEventListener('pointercancel', quit);
    removeEventListener('contextmenu', menu, true);
  };
  addEventListener('contextmenu', menu, true);
  addEventListener('pointermove', wander);
  addEventListener('pointerup', quit);
  addEventListener('pointercancel', quit);
}

function pickUp(start: Point, drag: Drag) {
  drag.lift(start);
  let at = start;
  // The press ends in a click on what was held, which would open or close it.
  const swallow = (c: MouseEvent) => {
    c.stopPropagation();
    c.preventDefault();
  };
  // A finger that drags a held thing moves the thing, not the page: the browser would take the move for a scroll and
  // cancel the drag.
  const pan = (t: TouchEvent) => t.preventDefault();
  // A thing picked up near an edge scrolls nothing until the pointer sets off.
  let setOff = false;
  const move = (m: PointerEvent) => {
    setOff ||= Math.hypot(m.clientX - start.x, m.clientY - start.y) > SLOP_PX;
    at = { x: m.clientX, y: m.clientY };
    drag.aim(at);
  };
  const box = scroller(document.elementFromPoint(start.x, start.y));
  // Each frame, the drop is found again; at the edges the loop also scrolls.
  const follow = () => {
    drag.aim(at);
    const view =
      box === document.scrollingElement
        ? { top: 0, bottom: innerHeight }
        : box.getBoundingClientRect();
    const by =
      at.y < view.top + EDGE_PX
        ? at.y - view.top - EDGE_PX
        : at.y > view.bottom - EDGE_PX
          ? at.y - view.bottom + EDGE_PX
          : 0;
    if (setOff && by !== 0) box.scrollBy(0, by / 4);
    frame = requestAnimationFrame(follow);
  };
  let frame = requestAnimationFrame(follow);
  const end = (drop: boolean) => {
    drag.land(drop);
    cancelAnimationFrame(frame);
    removeEventListener('touchmove', pan);
    removeEventListener('pointermove', move);
    removeEventListener('pointerup', up);
    removeEventListener('pointercancel', cancel);
    removeEventListener('keydown', key, true);
    removeEventListener('dragstart', swallow, true);
    setTimeout(() => removeEventListener('click', swallow, true));
    root.removeProperty('user-select');
    root.removeProperty('-webkit-user-select');
  };
  const up = () => end(true);
  const cancel = () => end(false);
  const key = (k: KeyboardEvent) => {
    if (k.key !== 'Escape') return;
    k.stopPropagation();
    end(false);
  };
  addEventListener('touchmove', pan, { passive: false });
  addEventListener('pointermove', move);
  addEventListener('pointerup', up);
  addEventListener('pointercancel', cancel);
  addEventListener('keydown', key, true);
  addEventListener('click', swallow, true);
  // A link that scrolls under the pressed pointer would start a drag of its own, which cancels this one.
  addEventListener('dragstart', swallow, true);
  // The press that picked the thing up would select the text it is dragged over.
  getSelection()?.removeAllRanges();
  const root = document.documentElement.style;
  root.setProperty('user-select', 'none');
  root.setProperty('-webkit-user-select', 'none');
}
