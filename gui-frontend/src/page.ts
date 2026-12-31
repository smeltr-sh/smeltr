// Helpers shared by the config pages.

import { errorMessage } from './api/client';

/** `errors` is what the text itself got wrong; what the leader refused, the error bar says. */
export type JsonSaveResult = { ok: boolean; errors: string };

/** Parses `text` as a JSON array of `what` and hands it to `save`, which returns whether it saved. Returns the parse
 * error when `text` is not a JSON array. Backs every "Edit JSON" page. */
export async function saveArrayFromJson<T>(
  text: string,
  what: string,
  save: (items: T[]) => Promise<boolean>,
): Promise<JsonSaveResult> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(text);
  } catch (e) {
    return { ok: false, errors: errorMessage(e) };
  }
  if (!Array.isArray(parsed)) return { ok: false, errors: `expected a JSON array of ${what}` };
  // The leader's refusal is the error bar's to say.
  return { ok: await save(parsed as T[]), errors: '' };
}
