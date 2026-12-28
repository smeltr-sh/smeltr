/** Whether `text` has every word of `query`, in any order and either case: how a searchable list narrows. */
export function finds(query: string, text: string): boolean {
  const held = text.toLowerCase();
  return query
    .toLowerCase()
    .split(/\s+/)
    .every((word) => held.includes(word));
}
