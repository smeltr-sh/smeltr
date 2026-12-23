import { parse } from './json-text.ts';

/** A step page's examples, `#lib/steps/<page>.json` as text, each given `image`: the name its GUI screenshots
 * share under `/steps/`, which `tools/screenshots/examples.py` writes. */
export function stepExamples(page: string, text: string) {
  const examples = parse(text);
  for (const name in examples) examples[name].image = `steps/${page}-${name}`;
  return examples;
}
