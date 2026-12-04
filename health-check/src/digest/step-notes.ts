// A step's own notes as the digest knows them (DECISIONS.md 920). What the
// deals' read says of itself when rows were left out or an Amount was too large
// (leftOutNotes in src/extract/opportunities.ts, DECISIONS.md 702, 916) is put
// on every finding and metric that reads the deals. It is made by said, so an
// automatic run marks it as ours; on a run with no marks stored it is a
// template with a count put in, which the engine's own texts (engine-texts.ts)
// can't key, and it was withheld on every metric it went on. It is ours here
// only where the whole text is one of these sentences with a count the engine
// writes (a whole number, grouped as en-GB writes it) and nothing else: a text
// with a word put in anywhere, a stage's or a person's, is not one of them.

/** Each sentence, by the count put in, exactly as leftOutNotes writes it. A test holds the two together. */
const SHAPES: ReadonlyArray<(n: string, one: boolean) => string> = [
  (n, one) => (one ? `${n} deal has an Amount too large to be a real figure, so we count it as having no amount.` : `${n} deals have an Amount too large to be a real figure, so we count them as having no amount.`),
  (n, one) => (one ? `${n} deal couldn't be read and is left out.` : `${n} deals couldn't be read and are left out.`),
  (n, one) => (one ? `${n} entry in the deals' stage history couldn't be read and is left out.` : `${n} entries in the deals' stage history couldn't be read and are left out.`),
];

/** A count as the engine groups it (grouped(), en-GB): 1, 12, 1,234. Never a sign, a decimal or a leading zero. */
const COUNT = /^(?:[1-9]\d{0,2}(?:,\d{3})*) /;

/** Whether the whole text is a step's note with its count, as the engine writes it. */
export function isStepNote(text: string): boolean {
  const head = COUNT.exec(text)?.[0];
  if (head === undefined) return false;
  const n = head.slice(0, -1);
  const count = Number(n.replaceAll(",", ""));
  if (!Number.isSafeInteger(count) || count.toLocaleString("en-GB") !== n) return false;
  return SHAPES.some((shape) => shape(n, count === 1) === text);
}
