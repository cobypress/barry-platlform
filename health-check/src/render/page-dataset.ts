import { extractFigures, withRestoredIds, type FigureSet } from "../numbercheck/index.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";

/**
 * The dataset a customer-facing output is checked against: the report's, with
 * each name its tokens stand for as a label (DECISIONS.md 682). A section is
 * checked with a person's or an account's token in it, "[[account:A0001]]", and
 * the page prints the name the token restores to, which the data holds only as
 * the token: a name with a digit in it ("Unit4 Ltd") was then held on the page
 * though its token passed.
 *
 * A name is a label only when the number check reads nothing in it but words
 * of letters and digits, at least one: "Unit4 Ltd" is one, while "3M", "24
 * Seven" and "Studio 54" read as figures, so they stay figures to trace and
 * can never mask a figure of the same shape elsewhere on the page. Every path
 * that checks a customer's output uses this set and nothing else.
 */
export function pageDataset(set: FigureSet, pseudonyms: Pseudonymiser): FigureSet {
  const tokens = new Set(set.tokens.map((t) => t.value));
  const names = pseudonyms.entries().filter((e) => tokens.has(e.token) && isLabelName(e.name));
  // An account labelled by its id prints that id where its token was (DECISIONS.md 683).
  return withRestoredIds({ ...set, labels: [...set.labels, ...names.map((e) => ({ source: e.token, value: e.name }))] }, pseudonyms.entries());
}

/** Whether the number check reads a name as a label: words of letters and digits, at least one, and no other figure. */
function isLabelName(name: string): boolean {
  const figures = extractFigures(name).figures;
  return figures.length > 0 && figures.every((f) => f.kind === "identifier" && f.word);
}

/**
 * Whether a person's name can be printed in a document the number check covers
 * (DECISIONS.md 834): it holds no figure at all, or the check reads it as a
 * label, as pageDataset does. "Agent 9173 Smith", "3M Li" or "24 Seven Jones"
 * would be a figure to trace that the run's data needn't hold, and would hold
 * the run, so an issue about such a person is printed by role instead.
 */
export function printableName(name: string): boolean {
  return extractFigures(name).figures.length === 0 || isLabelName(name);
}
