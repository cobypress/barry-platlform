import { buildDigest } from "../digest/build.ts";
import { digestDataset, digestTextsAt, marksOf } from "../digest/checked.ts";
import { notFigureSpans, ownerOf, strictDataset, strictKindOf, strictScope, strictUntraced, wordsOwner } from "../digest/strict.ts";
import { scopeDataset } from "../numbercheck/index.ts";
import { buildReport, type ReportInput } from "../narrative/sections.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import type { NamedValues, NotFigures } from "../engine/named.ts";

// Tests only (DECISIONS.md 909): what the strict trace couldn't trace in a run's
// digest, each figure with its owner, its kind and the sentence it is in, so a
// test that fails on a gap names it. The trace itself records the figure alone.

export type Explained = { owner: string; kind: string; figures: string[]; text: string };

export function explainUntraced(input: ReportInput, pseudonyms: Pseudonymiser, strict: { named: NamedValues; notFigures: NotFigures }, madeAt = "2026-12-04T09:00:00.000Z"): Explained[] {
  const report = buildReport(input);
  const digest = buildDigest({ report, pseudonyms, inventory: null, madeAt });
  const set = digestDataset(report, pseudonyms);
  const all = strictDataset(digest.probability ? report : { ...report, probabilityInsights: undefined }, set, strict.named);
  const out: Explained[] = [];
  for (const t of digestTextsAt(digest)) {
    const marks = marksOf(digest, t);
    if (!marks || !t.text) continue;
    const kind = strictKindOf(t.path);
    if (kind === "readiness" || kind === "paths") continue;
    const owner = wordsOwner(digest, t);
    const aside = owner ? notFigureSpans(t.text, strict.notFigures[owner]) : [];
    const sources = strictScope(digest, report, t);
    const found = strictUntraced(t.text, [...marks.orgWords, ...aside].sort((a, b) => a.start - b.start), sources ? scopeDataset(all, sources) : all);
    if (found.unmatched.length) out.push({ owner: ownerOf(digest, report, t), kind, figures: found.unmatched, text: t.text });
  }
  return out;
}

/** One line per text, for a failing assertion's message. */
export const explainedLines = (e: Explained[]): string => e.map((x) => `${x.owner} ${x.kind} [${x.figures.join("|")}] :: ${x.text.slice(0, 240)}`).join("\n");
