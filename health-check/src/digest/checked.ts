import { buildReport, type BuiltReport, type ReportInput } from "../narrative/sections.ts";
import { buildDataset, checkNumbers, type CheckOutcome, type FigureSet } from "../numbercheck/index.ts";
import { orgFree } from "../numbercheck/dataset.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { pageDataset } from "../render/page-dataset.ts";
import { heldPattern, MASK, maskInput } from "../render/repair.ts";
import { replaceMarked, type Marked } from "../fix/marked.ts";
import { HELD_FOR_US_MASKS } from "../render/render-released.ts";
import { NAMED_PEOPLE_SENTENCE, RunDigest, type SentenceOrgWords } from "../schemas/digest.ts";
import type { Inventory } from "../schemas/inventory.ts";
import { ATTRIBUTION_CODE_PATHS, buildDigest, READINESS_CODE_PATHS } from "./build.ts";
import { PATHS_CODE_PATHS } from "./paths.ts";
import { leftOut, PROBABILITY_CODE_PATHS, type ProbabilitySteps } from "./probability.ts";
import { spansIfCurrent, type MarkedSentence } from "../engine/org-words.ts";
import type { NamedValues, NotFigures } from "../engine/named.ts";
import { strictCounted, strictShadow, type StrictShadow } from "./strict.ts";
import { buildNamedWording, type NamedOutcome } from "./named.ts";

// An automatic run's digest, checked before the run is released (DECISIONS.md
// 693). The portal shows the digest and nothing else of an automatic run, and
// no person reads it first, so rule 10 is held here, by code: every figure in
// every text the digest serves traces to the run's data, through the same set
// every customer output is checked against (pageDataset, 682); a figure that
// doesn't is withheld where the run's own data writes it (maskInput, 682) and
// the digest made again from the masked data; and every sentence a finding
// serves carries its org-word marks (655), so the portal can set the customer's
// words apart from ours. Past the held-for-us ceiling, with a figure still
// untraced, or with a sentence unmarked, the digest is held for a person. A
// finding's title and a metric's label are never masked (DECISIONS.md 909): a
// figure there that doesn't trace stays as written, is counted unmatched, and
// holds. And the strict trace (strict.ts) holds it too, masking nothing, when a
// figure in any kind but readiness and paths doesn't trace to its own finding's
// or metric's computed values, or when the trace fails or runs out of time (909).

/** Why a checked digest can't be released. The console's HealthCheckRun."heldReason" words (migration 20261211). */
export type DigestHold = "no_digest" | "digest_held";

export type CheckedDigest = {
  /** The digest as it would be served, masks in it; null when none could be made. */
  digest: RunDigest | null;
  /** Each "(detail withheld)" in the digest's texts. */
  masks: number;
  /** Figures still untraced after masking. */
  unmatched: number;
  /** A finding's sentence served without its org-word marks. */
  unmarked: number;
  /** Null when the digest may be released. */
  held: DigestHold | null;
  /**
   * AI readiness's texts withheld, as "(detail withheld)" (DECISIONS.md 742). Never in
   * masks, unmatched or unmarked, and never a reason to hold: the block restates
   * findings and metrics already counted, so a run is released or held exactly as
   * it would be without it.
   */
  readinessWithheld: number;
  /**
   * The path insights' texts withheld (DECISIONS.md 758), counted as readiness's are:
   * never in masks, unmatched or unmarked, and never a reason to hold. Present only
   * on a digest made with a `paths` block.
   */
  pathsWithheld?: number;
  /**
   * The stage probability block's texts withheld (DECISIONS.md 845), counted as the
   * paths' are: never in masks, unmatched or unmarked, and never a reason to hold.
   * Present only on a digest made with a `probability` block.
   */
  probabilityWithheld?: number;
  /**
   * The strict trace's figures that don't trace (DECISIONS.md 768, 909), on the
   * digest as first made, in every kind but readiness and paths: any holds the
   * digest (digest_held), and none is masked. 0 with no digest.
   */
  strict: number;
  /** 1 when the strict trace threw or ran past its budget, which holds the digest: unproven is not shown (909). Else 0. */
  strictFailed: 0 | 1;
  /**
   * What the strict trace couldn't trace (DECISIONS.md 768, 909), counted on the
   * digest as first made and never masked. For the worker to log as counts and keep
   * in the run folder's strict-shadow.json, never in the digest; `strict` and
   * `strictFailed` are what the hold reads of it. `failed` with the error's name
   * when it couldn't be worked out. Absent with no digest.
   */
  strictShadow?: { ok: true; shadow: StrictShadow } | { ok: false; failed: string };
  /**
   * The portal's named wording (DECISIONS.md 840), only when asked for: from the
   * final, masked report and the settled digest, with unknown marks left out
   * (rule 10). Never read by a count, a mask or `held`, so the release is decided
   * exactly as without it. Plaintext: the worker seals it at once and keeps it
   * nowhere else. Null when nothing is left to name, or it couldn't be made.
   */
  named?: NamedOutcome | null;
};

export type CheckedDigestFor = {
  /** The run's data as loaded, before any mask. */
  input: ReportInput;
  pseudonyms: Pseudonymiser;
  inventory: Inventory | null;
  madeAt: string;
  /** How a report is built from the data. buildReport unless a test says otherwise. */
  build?: (input: ReportInput) => BuiltReport;
  /** The run folder's named values (named-values.json), for the strict trace alone. */
  named?: NamedValues;
  /** The run folder's not-figures (not-figures.json), for the strict trace alone (DECISIONS.md 773). */
  notFigures?: NotFigures;
  /** How the strict trace is worked out. strictShadow unless a test says otherwise. */
  strict?: typeof strictShadow;
  /** How the stage probability block is made and marked (DECISIONS.md 849): the engine's own unless a test says otherwise. */
  probabilitySteps?: ProbabilitySteps;
  /** Make the portal's named wording too (DECISIONS.md 840): only with a key to seal it under. */
  wording?: boolean;
};

/**
 * The digest's ids, codes, hashes and dates, by their full path (DECISIONS.md
 * 693), never by a key's name alone: a free-text field added later under a name
 * such as "key", "from", "to", "group" or "kind" is text, checked and held to
 * its marks, until it is listed here on review. Within these, nothing is text.
 */
export const STRUCTURAL_PATHS: ReadonlySet<string> = new Set([
  "areas[].domain", "areas[].findingIds", "areas[].notMeasurableKind", "areas[].status", "asOf", "baselineRunId",
  "findings[].confidence", "findings[].difficulty", "findings[].domain", "findings[].effortSize", "findings[].fixComplexity", "findings[].id", "findings[].notMeasurableKind",
  "findings[].recommendationType", "findings[].ruleId", "findings[].severity", "findings[].status", "findings[].timeBand", "findings[].value.kind",
  "madeAt", "metrics[].dateRange.from", "metrics[].dateRange.to", "metrics[].domain", "metrics[].id", "metrics[].notMeasurableKind",
  "metrics[].status", "overall.areaDomains", "overall.grade", "overall.status", "plan.alsoFor", "plan.hoursTotal.findingIds",
  "plan.hoursTotal.notTotalledFindingIds", "plan.hoursTotal.partialFindingIds", "plan.hoursTotal.withoutHoursFindingIds", "plan.later", "plan.phases[].findingIds", "plan.phases[].from",
  "plan.phases[].key", "plan.phases[].to", "plan.quickFixes", "plan.quickWins", "product", "reviewed", "runId",
  "value.byKind.conversion_uplift.lineIds", "value.byKind.licence_waste.lineIds", "value.byKind.revenue_recoverable.lineIds", "value.byKind.time_cost.lineIds", "value.currency", "value.exposure.lineIds",
  "value.groups[].counted", "value.groups[].id", "value.groups[].kind", "value.groups[].lineIds", "value.leftOut", "value.lines[].group",
  "value.lines[].id", "value.lines[].kind", "value.lines[].ruleId", "value.total.lineIds", "version", "withheldNames",
  // Rule ids only (DECISIONS.md 718).
  "rulesRun", "rulesKnown",
  // A rule's version and versions (DECISIONS.md 732): numbers, never text.
  "findings[].ruleVersion", "findings[].issueUnder", "findings[].carriedFrom",
  // A tightened rule's verdict on an issue (DECISIONS.md 754): versions, never text.
  "findings[].passedUnder",
  // AI readiness's codes and ids (DECISIONS.md 742): a figure's value is a number, never text.
  ...READINESS_CODE_PATHS,
  // The path insights' codes and ids (DECISIONS.md 758).
  ...PATHS_CODE_PATHS,
  // The stage probability block's codes and ids (DECISIONS.md 845).
  ...PROBABILITY_CODE_PATHS,
  // What moved the score (DECISIONS.md 865): numbers and ids only.
  ...ATTRIBUTION_CODE_PATHS,
]);

/** Every string the digest serves as text: everything outside its structural paths and its marks. */
export function digestTexts(value: unknown): string[] {
  return digestTextsAt(value).map((t) => t.text);
}

/**
 * A digest text's figures checked (DECISIONS.md 764). In a marked text, a figure
 * inside the org's words is the org's name, never checked, and every other is
 * checked against the set with nothing read from the org's words and no label,
 * so the org's digits never make a number of ours trace. A text
 * with no marks is checked whole against the set, as before: it is never served
 * as traced (withheld whole, or the digest held).
 */
export function checkText(digest: RunDigest, t: DigestText, set: FigureSet, free: FigureSet = orgFree(set)): CheckOutcome {
  const marks = marksOf(digest, t);
  return marks ? checkNumbers(t.text, free, { orgWords: marks.orgWords }) : checkNumbers(t.text, set);
}

/** The raw of every figure in the digest's texts that doesn't trace to the set, each once. */
export function untraced(digest: RunDigest, set: FigureSet): string[] {
  const free = orgFree(set);
  return [...new Set(digestTextsAt(digest).flatMap((t) => checkText(digest, t, set, free).unmatched.map((u) => u.raw)))];
}

/**
 * The set the digest is checked against: every output's (pageDataset), and the
 * two texts of a finding only the digest serves, each with its finding as the
 * source, as a finding's own summary is in the report's set: the hours' basis
 * the fix table wrote (636) and the fix prompt (628). Both are the engine's,
 * made by code from the finding, so they hold its figures by construction.
 */
export function digestDataset(report: BuiltReport, pseudonyms: Pseudonymiser): FigureSet {
  const set = pageDataset(report.dataset, pseudonyms);
  // Each with its marks where they still fit it, so the org's words in it (a prompt names its subjects) are the org's (764).
  const marks = (text: string, marked: MarkedSentence | undefined) => ({ orgWords: spansIfCurrent(text, marked) });
  const extraText = report.teamFindings.flatMap((f) => [
    ...(f.effortHours ? [{ source: f.id, text: f.effortHours.basis, ...marks(f.effortHours.basis, f.orgWords?.hoursBasis) }] : []),
    ...(f.fixPrompt ? [{ source: f.id, text: f.fixPrompt, ...marks(f.fixPrompt, f.orgWords?.fixPrompt) }] : []),
  ]);
  const sources = new Set(extraText.map((t) => t.source));
  const extra = buildDataset({ findings: [], metrics: [], extraText, orgNames: report.teamFindings.flatMap((f) => f.subjects.map((s) => s.label)) });
  const mine = <T extends { source: string }>(rows: T[]): T[] => rows.filter((r) => sources.has(r.source));
  return {
    figures: [...set.figures, ...mine(extra.figures)],
    dates: [...set.dates, ...mine(extra.dates)],
    identifiers: [...set.identifiers, ...mine(extra.identifiers)],
    tokens: [...set.tokens, ...mine(extra.tokens)],
    labels: [...set.labels, ...mine(extra.labels)],
  };
}

type Marks = SentenceOrgWords | null | undefined;
/** Where a text's marks are held in the digest: read them, and write new ones. */
type Slot = { get: (d: RunDigest, at: number[]) => Marks; set: (d: RunDigest, at: number[], marks: SentenceOrgWords) => void };

const OURS: SentenceOrgWords = { orgWordsMarked: true, orgWords: [] };
type AnyMarks = Record<string, unknown> | undefined;
const slotOf = <K extends string>(owner: (d: RunDigest, at: number[]) => { orgWords?: unknown } | undefined, key: K, item = false): Slot => ({
  get: (d, at) => {
    const held = (owner(d, at)?.orgWords as AnyMarks)?.[key];
    return (item ? (held as Marks[] | undefined)?.[at.at(-1)!] : held) as Marks;
  },
  set: (d, at, marks) => {
    const o = owner(d, at)! as { orgWords?: Record<string, unknown> };
    o.orgWords ??= {};
    if (!item) o.orgWords[key] = marks;
    else {
      const list = (o.orgWords[key] as Marks[] | undefined) ?? [];
      list[at.at(-1)!] = marks;
      o.orgWords[key] = list;
    }
  },
});
const finding = (d: RunDigest, at: number[]) => d.findings[at[0]!];
const metric = (d: RunDigest, at: number[]) => d.metrics[at[0]!];
const area = (d: RunDigest, at: number[]) => d.areas[at[0]!];

/**
 * Every text the digest serves, by its path with indices as [], and where its
 * marks are (DECISIONS.md 693). A text at a path not here has no marks, so it
 * is held: a field added to the digest is held until it's marked here, and a
 * test reads every string field of the schema and fails on one not listed.
 * `fixed` is a field whose schema allows only words of ours.
 */
export const TEXT_SLOTS: Readonly<Record<string, Slot | "fixed">> = {
  "findings[].title": slotOf(finding, "title"),
  "findings[].summary": slotOf(finding, "summary"),
  "findings[].recommendation": slotOf(finding, "recommendation"),
  "findings[].notMeasurableReason": slotOf(finding, "notMeasurableReason"),
  "findings[].value.reason": slotOf(finding, "valueReason"),
  "findings[].value.assumptions[]": slotOf(finding, "valueAssumptions", true),
  "findings[].value.unit": slotOf(finding, "valueUnit"),
  "findings[].value.period": slotOf(finding, "valuePeriod"),
  "findings[].effortHours.basis": slotOf(finding, "hoursBasis"),
  "findings[].fixPrompt": slotOf(finding, "fixPrompt"),
  "areas[].label": slotOf(area, "label"),
  "areas[].reason": slotOf(area, "reason"),
  "metrics[].label": slotOf(metric, "label"),
  "metrics[].definition": slotOf(metric, "definition"),
  "metrics[].reason": slotOf(metric, "reason"),
  "metrics[].assumptions[]": slotOf(metric, "assumptions", true),
  "metrics[].exclusions[]": slotOf(metric, "exclusions", true),
  "metrics[].unit": "fixed",
  "value.groups[].label": slotOf((d, at) => d.value.groups[at[0]!], "label"),
  "value.currencyNote": slotOf((d) => d.value, "currencyNote"),
  "value.currencySuggested": slotOf((d) => d.value, "currencySuggested"),
  "editionNote": slotOf((d) => d, "editionNote"),
  "plan.phases[].title": slotOf((d, at) => d.plan.phases[at[0]!], "title"),
  "plan.hoursTotal.note": slotOf((d) => d.plan.hoursTotal, "note"),
  "overall.reason": slotOf((d) => (d.overall.status === "not_measurable" ? d.overall : undefined), "reason"),
  "overall.caveat": slotOf((d) => (d.overall.status === "measured" ? d.overall : undefined), "caveat"),
  // AI readiness (DECISIONS.md 742).
  "readiness.opening": slotOf((d) => d.readiness, "opening"),
  "readiness.caveat": slotOf((d) => d.readiness, "caveat"),
  "readiness.pillars[].label": slotOf((d, at) => d.readiness?.pillars[at[0]!], "label"),
  "readiness.pillars[].question": slotOf((d, at) => d.readiness?.pillars[at[0]!], "question"),
  "readiness.pillars[].reason": slotOf((d, at) => d.readiness?.pillars[at[0]!], "reason"),
  // The path insights (DECISIONS.md 758).
  "paths.insights[].stages[]": slotOf((d, at) => d.paths?.insights[at[0]!], "stages", true),
  "paths.insights[].title": slotOf((d, at) => d.paths?.insights[at[0]!], "title"),
  "paths.insights[].summary": slotOf((d, at) => d.paths?.insights[at[0]!], "summary"),
  "paths.insights[].recommendation": slotOf((d, at) => d.paths?.insights[at[0]!], "recommendation"),
  "paths.headline.text": slotOf((d) => d.paths?.headline, "text"),
  "paths.notStated.reason": slotOf((d) => d.paths?.notStated, "reason"),
  "paths.notStated.unlock": slotOf((d) => d.paths?.notStated, "unlock"),
  // Stage probabilities against what happened (DECISIONS.md 845).
  "probability.stages[].stage": slotOf((d, at) => d.probability?.stages[at[0]!], "stage"),
  "probability.stages[].sentence": slotOf((d, at) => d.probability?.stages[at[0]!], "sentence"),
  "probability.headline.text": slotOf((d) => d.probability?.headline, "text"),
  "probability.note": slotOf((d) => d.probability, "note"),
  "probability.recommendation": slotOf((d) => d.probability, "recommendation"),
  "probability.notStated.reason": slotOf((d) => d.probability?.notStated, "reason"),
  "probability.notStated.unlock": slotOf((d) => d.probability?.notStated, "unlock"),
};

export type DigestText = { path: string; at: number[]; text: string };

/** Every text the digest serves, as digestTexts reads them, with where each is. */
export function digestTextsAt(value: unknown, path = "", at: number[] = [], key = ""): DigestText[] {
  if (STRUCTURAL_PATHS.has(path) || key === "orgWords") return [];
  if (typeof value === "string") return [{ path, at, text: value }];
  if (Array.isArray(value)) return value.flatMap((v, i) => digestTextsAt(v, `${path}[]`, [...at, i], key));
  if (value && typeof value === "object") return Object.entries(value).flatMap(([k, v]) => digestTextsAt(v, path ? `${path}.${k}` : k, at, k));
  return [];
}

/** A text's marks, or null when it has none it can be served with. An empty text needs none. */
export function marksOf(d: RunDigest, t: DigestText): SentenceOrgWords | null {
  if (t.text === "") return OURS;
  const slot = TEXT_SLOTS[t.path];
  if (slot === "fixed") return OURS;
  return slot?.get(d, t.at) ?? null;
}

const METRIC_TEXT = /^metrics\[\]\./;
const READINESS_TEXT = /^readiness\./;
const PATHS_TEXT = /^paths\./;
const PROBABILITY_TEXT = /^probability\./;

/**
 * Every text that lost its marks to a mask (682: they no longer fit its hash)
 * marked again, from the same text before the mask, with each mask placed as
 * fixed words of ours, the way the fix prompt carries its marks (672): a mask
 * that would cut through the org's words leaves the text unknown. Only where
 * the result is exactly the masked text.
 */
function remarked(before: RunDigest, after: RunDigest, raws: string[]): RunDigest {
  const out = structuredClone(after);
  const was = new Map(digestTextsAt(before).map((t) => [`${t.path}@${t.at.join(",")}`, t]));
  for (const t of digestTextsAt(out)) {
    const slot = TEXT_SLOTS[t.path];
    const old = was.get(`${t.path}@${t.at.join(",")}`);
    if (!slot || slot === "fixed" || !old || old.text === t.text || slot.get(out, t.at)) continue;
    const held = slot.get(before, old.at);
    if (!held) continue;
    let m: Marked = { text: old.text, spans: held.orgWords };
    for (const raw of raws) m = replaceMarked(m, heldPattern(raw), MASK, true);
    if (m.spans && m.text === t.text) slot.set(out, t.at, { orgWordsMarked: true, orgWords: m.spans });
  }
  const parsed = RunDigest.safeParse(out);
  return parsed.success ? parsed.data : after;
}

/**
 * Rule 10's marks, enforced (DECISIONS.md 693). A metric's text with no marks
 * is withheld whole, as "(detail withheld)", and counted with the masks; any
 * other text with none is counted as unmarked, and the digest is held. AI
 * readiness's texts are settled apart (settleReadiness, DECISIONS.md 742).
 */
export function enforceMarks(given: RunDigest): { digest: RunDigest; withheld: number; dropped: number; unmarked: number } {
  const digest = guardSentenceMarked(given);
  const out = structuredClone(digest);
  let withheld = 0;
  let unmarked = 0;
  // A metric whose label can't be marked goes whole: a value beside "(detail withheld)" would say nothing true.
  const dropped = new Set<number>();
  for (const t of digestTextsAt(digest)) {
    if (READINESS_TEXT.test(t.path) || PATHS_TEXT.test(t.path) || PROBABILITY_TEXT.test(t.path) || marksOf(digest, t)) continue;
    const slot = TEXT_SLOTS[t.path];
    if (t.path === "metrics[].label") dropped.add(t.at[0]!);
    else if (METRIC_TEXT.test(t.path) && slot && slot !== "fixed") {
      setText(out, t, MASK);
      slot.set(out, t.at, OURS);
      withheld++;
    } else unmarked++;
  }
  out.metrics = out.metrics.filter((_m, i) => !dropped.has(i));
  const parsed = RunDigest.safeParse(out);
  return parsed.success ? { digest: parsed.data, withheld, dropped: dropped.size, unmarked } : { digest, withheld: 0, dropped: 0, unmarked: unmarked + withheld + dropped.size };
}

/**
 * The guard's own sentence marked as ours wherever it lands (DECISIONS.md 822),
 * as findings, readiness and the paths already mark it: it is our words, every
 * character, with nothing of the org's, so a slot the guard filled is never
 * counted unmarked or withheld for want of marks. Marks only: no text changes,
 * and a slot already marked keeps its marks.
 */
export function guardSentenceMarked(digest: RunDigest): RunDigest {
  const at = digestTextsAt(digest).filter((t) => t.text === NAMED_PEOPLE_SENTENCE && !marksOf(digest, t));
  if (at.length === 0) return digest;
  const out = structuredClone(digest);
  for (const t of at) {
    const slot = TEXT_SLOTS[t.path];
    if (slot && slot !== "fixed") slot.set(out, t.at, OURS);
  }
  const parsed = RunDigest.safeParse(out);
  return parsed.success ? parsed.data : digest;
}

/** Puts a text in place by its path. */
function setText(d: RunDigest, t: DigestText, text: string): void {
  const keys = t.path.split(".");
  let node: unknown = d;
  let i = 0;
  keys.forEach((k, n) => {
    const name = k.replace(/\[\]/g, "");
    const arrays = (k.match(/\[\]/g) ?? []).length;
    const last = n === keys.length - 1;
    if (last && arrays === 0) return void ((node as Record<string, unknown>)[name] = text);
    node = (node as Record<string, unknown>)[name];
    for (let a = 0; a < arrays; a++) {
      const idx = t.at[i++]!;
      if (last && a === arrays - 1) return void ((node as unknown[])[idx] = text);
      node = (node as unknown[])[idx];
    }
  });
}

/** A text the digest serves with no marks, after the metrics' are withheld: unknown, so the portal couldn't set the org's words apart. */
export function unmarkedSentences(digest: RunDigest): number {
  return digestTextsAt(digest).filter((t) => !marksOf(digest, t)).length;
}

const masksIn = (digest: RunDigest): number => digestTexts(digest).reduce((n, text) => n + text.split(MASK).length - 1, 0);

/**
 * The digest as the counts read it: without AI readiness, which restates what they
 * already count (DECISIONS.md 742), and without the path insights, settled apart so
 * they never move a count or a hold (758).
 */
const counted = (digest: RunDigest): RunDigest => {
  const { readiness: _r, paths: _p, probability: _q, ...rest } = digest;
  return rest as RunDigest;
};

/**
 * AI readiness's texts (DECISIONS.md 742), settled on their own so they never move
 * a count: each that has no marks, or holds a figure that doesn't trace, is
 * withheld whole as "(detail withheld)", marked as ours, and a withheld reason's
 * figures go with it. If the block then didn't parse, it goes whole.
 */
export function settleReadiness(digest: RunDigest, set: FigureSet): { digest: RunDigest; withheld: number } {
  if (!digest.readiness) return { digest, withheld: 0 };
  const out = structuredClone(digest);
  const free = orgFree(set);
  let withheld = 0;
  for (const t of digestTextsAt(digest)) {
    if (!READINESS_TEXT.test(t.path) || t.text === MASK) continue;
    if (marksOf(digest, t) && checkText(digest, t, set, free).unmatched.length === 0) continue;
    const slot = TEXT_SLOTS[t.path];
    if (!slot || slot === "fixed") continue;
    setText(out, t, MASK);
    slot.set(out, t.at, OURS);
    if (t.path === "readiness.pillars[].reason") delete out.readiness!.pillars[t.at[0]!]!.figures;
    withheld++;
  }
  const parsed = RunDigest.safeParse(out);
  if (parsed.success) return { digest: parsed.data, withheld };
  const { readiness: _r, ...rest } = digest;
  return { digest: rest as RunDigest, withheld: withheld + 1 };
}

/**
 * The set the path insights' texts are traced against: every output's, and their
 * own findings' texts and facts, each under its finding's id, as a served
 * finding's are in the report's set. Only here: the counts never read it (758).
 */
export function pathsDataset(report: BuiltReport, set: FigureSet): FigureSet {
  const own = buildDataset({ findings: report.pathInsights ?? [], metrics: [] });
  return { figures: [...set.figures, ...own.figures], dates: [...set.dates, ...own.dates], identifiers: [...set.identifiers, ...own.identifiers], tokens: [...set.tokens, ...own.tokens], labels: [...set.labels, ...own.labels] };
}

/**
 * The path insights' texts (DECISIONS.md 758), settled as AI readiness's are (742):
 * each that has no marks, or holds a figure that doesn't trace, is withheld whole
 * as "(detail withheld)", marked as ours, and a withheld summary's figures go
 * with it. If the block then didn't parse, it goes whole.
 */
export function settlePaths(digest: RunDigest, set: FigureSet): { digest: RunDigest; withheld: number } {
  if (!digest.paths) return { digest, withheld: 0 };
  const out = structuredClone(digest);
  const free = orgFree(set);
  let withheld = 0;
  for (const t of digestTextsAt(digest)) {
    if (!PATHS_TEXT.test(t.path) || t.text === MASK) continue;
    if (marksOf(digest, t) && checkText(digest, t, set, free).unmatched.length === 0) continue;
    const slot = TEXT_SLOTS[t.path];
    if (!slot || slot === "fixed") continue;
    setText(out, t, MASK);
    slot.set(out, t.at, OURS);
    if (t.path === "paths.insights[].summary") delete out.paths!.insights[t.at[0]!]!.figures;
    withheld++;
  }
  const parsed = RunDigest.safeParse(out);
  if (parsed.success) return { digest: parsed.data, withheld };
  const { paths: _p, ...rest } = digest;
  return { digest: rest as RunDigest, withheld: withheld + 1 };
}

/**
 * The set the stage probability block's texts are traced against: every output's,
 * and its own finding's texts and facts under its id, as the paths block's are.
 * Only here: the counts never read it (845).
 */
export function probabilityDataset(report: BuiltReport, set: FigureSet): FigureSet {
  const own = buildDataset({ findings: report.probabilityInsights ?? [], metrics: [] });
  return { figures: [...set.figures, ...own.figures], dates: [...set.dates, ...own.dates], identifiers: [...set.identifiers, ...own.identifiers], tokens: [...set.tokens, ...own.tokens], labels: [...set.labels, ...own.labels] };
}

/**
 * The stage probability block's texts (DECISIONS.md 845), settled as the paths'
 * are (758): each that has no marks, or holds a figure that doesn't trace, is
 * withheld whole as "(detail withheld)", marked as ours, and a withheld
 * sentence's figures go with it. If the block then didn't parse, it goes whole.
 */
export function settleProbability(digest: RunDigest, set: FigureSet): { digest: RunDigest; withheld: number } {
  if (!digest.probability) return { digest, withheld: 0 };
  const out = structuredClone(digest);
  const free = orgFree(set);
  let withheld = 0;
  for (const t of digestTextsAt(digest)) {
    if (!PROBABILITY_TEXT.test(t.path) || t.text === MASK) continue;
    if (marksOf(digest, t) && checkText(digest, t, set, free).unmatched.length === 0) continue;
    const slot = TEXT_SLOTS[t.path];
    if (!slot || slot === "fixed") continue;
    setText(out, t, MASK);
    slot.set(out, t.at, OURS);
    if (t.path === "probability.stages[].sentence") delete out.probability!.stages[t.at[0]!]!.figures;
    withheld++;
  }
  const parsed = RunDigest.safeParse(out);
  if (parsed.success) return { digest: parsed.data, withheld };
  const { probability: _q, ...rest } = digest;
  return { digest: rest as RunDigest, withheld: withheld + 1 };
}

/**
 * The stage probability block settled, caught whole (DECISIONS.md 849): on a
 * throw the block goes, with one line of a fixed word, and the run goes on as it
 * would with no such finding, its withheld count absent as it is then.
 */
function settledProbability(digest: RunDigest, report: BuiltReport, set: FigureSet): { digest: RunDigest; withheld: number } {
  if (!digest.probability) return { digest, withheld: 0 };
  try {
    return settleProbability(digest, probabilityDataset(report, set));
  } catch {
    leftOut("settle");
    const { probability: _q, ...rest } = digest;
    return { digest: rest as RunDigest, withheld: 0 };
  }
}

/** The strict trace, caught whole: whatever goes wrong in it is said as `failed`, which holds the digest (DECISIONS.md 768, 909). */
function shadowOf(strict: typeof strictShadow, digest: RunDigest, report: BuiltReport, set: FigureSet, named: NamedValues, notFigures: NotFigures): NonNullable<CheckedDigest["strictShadow"]> {
  try {
    // Copies of all it reads, so nothing the trace does can reach the digest, report or set the run goes on with: it masks nothing.
    return { ok: true, shadow: strict(structuredClone(digest), structuredClone(report), structuredClone(set), structuredClone(named), undefined, undefined, structuredClone(notFigures)) };
  } catch (err) {
    // The error's name alone: a message can quote a text.
    return { ok: false, failed: err instanceof Error ? err.name : typeof err };
  }
}

export function checkedDigest({ input, pseudonyms, inventory, madeAt, build = buildReport, named = {}, notFigures = {}, strict = strictShadow, wording = false, probabilitySteps }: CheckedDigestFor): CheckedDigest {
  const none: CheckedDigest = { digest: null, masks: 0, unmatched: 0, unmarked: 0, held: "no_digest", readinessWithheld: 0, strict: 0, strictFailed: 0 };
  let report: BuiltReport;
  let digest: RunDigest;
  try {
    report = build(input);
    digest = buildDigest({ report, pseudonyms, inventory, madeAt, probabilitySteps });
  } catch {
    return none;
  }
  // The set the data as stored gives, so a mask never makes another figure untraceable (682).
  const set = digestDataset(report, pseudonyms);
  // Counted on the digest as first made, before any mask; only the hold reads it, and it masks nothing (DECISIONS.md 768, 909).
  const shadow = shadowOf(strict, digest, report, set, named, notFigures);
  const strictCount = shadow.ok ? strictCounted(shadow.shadow) : 0;
  const strictFailed = shadow.ok ? 0 : 1;
  // Every count reads the digest without AI readiness, so the block can never change one, nor what is masked (742).
  const raws = untraced(counted(digest), set);
  // The report the digest is finally made from, masks in it: the named wording reads its findings as stored (840).
  let final = report;
  if (raws.length > 0) {
    try {
      // A finding's title and a metric's label are never masked: a figure there stays, untraced, and holds (909).
      const masked = build(maskInput(input, raws, { keepTitles: true }).input);
      final = masked;
      digest = remarked(digest, buildDigest({ report: masked, pseudonyms, inventory, madeAt, probabilitySteps }), raws);
    } catch {
      return none;
    }
  }
  const unmatched = untraced(counted(digest), set).length;
  // A metric's text that can't be marked is withheld, and counted with the masks; any other is held.
  const enforced = enforceMarks(digest);
  // Readiness's texts after, apart: withheld where they can't be vouched for, and never counted (742).
  const settled = settleReadiness(enforced.digest, set);
  // The path insights' after, apart, the same way (758).
  const hadPaths = settled.digest.paths !== undefined;
  const paths = settlePaths(settled.digest, pathsDataset(report, set));
  // The stage probabilities' after, apart, the same way (845).
  const probability = settledProbability(paths.digest, report, set);
  const hadProbability = probability.digest.probability !== undefined || probability.withheld > 0;
  digest = probability.digest;
  // Each metric left out whole counts as one mask, as each "(detail withheld)" does.
  const masks = masksIn(counted(digest)) + enforced.dropped;
  const unmarked = enforced.unmarked;
  const held = unmatched > 0 || masks > HELD_FOR_US_MASKS || unmarked > 0 || strictCount > 0 || strictFailed > 0 ? "digest_held" : null;
  return { digest, masks, unmatched, unmarked, held, readinessWithheld: settled.withheld, strict: strictCount, strictFailed, ...(hadPaths ? { pathsWithheld: paths.withheld } : {}), ...(hadProbability ? { probabilityWithheld: probability.withheld } : {}), strictShadow: shadow, ...(wording ? { named: namedOrNull(final, digest, pseudonyms, set) } : {}) };
}

/** The named wording of an automatic run or gated pulse, caught whole: whatever goes wrong in it costs the wording only (840). */
function namedOrNull(report: BuiltReport, digest: RunDigest, pseudonyms: Pseudonymiser, set: FigureSet): NamedOutcome | null {
  try {
    return buildNamedWording({ report, digest, pseudonyms, set, marksRequired: true });
  } catch {
    return null;
  }
}
