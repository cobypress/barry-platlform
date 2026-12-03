import type { Finding, Score } from "../schemas/index.ts";
import { CONFIDENCE_FACTORS, CRITICAL_CAP, overallScore, scoreDomain, SEVERITY_WEIGHTS, type OverallScore } from "../domains/scoring.ts";
import { domainLabel } from "../narrative/select.ts";
import { ATTRIBUTION_WITHHELD } from "../schemas/digest.ts";
import type { Progress } from "./compare.ts";

// What moved the score between two checks (DECISIONS.md 865): a three-step walk
// through the real scorer, per area scored in both runs and for the overall. S0 is
// the earlier score as stored; S1 the scorer on the earlier findings as read with
// the fixed rules replaced by this run's findings for them; S2 the same with the
// new issues' rules replaced too; S3 this run's score. Each part is a difference
// of two whole scores, so they sum to the printed move with nothing apportioned.
// Fixes are counted before new issues; the other order can differ by one point,
// which the owner accepted. No per-fix number is ever made.

/** Why a part of the split is not given: the digest's own list. Numbers and codes only: the block holds no text. */
export { ATTRIBUTION_WITHHELD };
export type AttributionWithheldKind = (typeof ATTRIBUTION_WITHHELD)[number];

export type AttributionParts = { before: number; after: number; fixedPts: number; newPts: number; restPts: number; fixedRules: number; newRules: number };
export type AttributionWithheld = { withheld: AttributionWithheldKind };
export type AreaAttribution = { domain: string } & ((AttributionParts & { fixedFindingIds: string[]; newFindingIds: string[] }) | AttributionWithheld);
export type Attribution = { baselineRunId: string; overall: AttributionParts | AttributionWithheld; cappedNow: boolean; areas: AreaAttribution[] };

/**
 * The earlier run as read: its findings before overrides and team level, and its scores as stored. Not its rule set
 * version: the scorer's version argument only stamps its result, so whether today's scorer reproduces the stored
 * score is asked of the findings alone.
 */
export type AttributionThen = { findings: Finding[]; scores: Score[] };
/** This run as read: its findings before overrides and team level, and its overall score as printed. */
export type AttributionNow = { findings: Finding[]; overall: OverallScore };

export const isParts = <T extends object>(x: T | AttributionWithheld): x is Exclude<T, AttributionWithheld> => !("withheld" in x);

const weightOf = (f: Finding): number => SEVERITY_WEIGHTS[f.severity] * CONFIDENCE_FACTORS[f.confidence];

/** The rules a score counted, by the findings it names (the scorer's own list, never worked out again here). */
function countedRules(score: Score, findings: Finding[]): string | null {
  if (score.status !== "measured") return null;
  const byId = new Map(findings.map((f) => [f.id, f.ruleId]));
  return [...new Set(score.findingIds.map((id) => byId.get(id) ?? `?${id}`))].sort().join("\n");
}

/**
 * The split for a comparison (DECISIONS.md 865), or a kind for each part withheld.
 * Membership is by rule, from `fixed` and `added`; the findings scored are the
 * ones as read, never the team-level or overridden ones (an override moves no score).
 */
export function attributionOf(p: Pick<Progress, "baselineRunId" | "score" | "areas" | "fixed" | "added">, then: AttributionThen, now: AttributionNow): Attribution {
  const fixedRules = new Set(p.fixed.map((c) => c.ruleId));
  const addedRules = new Set(p.added.map((c) => c.ruleId));
  const replace = (rules: ReadonlySet<string>): Finding[] => [...then.findings.filter((f) => !rules.has(f.ruleId)), ...now.findings.filter((f) => rules.has(f.ruleId))];
  const f0 = then.findings;
  const f1 = replace(fixedRules);
  const f2 = replace(new Set([...fixedRules, ...addedRules]));
  const domainsOf = (findings: Finding[], ruleId: string): string[] => [...new Set(findings.filter((f) => f.ruleId === ruleId).map((f) => f.domain))].sort();
  // A replaced rule whose area differs between the runs: both areas it sits in are withheld.
  const moved = new Set<string>();
  for (const ruleId of new Set([...fixedRules, ...addedRules])) {
    const [a, b] = [domainsOf(then.findings, ruleId), domainsOf(now.findings, ruleId)];
    if (a.length && b.length && a.join() !== b.join()) for (const d of [...a, ...b]) moved.add(d);
  }
  // A rule's area: the earlier run's for a fix, this run's for a new issue.
  const ruleDomain = (ruleId: string, findings: Finding[]): string | undefined => findings.find((f) => f.ruleId === ruleId)?.domain;
  const earlier = new Map(then.findings.map((f) => [f.id, f]));
  const removed = (id: string): number => {
    const f = earlier.get(id);
    return f?.status === "issue" ? weightOf(f) : 0;
  };
  const walked = new Map<string, [Score, Score]>();
  const areas = p.areas.map((a): AreaAttribution => {
    const withheld = (kind: AttributionWithheldKind): AreaAttribution => ({ domain: a.domain, withheld: kind });
    if (a.before === null) return withheld("not_scored_then");
    if (a.after === null) return withheld("not_scored_now");
    const s0 = scoreDomain(a.domain, f0);
    if (s0.status !== "measured" || s0.score !== a.before) return withheld("scoring_changed");
    if (moved.has(a.domain)) return withheld("rule_moved_area");
    const s1 = scoreDomain(a.domain, f1);
    const s2 = scoreDomain(a.domain, f2);
    if (s1.status !== "measured" || s2.status !== "measured") return withheld("rule_moved_area");
    const counted = [countedRules(s0, f0), countedRules(s1, f1), countedRules(s2, f2)];
    if (counted[0] !== counted[1] || counted[1] !== counted[2]) return withheld("rule_moved_area");
    const fixedPts = s1.score - s0.score;
    const newPts = s2.score - s1.score;
    if (fixedPts < 0 || newPts > 0) return withheld("unexpected_sign");
    walked.set(a.domain, [s1, s2]);
    const fixedHere = p.fixed.filter((c) => (ruleDomain(c.ruleId, then.findings) ?? ruleDomain(c.ruleId, now.findings)) === a.domain);
    const addedHere = p.added.filter((c) => ruleDomain(c.ruleId, now.findings) === a.domain);
    // Largest weight removed first (severity weight by confidence of the earlier issue); stable, so ties keep the list's order.
    const fixedFindingIds = fixedHere.flatMap((c) => c.findingIds).map((id, i) => ({ id, i, w: removed(id) })).sort((x, y) => y.w - x.w || x.i - y.i).map((x) => x.id);
    return {
      domain: a.domain,
      before: a.before,
      after: a.after,
      fixedPts,
      newPts,
      restPts: a.after - s2.score,
      fixedRules: fixedHere.length,
      newRules: addedHere.length,
      fixedFindingIds,
      newFindingIds: addedHere.flatMap((c) => c.findingIds),
    };
  });
  const cappedNow = now.overall.status === "measured" && now.overall.capped;
  return { baselineRunId: p.baselineRunId, overall: overallOf(p, then, f0, f1, f2, areas, walked), cappedNow, areas };
}

/**
 * The overall's split: overallScore over the earlier run's full list of areas (its weight counts every area passed
 * in), with the walked areas' scores in place and the walked findings for the critical cap. An area the walk had to
 * withhold for a change of scoring or a rule that moved withholds the overall too, since its part could only be
 * left as it was stored and would read as nothing fixed there.
 */
function overallOf(p: Pick<Progress, "score" | "fixed" | "added">, then: AttributionThen, f0: Finding[], f1: Finding[], f2: Finding[], areas: AreaAttribution[], walked: Map<string, [Score, Score]>): AttributionParts | AttributionWithheld {
  const { before, after } = p.score;
  if (before === null) return { withheld: "not_scored_then" };
  if (after === null) return { withheld: "not_scored_now" };
  const s0 = overallScore(then.scores, f0);
  if (s0.status !== "measured" || s0.score !== before) return { withheld: "scoring_changed" };
  for (const kind of ["scoring_changed", "rule_moved_area", "unexpected_sign"] as const) if (areas.some((a) => !isParts(a) && a.withheld === kind)) return { withheld: kind };
  // An earlier area scored then and not now keeps its stored score: its change is in the rest.
  const at = (step: 0 | 1): Score[] => then.scores.map((s) => walked.get(s.domain)?.[step] ?? s);
  const s1 = overallScore(at(0), f1);
  const s2 = overallScore(at(1), f2);
  if (s1.status !== "measured" || s2.status !== "measured") return { withheld: "rule_moved_area" };
  const fixedPts = s1.score - s0.score;
  const newPts = s2.score - s1.score;
  if (fixedPts < 0 || newPts > 0) return { withheld: "unexpected_sign" };
  return { before, after, fixedPts, newPts, restPts: after - s2.score, fixedRules: p.fixed.length, newRules: p.added.length };
}

// The owner's approved sentences (3 December 2026, DECISIONS.md 865), word for word, with singular forms for 1 issue
// and 1 point. Each comes with the figures it prints in the kind the number check reads them: "N points" as points,
// a count of issues and T1's "took off N" as plain numbers ("took off N points" as points, 866), and T6's parts signed
// as written.

/** One printed sentence and what the number check must hold for it. */
export type Said = { text: string; numbers: number[]; points: number[] };

/** The sentence said where the split is withheld because we score differently now, or a rule moved. */
export const ATTRIBUTION_WITHHELD_SENTENCE = "We score this differently now, so we can't split this change.";

const issues = (n: number): string => (n === 1 ? "1 issue" : `${n} issues`);
const newIssues = (n: number): string => (n === 1 ? "1 new issue" : `${n} new issues`);
const points = (n: number): string => (n === 1 ? "1 point" : `${n} points`);
/** A part as T6 writes it: a fix with its plus, a loss with its minus, nothing on 0. */
const signed = (n: number, plus: boolean): string => (n > 0 ? `${plus ? "+" : ""}${n}` : n < 0 ? `−${-n}` : "0");

/**
 * The overall's sentences (T1 to T5, T2 after them, or the withheld sentence), or none. T1 and T3 drop their clause
 * on new issues where there are none. Three cases the approved sentences did not cover are said in their words
 * rearranged (DECISIONS.md 866): new issues and no fixes; T4 followed by the points new issues took off; and a score
 * that did not move, which "stayed at" its figure, never "went from 66 to 66". New issues that cost no whole point
 * are said in 866's zero form after the first sentence, never as "took off 0" (867). Nothing where no sentence is true: a
 * part not scored in one run, a sign we did not expect, or no move and nothing fixed or new.
 */
export function attributionSentences(a: Attribution | undefined): Said[] {
  if (!a) return [];
  const o = a.overall;
  if (!isParts(o)) return o.withheld === "scoring_changed" || o.withheld === "rule_moved_area" ? [{ text: ATTRIBUTION_WITHHELD_SENTENCE, numbers: [], points: [] }] : [];
  const { before, after, fixedPts, newPts, restPts, fixedRules, newRules } = o;
  const rest: Said[] = restPts === 0 ? [] : [{ text: `The other ${points(Math.abs(restPts))} ${restPts > 0 ? "up" : "down"} ${Math.abs(restPts) === 1 ? "is" : "are"} not from fixes or new issues: they come from checks we changed, checks measured for the first time or not measured this time, and open issues that read differently.`, numbers: [], points: [Math.abs(restPts)] }];
  // The move itself, where a sentence opens with it (866): "stayed at" when it did not move.
  const moved = before === after ? { text: `Your score stayed at ${before}.`, numbers: [before] } : { text: `Your score went from ${before} to ${after}.`, numbers: [before, after] };
  // What new issues took off, as its own sentence (866): after T4, or after the move where nothing was fixed.
  const tookOff: Said[] = newRules > 0 && newPts < 0 ? [{ text: `${newIssues(newRules)} took off ${points(-newPts)}.`, numbers: [newRules], points: [-newPts] }] : [];
  // New issues that cost no whole point (867): 866's zero form as its own sentence, never "took off 0".
  const zero: Said[] = newRules > 0 && newPts === 0 ? [{ text: `The ${newIssues(newRules)} did not move the score by a whole point.`, numbers: [newRules], points: [] }] : [];
  if (fixedRules > 0 && fixedPts > 0) {
    const added = newRules > 0 && newPts < 0 ? `, and ${newIssues(newRules)} took off ${-newPts}.` : ".";
    const fixed = `${issues(fixedRules)} you fixed added ${points(fixedPts)}${added}`;
    const opening = after < before ? { text: `Your score fell from ${before} to ${after}, although the ${fixed}`, numbers: [before, after] } : { text: `${moved.text} The ${fixed}`, numbers: moved.numbers };
    const numbers = [...opening.numbers, fixedRules, ...(newRules > 0 && newPts < 0 ? [newRules, -newPts] : [])];
    return [{ text: opening.text, numbers, points: [fixedPts] }, ...zero, ...rest];
  }
  if (fixedRules > 0) {
    const capped = a.cappedNow ? ` It is held at ${CRITICAL_CAP} while a critical issue is open.` : "";
    return [{ text: `The ${issues(fixedRules)} you fixed did not move the score by a whole point.${capped}`, numbers: [fixedRules, ...(a.cappedNow ? [CRITICAL_CAP] : [])], points: [] }, ...tookOff, ...zero, ...rest];
  }
  if (newRules > 0) {
    if (newPts === 0) return [...zero, ...rest];
    const [t] = tookOff as [Said];
    return [{ text: `${moved.text} ${t.text}`, numbers: [...moved.numbers, ...t.numbers], points: t.points }, ...rest];
  }
  if (newPts === 0 && before !== after) return [{ text: `None of the change from ${before} to ${after} comes from issues fixed or new issues.`, numbers: [before, after], points: [] }];
  return [];
}

/** T6, one line for each area whose score moved and whose split is given, in the comparison's order. */
export function attributionAreaLines(a: Attribution | undefined): Said[] {
  if (!a) return [];
  return a.areas.flatMap((x): Said[] => {
    if (!isParts(x) || x.before === x.after) return [];
    return [{ text: `${domainLabel(x.domain)} ${x.before} to ${x.after}: fixes ${signed(x.fixedPts, true)}, new issues ${signed(x.newPts, false)}, other changes ${signed(x.restPts, false)}.`, numbers: [x.before, x.after, x.fixedPts, x.newPts, x.restPts], points: [] }];
  });
}

/** The slide's one note: the overall's sentences as one paragraph, or null (DECISIONS.md 865). */
export function attributionNote(a: Attribution | undefined): string | null {
  const said = attributionSentences(a);
  return said.length ? said.map((s) => s.text).join(" ") : null;
}

/** Every figure a page about progress prints from the split, by the kind the number check reads it as. */
export function attributionFigures(a: Attribution | undefined): { numbers: number[]; points: number[] } {
  const said = [...attributionSentences(a), ...attributionAreaLines(a)];
  return { numbers: said.flatMap((s) => s.numbers), points: said.flatMap((s) => s.points) };
}
