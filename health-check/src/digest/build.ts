import { editionNoteFor, isEditionNote, isScoreCaveat, scoreCaveatFor } from "../narrative/edition-note.ts";
import { createHash } from "node:crypto";
import { averageBeside } from "../domains/average.ts";
import { CURRENCY_NOT_NAMED } from "../engine/currency.ts";
import { holdsNameOrSecret } from "../narrative/guard.ts";
import { READINESS_CAVEAT, readinessOpening, type BuiltReport } from "../narrative/sections.ts";
import { PILLARS, type Readiness } from "../narrative/readiness.ts";
import { buildPlan, DOMAIN_LABELS, domainLabel, PHASE_TITLES } from "../narrative/select.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { knownPeople } from "../fix/prompt.ts";
import { saidMade, spansIfCurrent, textSha256, type OrgSpan } from "../engine/org-words.ts";
import { engineOwn, orgValuesOf } from "../engine/automatic-words.ts";
import { areaReasonFrom, areaReasonParts, AREA_REASON_TODAY, UNSCORED_RULES, unscoredVersion } from "../domains/scoring.ts";
import { hasLoosened, hasTightened, issueUnder, passedUnder } from "../engine/loosened.ts";
import { DigestAttribution, DIGEST_VERSION, NAMED_PEOPLE_SENTENCE, RunDigest, type DigestArea, type DigestReadiness, type DigestFinding, type DigestMetric, type DigestTotal, type DigestValueModel, type SentenceOrgWords } from "../schemas/digest.ts";
import { FIX_PROMPT_MAX, type Finding, type Metric } from "../schemas/index.ts";
import type { Inventory } from "../schemas/inventory.ts";
import { GROUPS, HEADLINE_KINDS, type ValueKind } from "../value/model.ts";
import { digestPaths, PATHS_CODE_PATHS, pathsWords } from "./paths.ts";
import { isStepNote } from "./step-notes.ts";
import { PROBABILITY_CODE_PATHS, PROBABILITY_STEPS, probabilityAfter, probabilityBefore, type ProbabilitySteps } from "./probability.ts";

// The run digest (DECISIONS.md 632): made by code, with no Claude, from the
// built report the documents are made from, so a consultant's corrections are
// already in every figure, and from the run's own pseudonym map, which only the
// worker holds, so text that could name someone is caught here. The console
// can check a token's or an email's shape, never a real name.

/** Any pseudonym token, `[[email]]` included: a name was meant to go back in, which never happens here. */
const TOKEN = /\[\[[a-z]+[:\]]/;
const EMAIL = /@/;
/** A Salesforce id's shape, 15 or 18 letters and digits with at least one digit. */
export const SALESFORCE_ID = /\b(?=[a-zA-Z0-9]*\d)[a-zA-Z0-9]{15}(?:[a-zA-Z0-9]{3})?\b/;

/** Words run together in an API name, apart: "ReedExportJob" as "Reed Export Job", so a name inside one is seen. */
const camelApart = (text: string): string => text.replace(/(\p{Ll})(\p{Lu})/gu, "$1 $2").replace(/(\p{Lu})(\p{Lu}\p{Ll})/gu, "$1 $2");

/**
 * Whether text could name someone or hold a secret: a token, an email, an id's
 * shape, or anything the guard in front of Claude would change or refuse, on
 * the text as written and with run-together words apart. That guard is the
 * engine's one name check; this adds only the shapes it leaves to scrub().
 */
export function holdsPersonOrSecret(text: string, pseudonyms: Pseudonymiser): boolean {
  return TOKEN.test(text) || EMAIL.test(text) || SALESFORCE_ID.test(text) || holdsNameOrSecret(text, pseudonyms) || holdsNameOrSecret(camelApart(text), pseudonyms);
}

/** Text as the digest keeps it: as written, or the one fixed sentence. An empty recommendation stays empty. */
export function digestText(text: string, pseudonyms: Pseudonymiser): string {
  return text === "" || !holdsPersonOrSecret(text, pseudonyms) ? text : NAMED_PEOPLE_SENTENCE;
}

const sha256 = (text: string): string => createHash("sha256").update(text, "utf8").digest("hex");

/** Every name an inventory row is shown by: objects, fields, packages, apps, profiles, permission sets and limits. */
export function inventoryNames(inventory: Inventory): string[] {
  const names: Array<string | null> = [];
  if ("rows" in inventory.fillRates) {
    for (const o of inventory.fillRates.rows) {
      names.push(o.object);
      if ("fields" in o) names.push(...o.fields.map((f) => f.field), ...o.skipped.map((s) => s.field));
    }
  }
  if ("rows" in inventory.packages) for (const p of inventory.packages.rows) names.push(p.namespace, p.name, p.versionName);
  if ("rows" in inventory.connectedApps) for (const a of inventory.connectedApps.rows) names.push(a.name);
  if ("rows" in inventory.riskyPermissions) for (const p of inventory.riskyPermissions.rows) names.push(p.name, p.apiName, p.namespace, ...p.grants);
  if ("rows" in inventory.limits) for (const l of inventory.limits.rows) names.push(l.name);
  return names.filter((n): n is string => typeof n === "string" && n.length > 0);
}

/** A name's words as written, split on underscores, spaces, punctuation, digits and case changes. */
const wordsAsWritten = (name: string): string[] =>
  name
    .replace(/(\p{Ll})(\p{Lu})/gu, "$1 $2")
    .replace(/(\p{Lu})(\p{Lu}\p{Ll})/gu, "$1 $2")
    .split(/[^\p{L}\p{M}]+/u)
    .filter(Boolean);

const fold = (word: string): string => word.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase();

/**
 * Whether an inventory name names a known person in a way no ordinary field name
 * does (DECISIONS.md 636): the first name and surname as whole words side by side
 * in either order ("Sam_Reed_Queue"), or run together as one whole word
 * ("samreed_export", "reedsam"), or initial and surname as one whole word written
 * in one case ("sreed", "SREED"). Never a first name or surname alone, never a
 * part of a longer word, and never a capitalised word ("Amount" is a word, not
 * A. Mount), so Amount__c, Unit_Price__c, Response_Time__c and Days_Open__c stay.
 */
export function inventoryNameNamesPerson(name: string, pseudonyms: Pseudonymiser): boolean {
  const written = wordsAsWritten(name);
  const words = written.map(fold);
  for (const parts of knownPeople(pseudonyms)) {
    if (parts.length < 2) continue;
    const [first, last] = [parts[0]!, parts.at(-1)!];
    for (let i = 0; i < words.length; i++) {
      const w = words[i]!;
      if ((w === first && words[i + 1] === last) || (w === last && words[i + 1] === first)) return true;
      if (w === `${first}${last}` || w === `${last}${first}`) return true;
      const oneCase = written[i] === written[i]!.toLowerCase() || written[i] === written[i]!.toUpperCase();
      if (oneCase && last.length >= 3 && w === `${first[0]}${last}`) return true;
    }
  }
  return false;
}

/** The hashes of the inventory's names that hold a known person's name, sorted, each once. The names themselves never leave. */
export function withheldNames(inventory: Inventory | null, pseudonyms: Pseudonymiser): string[] {
  if (!inventory) return [];
  // And a whole-word match on people's names (DECISIONS.md 636), so a lower-case run-together name ("sreed_sync") is caught.
  return [...new Set(inventoryNames(inventory).filter((n) => holdsPersonOrSecret(n, pseudonyms) || inventoryNameNamesPerson(n, pseudonyms)).map(sha256))].sort();
}

// Each part is put together from the report as it stands; guardDigest then takes every string in it through the guard.

function digestFinding(f: Finding, change: RuleChangeContext): DigestFinding {
  const v = f.value;
  return {
    id: f.id,
    ruleId: f.ruleId,
    domain: f.domain,
    status: f.status,
    severity: f.severity,
    confidence: f.confidence,
    title: f.title,
    summary: f.summary,
    recommendation: f.recommendation,
    recommendationType: f.recommendationType,
    value: v.kind === "not_sized" ? { kind: "not_sized", reason: v.reason } : { kind: v.kind, amount: v.amount, unit: v.unit, period: v.period, assumptions: [...v.assumptions] },
    effortSize: f.effort.size,
    notMeasurableReason: f.notMeasurableReason,
    ...(f.notMeasurableKind ? { notMeasurableKind: f.notMeasurableKind } : {}),
    ...(f.effortHours ? { effortHours: { low: f.effortHours.low, high: f.effortHours.high, basis: f.effortHours.basis, ...(f.effortHours.partial ? { partial: true as const } : {}) } } : {}),
    ...(f.timeBand ? { timeBand: f.timeBand } : {}),
    ...(f.fixComplexity ? { fixComplexity: f.fixComplexity } : {}),
    ...(f.difficulty ? { difficulty: f.difficulty } : {}),
    ...fixPromptOf(f),
    ...checkerReadOf(f),
    ...ruleChangeOf(f, change),
    ...(f.amountsUnnamed ? { amountsUnnamed: true as const } : {}),
    ...orgWordsOf(f),
  };
}

/** What the code checker read, for one of its six groups' issues and passes only (DECISIONS.md 673): the console's re-check needs it. */
function checkerReadOf(f: Finding): { checkerRead?: DigestFinding["checkerRead"] } {
  if (!UNSCORED_RULES.has(f.ruleId) || f.status === "not_measurable") return {};
  const { readClasses, readTriggers, alreadyListed } = f.facts;
  const count = (n: number | undefined): n is number => typeof n === "number" && Number.isInteger(n) && n >= 0;
  if (!count(readClasses) || !count(readTriggers) || !count(alreadyListed)) return {};
  return { checkerRead: { readClasses, readTriggers, alreadyListed } };
}

type RuleChangeContext = { ownCalls: number; carried: Readonly<Record<string, number>> };

/**
 * Every finding's rule version (DECISIONS.md 732), so a rule loosened later can be
 * told apart from its first run on. For a rule we have loosened, a pass also carries
 * the earlier versions its reading would still have been an issue under, and where
 * this run's comparison kept the rule apart, the version of the issue it stands apart
 * from. The console needs these to tell a fix from a pass that came only from our
 * change, since a later run may have no link to the run that raised the issue. For a
 * rule we have tightened (DECISIONS.md 754), an issue carries the mirror: the earlier
 * versions its reading would have passed under, so an issue after such a pass is open,
 * not new.
 */
export function ruleChangeOf(f: Finding, change: RuleChangeContext): Pick<DigestFinding, "ruleVersion" | "issueUnder" | "carriedFrom" | "passedUnder"> {
  const loosened = hasLoosened(f.ruleId);
  const tightened = hasTightened(f.ruleId);
  // For any rule the comparison keeps apart (a loosening, or a version that went back, DECISIONS.md 777 and 778): the
  // version of the issue its pass stands apart from, so a reader of two runs sees it. Nothing kept apart: as before.
  const from = Object.hasOwn(change.carried, f.ruleId) && f.status !== "issue" ? change.carried[f.ruleId] : undefined;
  if (!loosened && !tightened) return { ruleVersion: f.ruleVersion, ...(from !== undefined ? { carriedFrom: from } : {}) };
  // Neither verdict on a reading the score leaves out (778, 779): version 4 is always a pass, across neither version
  // 3's loosening nor its tightening, so it says nothing of what the older lines would have read.
  const under = loosened && !unscoredVersion(f) ? issueUnder(f, change.ownCalls) : undefined;
  // For a rule we have tightened, an issue's verdict on the old line (DECISIONS.md 754): the mirror of issueUnder.
  const passed = tightened && !unscoredVersion(f) ? passedUnder(f, change.ownCalls) : undefined;
  return { ruleVersion: f.ruleVersion, ...(under ? { issueUnder: under } : {}), ...(from !== undefined ? { carriedFrom: from } : {}), ...(passed ? { passedUnder: passed } : {}) };
}

/**
 * An issue's fix prompt (DECISIONS.md 672), from the report as corrected: a
 * correction that changed a figure has already dropped it (628), so it isn't
 * here. Whole or not at all: one over the limit (the engine makes none) is left
 * out, never cut mid-instruction.
 */
function fixPromptOf(f: Finding): Pick<DigestFinding, "fixPrompt"> {
  return f.status === "issue" && f.fixPrompt && f.fixPrompt.length <= FIX_PROMPT_MAX ? { fixPrompt: f.fixPrompt } : {};
}

const MARKED = ["title", "summary", "recommendation", "notMeasurableReason"] as const;
type Marked = (typeof MARKED)[number];

/**
 * The sentences the engine vouches for (DECISIONS.md 655), each only while it
 * still reads as it did when it was marked: a consultant's corrected figure or
 * the team-level wording changes the text and leaves it unknown.
 */
function orgWordsOf(f: Finding): Pick<DigestFinding, "orgWords"> {
  const out: NonNullable<DigestFinding["orgWords"]> = {};
  for (const key of MARKED) {
    const text = f[key];
    const spans = typeof text === "string" ? spansIfCurrent(text, f.orgWords?.[key]) : null;
    if (spans) out[key] = { orgWordsMarked: true, orgWords: spans };
  }
  // A value's reason, its assumptions all together or none, and the hours' basis (DECISIONS.md 663).
  const marks = f.orgWords;
  const v = f.value;
  if (v.kind === "not_sized") {
    const spans = spansIfCurrent(v.reason, marks?.valueReason);
    if (spans) out.valueReason = { orgWordsMarked: true, orgWords: spans };
  } else if (marks?.valueAssumptions) {
    const held = marks.valueAssumptions;
    const each = v.assumptions.map((a, i) => spansIfCurrent(a, held[i])).filter((s): s is OrgSpan[] => s !== null);
    if (held.length === v.assumptions.length && each.length === v.assumptions.length) out.valueAssumptions = each.map((s) => ({ orgWordsMarked: true, orgWords: s }));
  }
  // A period said made, kept on the finding only where code checks the digest (DECISIONS.md 756).
  if (v.kind !== "not_sized" && marks?.valuePeriod) {
    const spans = spansIfCurrent(v.period, marks.valuePeriod);
    if (spans) out.valuePeriod = { orgWordsMarked: true, orgWords: spans };
  }
  if (f.effortHours) {
    const spans = spansIfCurrent(f.effortHours.basis, marks?.hoursBasis);
    if (spans) out.hoursBasis = { orgWordsMarked: true, orgWords: spans };
  }
  // The fix prompt's marks, only beside the prompt the digest holds and only while it still hashes to them (DECISIONS.md 672).
  const prompt = fixPromptOf(f).fixPrompt;
  if (prompt) {
    const spans = spansIfCurrent(prompt, marks?.fixPrompt);
    if (spans) out.fixPrompt = { orgWordsMarked: true, textSha256: textSha256(prompt), orgWords: spans };
  }
  return Object.keys(out).length > 0 ? { orgWords: out } : {};
}

/**
 * The marks once the text guard has run: a sentence it replaced with the fixed
 * sentence holds only the engine's words; one it changed any other way (none
 * does today) is unknown.
 */
function afterGuard(before: DigestFinding, after: DigestFinding): DigestFinding {
  const marks: NonNullable<DigestFinding["orgWords"]> = { ...after.orgWords };
  for (const key of MARKED) {
    if (before[key as Marked] === after[key as Marked]) continue;
    if (after[key] === NAMED_PEOPLE_SENTENCE) marks[key] = { orgWordsMarked: true, orgWords: [] };
    else delete marks[key];
  }
  // The same for the value and the hours (DECISIONS.md 663): the fixed sentence is the engine's, any other change unknown.
  const replaced = (was: string | undefined, now: string | undefined, held: SentenceOrgWords | undefined): SentenceOrgWords | undefined =>
    was === now ? held : now === NAMED_PEOPLE_SENTENCE ? { orgWordsMarked: true, orgWords: [] } : undefined;
  const [vb, va] = [before.value, after.value];
  if (vb.kind === "not_sized" && va.kind === "not_sized") marks.valueReason = replaced(vb.reason, va.reason, marks.valueReason);
  if (vb.kind !== "not_sized" && va.kind !== "not_sized" && marks.valueAssumptions) {
    const held = marks.valueAssumptions;
    const each = va.assumptions.map((a, i) => replaced(vb.assumptions[i], a, held[i])).filter((m): m is SentenceOrgWords => m !== undefined);
    marks.valueAssumptions = each.length === va.assumptions.length && va.assumptions.length === vb.assumptions.length ? each : undefined;
  }
  if (before.effortHours && after.effortHours) marks.hoursBasis = replaced(before.effortHours.basis, after.effortHours.basis, marks.hoursBasis);
  for (const key of ["valueReason", "valueAssumptions", "hoursBasis"] as const) if (marks[key] === undefined) delete marks[key];
  // A fix prompt the guard changed in any way is left out whole, with its marks: never the fixed sentence in a prompt's place (DECISIONS.md 672).
  // The marks' hash is the prompt's, which no guard reads as text.
  const promptKept = after.fixPrompt !== undefined && after.fixPrompt === before.fixPrompt;
  if (promptKept && before.orgWords?.fixPrompt) marks.fixPrompt = before.orgWords.fixPrompt;
  else delete marks.fixPrompt;
  const { orgWords: _was, fixPrompt: _prompt, ...rest } = after;
  const kept = promptKept ? { ...rest, fixPrompt: after.fixPrompt } : rest;
  return Object.keys(marks).length > 0 ? { ...kept, orgWords: marks } : kept;
}

/**
 * The hours to fix everything the plan holds (DECISIONS.md 636): its quick wins,
 * the findings in its phases and later list, and the other issues each action
 * also covers, each once. The total adds those with hours; the ones whose hours
 * cover only part, and the ones with none, are listed beside it, so the total is
 * never read as the whole. Null when no finding in the plan has hours.
 */
/** What the plan says when the code checker's findings are left out of its total: a fixed sentence of ours (DECISIONS.md 673). */
export const PLAN_HOURS_APART = "Findings from our code checker are listed with their own hours and are not included in this total yet.";

export function planHours(plan: ReturnType<typeof buildPlan>): { low: number; high: number; findingIds: string[]; partialFindingIds: string[]; withoutHoursFindingIds: string[]; notTotalledFindingIds?: string[]; note?: string } | null {
  const seen = new Map<string, Finding>();
  for (const f of [...plan.quickWins, ...plan.phases.flatMap((p) => p.findings), ...plan.later].flatMap((f) => [f, ...(plan.alsoFor[f.id] ?? [])])) if (!seen.has(f.id)) seen.set(f.id, f);
  // The code checker's groups keep their own hours and stay out of the total for now (DECISIONS.md 673).
  const apart = [...seen.values()].filter((f) => UNSCORED_RULES.has(f.ruleId));
  const counted = [...seen.values()].filter((f) => !UNSCORED_RULES.has(f.ruleId));
  const held = counted.filter((f) => f.effortHours);
  if (held.length === 0 && apart.length === 0) return null;
  return {
    low: held.reduce((s, f) => s + f.effortHours!.low, 0),
    high: held.reduce((s, f) => s + f.effortHours!.high, 0),
    findingIds: held.map((f) => f.id),
    partialFindingIds: held.filter((f) => f.effortHours!.partial).map((f) => f.id),
    withoutHoursFindingIds: counted.filter((f) => !f.effortHours).map((f) => f.id),
    ...(apart.length ? { notTotalledFindingIds: apart.map((f) => f.id), note: PLAN_HOURS_APART } : {}),
  };
}

/**
 * The plan's critical and high actions that are a quick fix (DECISIONS.md 714),
 * in the plan's own order, each once: a reading aid that moves nothing.
 */
export function quickFixesOf(plan: ReturnType<typeof buildPlan>): string[] {
  const inOrder = [...plan.quickWins, ...plan.phases.flatMap((p) => p.findings), ...plan.later];
  const ids = inOrder.filter((f) => (f.severity === "critical" || f.severity === "high") && f.difficulty === "quick_fix").map((f) => f.id);
  return [...new Set(ids)];
}

function digestMetric(m: Metric): DigestMetric {
  const base = { id: m.id, domain: m.domain, label: m.label, definition: m.definition, unit: m.unit };
  if (m.status === "measured") {
    const average = averageBeside(m);
    return { status: "measured", ...base, value: m.value, ...(average === null ? {} : { average }), n: m.n, dateRange: m.dateRange, assumptions: [...m.assumptions], exclusions: [...m.exclusions] };
  }
  return { status: "not_measurable", ...base, reason: m.reason, ...(m.notMeasurableKind ? { notMeasurableKind: m.notMeasurableKind } : {}) };
}

/** The value model as the report has it, every total with the lines it adds up. */
function digestValue(report: BuiltReport): DigestValueModel {
  const { value, added } = report;
  // A group with no fixed label is named after its counted finding, by the title as the executive report says it, never as read.
  const teamTitle = new Map(report.teamFindings.map((f) => [f.id, f.title]));
  const labelOf = (g: (typeof value.groups)[number]): string => GROUPS[g.id]?.label ?? teamTitle.get(g.counted.findingId) ?? g.label;
  const lines = value.groups.flatMap((g) => g.lines.map((l) => ({ id: l.findingId, ruleId: l.ruleId, kind: l.kind, group: g.id, annual: l.annual, low: l.low, expected: l.expected, high: l.high, added: added.get(l.findingId) ?? 0 })));
  const totalOf = (kind: ValueKind): DigestTotal => ({ ...value.byKind[kind], lineIds: value.groups.filter((g) => g.kind === kind).map((g) => g.counted.findingId) });
  // As buildValueModel picks it: the first group whose counted line is strictly larger than any before.
  let largest: (typeof value.groups)[number] | undefined;
  for (const g of value.groups) if (g.kind === "exposure" && g.counted.expected > (largest?.counted.expected ?? 0)) largest = g;
  const byKind = { revenue_recoverable: totalOf("revenue_recoverable"), conversion_uplift: totalOf("conversion_uplift"), licence_waste: totalOf("licence_waste"), time_cost: totalOf("time_cost") };
  return {
    currency: value.currency,
    total: { ...value.total, lineIds: HEADLINE_KINDS.flatMap((k) => byKind[k as keyof typeof byKind].lineIds) },
    byKind,
    exposure: { ...value.byKind.exposure, lineIds: largest ? [largest.counted.findingId] : [] },
    groups: value.groups.map((g) => ({ id: g.id, kind: g.kind, label: labelOf(g), realisation: { ...g.realisation }, counted: g.counted.findingId, lineIds: g.lines.map((l) => l.findingId) })),
    lines,
    leftOut: value.left.map((l) => l.findingId),
    ...(value.currencyNote ? { currencyNote: value.currencyNote, ...(report.input.calibration.currencySuggested ? { currencySuggested: report.input.calibration.currencySuggested } : {}) } : {}),
  };
}

function digestAreas(report: BuiltReport, pseudonyms: Pseudonymiser): DigestArea[] {
  return (report.input.scores ?? []).map((s): DigestArea =>
    s.status === "measured"
      ? { status: "measured", domain: s.domain, label: domainLabel(s.domain), score: s.score, findingIds: [...s.findingIds] }
      : { status: "not_measurable", domain: s.domain, label: domainLabel(s.domain), reason: areaReasonShown(report, s.domain, s.reason, pseudonyms), ...(s.notMeasurableKind ? { notMeasurableKind: s.notMeasurableKind } : {}) },
  );
}

/**
 * An area's reason as a digest or a document shows it (DECISIONS.md 769): one
 * said from its checks' reasons that the name and id guard would change is the
 * sentence the area gave before, ours, never the named-people sentence, which is
 * about an issue. Any other reason as it is.
 */
export function areaReasonShown(report: Pick<BuiltReport, "input">, domain: string, reason: string, pseudonyms: Pseudonymiser): string {
  const from = areaReasonFrom(domain, report.input.findings, reason);
  return from && holdsPersonOrSecret(reason, pseudonyms) ? from.today : reason;
}

const GRADE = /^[A-E]$/;

export type DigestFor = {
  /** The built report the documents (or a pulse's result) are made from, corrections applied. */
  report: BuiltReport;
  /** The run's own map, so text naming someone is caught. Only the worker has it. */
  pseudonyms: Pseudonymiser;
  /** The inventory as the console's row holds it, for `withheldNames`. Null with none. */
  inventory: Inventory | null;
  madeAt: string;
  /** How the stage probability block is made and marked (DECISIONS.md 845, 849): the engine's own unless a test says otherwise. */
  probabilitySteps?: ProbabilitySteps;
};

/**
 * The digest of a pulse or a released check. Parsed before it's returned, so
 * one the console couldn't read is never written. A scan has none.
 */
export function buildDigest({ report, pseudonyms, inventory, madeAt, probabilitySteps = PROBABILITY_STEPS }: DigestFor): RunDigest {
  const { run } = report.input;
  if (run.product === "scan") throw new Error("A scan has no digest");
  const plan = buildPlan(report.teamFindings, report.added);
  const ids = (fs: Finding[]) => fs.map((f) => f.id);
  const overall = report.overall;
  const hoursTotal = planHours(plan);
  const quickFixes = quickFixesOf(plan);
  const paths = digestPaths(report);
  // Caught and parsed apart: a block that fails is left out, and the digest is the one without it (849).
  const probability = probabilityBefore(report, probabilitySteps);
  const attribution = digestAttribution(report);
  // Typed by the parse below, which holds every id and code to its shape.
  const raw = {
    version: DIGEST_VERSION,
    runId: run.id,
    product: run.product,
    // An automatic run's sections passed the machine checks, and no person reviewed them (DECISIONS.md 688).
    reviewed: run.product !== "pulse" && run.reviewMode === "consultant",
    asOf: run.asOf,
    madeAt,
    baselineRunId: run.baselineRunId,
    overall:
      overall.status === "measured" && Number.isInteger(overall.score) && GRADE.test(overall.grade)
        ? { status: "measured", score: overall.score, grade: overall.grade, areaDomains: overall.areas.map((a) => a.domain), ...(scoreCaveatFor(report) ? { caveat: scoreCaveatFor(report)! } : {}) }
        : { status: "not_measurable", reason: overall.status === "not_measurable" ? overall.reason : "The overall score couldn't be kept." },
    areas: digestAreas(report, pseudonyms),
    findings: report.teamFindings.map((f) => digestFinding(f, { ownCalls: run.budget.callsMade, carried: report.progress?.carried ?? {} })),
    metrics: report.metrics.map(digestMetric),
    value: digestValue(report),
    plan: {
      phases: plan.phases.map((p) => ({ key: p.key, title: p.title, from: p.from, to: p.to, findingIds: ids(p.findings) })),
      later: ids(plan.later),
      quickWins: ids(plan.quickWins),
      alsoFor: Object.fromEntries(Object.entries(plan.alsoFor).map(([id, fs]) => [id, ids(fs)])),
      ...(hoursTotal ? { hoursTotal } : {}),
      ...(quickFixes.length ? { quickFixes } : {}),
    },
    withheldNames: withheldNames(inventory, pseudonyms),
    // Once for the run, not on each check the edition left unmeasured (DECISIONS.md 710).
    ...(editionNoteFor(report) ? { editionNote: editionNoteFor(report)! } : {}),
    // Which rules the analysis ran and which the engine knew, as the run folder keeps them (DECISIONS.md 718): ids, never text.
    ...(report.input.rules ? { rulesRun: [...report.input.rules.rulesRun], rulesKnown: [...report.input.rules.rulesKnown] } : {}),
    // AI readiness as the full report's slide has it (DECISIONS.md 742); none for a report built without it.
    ...(report.readiness ? { readiness: digestReadiness(report.readiness) } : {}),
    // The path insights the engine raised, or why it says none (DECISIONS.md 758); none for a run with no path analysis.
    ...(paths ? { paths } : {}),
    // Each stage's probability against how often its deals were won (DECISIONS.md 845); none for a run that made no such comparison.
    ...(probability ? { probability } : {}),
    // What moved the score since the baseline (DECISIONS.md 865): numbers and ids; none for a run with no baseline.
    ...(attribution ? { attribution } : {}),
  };
  orgValues = orgValuesOf({ metrics: report.metrics, findings: report.input.findings, stages: report.input.calibration.stages.map((s) => s.name) });
  const guarded = guardDigest(raw, pseudonyms, "", "", digestOurs(orgValues));
  const findings = guarded.findings.map((f, i) => withValueWords(afterGuard(raw.findings[i]!, f)));
  // The score's caveat and the edition's note, ours while each reads exactly as we write it (DECISIONS.md 710).
  const said = (guarded.overall as { caveat?: string }).caveat;
  const caveat = said !== undefined && isScoreCaveat(said) ? { overall: { ...guarded.overall, orgWords: { caveat: ENGINE_WORDS } } } : {};
  const merged = { ...guarded, findings, ...fixedWords(guarded, findings), ...caveat, ...(guarded.editionNote !== undefined && isEditionNote(guarded.editionNote) ? { orgWords: { editionNote: ENGINE_WORDS } } : {}) };
  const done = { ...merged, ...moreWords(merged as unknown as RunDigest, report) } as unknown as RunDigest;
  // Typed by the parse below, as the raw digest is.
  const withReadiness = raw.readiness && done.readiness ? { ...done, readiness: readinessWords(done, raw.readiness, report) } : done;
  const withPaths = done.paths ? { ...withReadiness, paths: pathsWords(done.paths, report) } : withReadiness;
  // The block after the guard, caught and parsed apart as before it (849): one that fails goes, and nothing else moves.
  const { probability: guardedProbability, ...withoutProbability } = withPaths;
  const marked = guardedProbability ? probabilityAfter(guardedProbability, report, probabilitySteps) : null;
  return RunDigest.parse(marked ? { ...withPaths, probability: marked } : withoutProbability);
}

/**
 * The split of the score's move as the report has it (DECISIONS.md 865), parsed apart: a block that does not parse
 * is left out, never the digest. Numbers and ids only, so nothing in it is text.
 */
export function digestAttribution(report: Pick<BuiltReport, "progress">): DigestAttribution | null {
  const a = report.progress?.attribution;
  if (!a) return null;
  const parsed = DigestAttribution.safeParse(a);
  return parsed.success ? parsed.data : null;
}

/** The split's ids and codes by full path (DECISIONS.md 865): the guard and the checker skip them. */
export const ATTRIBUTION_CODE_PATHS: ReadonlySet<string> = new Set([
  "attribution.baselineRunId", "attribution.overall.withheld", "attribution.areas[].domain", "attribution.areas[].withheld", "attribution.areas[].fixedFindingIds", "attribution.areas[].newFindingIds",
]);

/** The readiness block before the guard: codes, ids and the texts as the report has them. */
function digestReadiness(r: Readiness): DigestReadiness {
  return {
    overall: r.overall,
    opening: readinessOpening(r),
    // The raw notes' sentence under the opening, the same text (DECISIONS.md 762).
    caveat: READINESS_CAVEAT,
    pillars: r.pillars.map((p) => ({
      key: p.key,
      label: p.label,
      question: p.question,
      verdict: p.verdict,
      reason: p.reason,
      findingIds: [...p.findingIds],
      metricIds: [...p.metricIds],
      ...(p.figures.length ? { figures: p.figures.map((f) => ({ ...f })) } : {}),
    })),
    fixIds: r.fixes.map((f) => f.id),
  };
}

/**
 * Readiness's texts marked (DECISIONS.md 742), each only while it reads as the
 * report made it. The opening is ours when every label put into it is the
 * table's; a label and a question are ours while each is the table's word for
 * its pillar. A reason is ours where the engine put in only numbers and its own
 * words; where it quotes a finding's title, it takes the title's marks, as the
 * digest serves that title, moved to where the title sits; where it passes a
 * metric's not measurable reason on, that metric's reason's marks. One the guard
 * replaced with the fixed sentence is ours; anything else is left unknown, for
 * the checked digest to withhold.
 */
function readinessWords(d: RunDigest, before: DigestReadiness, report: BuiltReport): DigestReadiness {
  const r = report.readiness;
  const after = d.readiness!;
  const guardedTo = (was: string, now: string): SentenceOrgWords | undefined | null => (was === now ? null : now === NAMED_PEOPLE_SENTENCE ? ENGINE_WORDS : undefined);
  const findings = new Map(d.findings.map((f) => [f.id, f]));
  const metrics = new Map(d.metrics.map((m) => [m.id, m]));
  const asMade = new Map(report.teamFindings.map((f) => [f.id, f.title]));
  const ownLabels = r.pillars.every((p) => Object.hasOwn(PILLARS, p.key) && p.label === PILLARS[p.key].label);
  const opening = guardedTo(before.opening, after.opening) ?? (after.opening === readinessOpening(r) && ownLabels ? ENGINE_WORDS : undefined);
  const pillars = after.pillars.map((p, i) => {
    const made = r.pillars[i];
    const table = Object.hasOwn(PILLARS, p.key) ? PILLARS[p.key] : undefined;
    const label = guardedTo(before.pillars[i]!.label, p.label) ?? (table && p.label === table.label ? ENGINE_WORDS : undefined);
    const question = guardedTo(before.pillars[i]!.question, p.question) ?? (table && p.question === table.question ? ENGINE_WORDS : undefined);
    const { figures: _figures, ...bare } = p;
    // A quoted title the digest doesn't serve as made, because the guard replaced or changed it, is never served
    // here either, in any product's digest: the reason has its first letter lower-cased, which can hide a name the
    // guard finds only with its capital ("Mark approvals..." quoted as "mark approvals..."). The fixed sentence instead.
    const quotedAway = made?.quoted !== undefined && findings.get(made.quoted.findingId)?.title !== asMade.get(made.quoted.findingId);
    if (quotedAway) return { ...bare, reason: NAMED_PEOPLE_SENTENCE, orgWords: { ...(label ? { label } : {}), ...(question ? { question } : {}), reason: ENGINE_WORDS } };
    const guarded = guardedTo(before.pillars[i]!.reason, p.reason);
    const reason = guarded !== null ? guarded : made && made.key === p.key && made.reason === p.reason ? reasonWords(made, findings, metrics) : undefined;
    const words = { ...(label ? { label } : {}), ...(question ? { question } : {}), ...(reason ? { reason } : {}) };
    // The fixed sentence holds no number, so no figures go with it.
    const kept = p.reason === NAMED_PEOPLE_SENTENCE ? bare : p;
    return Object.keys(words).length ? { ...kept, orgWords: words } : kept;
  });
  // The caveat is ours where the engine's source writes it whole (DECISIONS.md 739, 762), or the fixed sentence the guard put in.
  const caveatGuarded = after.caveat === undefined ? null : guardedTo(before.caveat ?? "", after.caveat);
  const caveat = after.caveat === undefined ? undefined : caveatGuarded !== null ? caveatGuarded : engineWords(after.caveat);
  const words = { ...(opening ? { opening } : {}), ...(caveat ? { caveat } : {}) };
  return { ...after, pillars, ...(Object.keys(words).length ? { orgWords: words } : {}) };
}

/** A reason's marks, from where its words came (Pillar.quoted and passedOn), or unknown. */
function reasonWords(p: Readiness["pillars"][number], findings: Map<string, DigestFinding>, metrics: Map<string, DigestMetric>): SentenceOrgWords | undefined {
  if (p.passedOn !== undefined) {
    const m = metrics.get(p.passedOn);
    return m?.status === "not_measurable" && m.reason === p.reason ? m.orgWords?.reason : undefined;
  }
  if (p.quoted === undefined) return ENGINE_WORDS;
  const served = findings.get(p.quoted.findingId);
  const marks = served?.orgWords?.title;
  if (!served || !marks) return undefined;
  // The title as the digest serves it is the one quoted, whole, or with only its first letter lower-cased (inSentence): the same length, so its spans stay where they were.
  const { at } = p.quoted;
  const quoted = p.reason.slice(at, at + served.title.length);
  const lower = `${served.title.charAt(0).toLowerCase()}${served.title.slice(1)}`;
  if (served.title.length === 0 || (quoted !== served.title && quoted !== lower) || lower.length !== served.title.length || p.reason.length !== at + served.title.length + 1 || !p.reason.endsWith(".")) return undefined;
  return { orgWordsMarked: true, orgWords: marks.orgWords.map((s) => ({ start: s.start + at, end: s.end + at })) };
}

const ENGINE_WORDS: SentenceOrgWords = { orgWordsMarked: true, orgWords: [] };

/** Ours where the engine's source writes the whole text and the run read no org value equal to it (DECISIONS.md 693); else unknown. */
let orgValues: ReadonlySet<string> = new Set();
const engineWords = (text: string): SentenceOrgWords | undefined => (engineOwn(text, orgValues) ? ENGINE_WORDS : undefined);

/**
 * A step's note on the deals read, with its count (DECISIONS.md 920): ours while
 * it is one whole, as engineOwn holds a text: not one said made here, whose own
 * marks stand, and no value the org chose; else unknown.
 */
const stepNoteWords = (text: string): SentenceOrgWords | undefined => (isStepNote(text) && !saidMade(text) && !orgValues.has(text) ? ENGINE_WORDS : undefined);

/** A sized value's unit and period marked (DECISIONS.md 693): the unit a currency code the org set, whole, or ours; the period the engine's. */
function withValueWords(f: DigestFinding): DigestFinding {
  const v = f.value;
  if (v.kind === "not_sized") return f;
  const unit = /^[A-Z]{3}$/.test(v.unit) ? { orgWordsMarked: true as const, orgWords: [{ start: 0, end: 3 }] } : v.unit === "hours" ? ENGINE_WORDS : undefined;
  const period = engineWords(v.period);
  if (!unit && !period) return f;
  return { ...f, orgWords: { ...f.orgWords, ...(unit ? { valueUnit: unit } : {}), ...(period ? { valuePeriod: period } : {}) } };
}

/**
 * The texts the digest serves beyond a finding's, marked (DECISIONS.md 693):
 * each metric's from the marks its run made (an automatic run's), while its text
 * still reads as marked, or ours where the engine wrote it; an area's and the
 * overall score's reason and the plan's hours note where the engine wrote them.
 * Anything else is left unknown, for the checked digest to withhold or hold.
 */
function moreWords(d: Pick<RunDigest, "metrics" | "areas" | "overall" | "plan">, report: BuiltReport): Pick<RunDigest, "metrics" | "areas" | "overall" | "plan"> {
  const stored = new Map(report.metrics.map((m) => [m.id, m]));
  const metrics = d.metrics.map((m): DigestMetric => {
    const held = stored.get(m.id)?.orgWords;
    // Marks the run made stand, unknown included: the engine's own texts are read only for a metric with none (a consultant-led run's).
    // A step's note goes on a measured metric's assumptions alone (evaluate.ts, where the builder's notes are added), so only there is it read as one.
    const mark = (text: string, kept: { spans: OrgSpan[]; textSha256: string } | null | undefined, note = false): SentenceOrgWords | undefined => {
      const spans = kept ? spansIfCurrent(text, kept) : null;
      if (spans) return { orgWordsMarked: true, orgWords: spans };
      return held ? undefined : (engineWords(text) ?? (note ? stepNoteWords(text) : undefined));
    };
    const label = mark(m.label, held?.label);
    const definition = mark(m.definition, held?.definition);
    const list = (texts: string[], marks: Array<{ spans: OrgSpan[]; textSha256: string } | null> | undefined, note = false) => texts.map((t, i) => mark(t, marks?.[i], note) ?? null);
    const words = m.status === "measured"
      ? { ...(label ? { label } : {}), ...(definition ? { definition } : {}), assumptions: list(m.assumptions, held?.assumptions, true), exclusions: list(m.exclusions, held?.exclusions) }
      : { ...(label ? { label } : {}), ...(definition ? { definition } : {}), ...(mark(m.reason, held?.reason) ? { reason: mark(m.reason, held?.reason)! } : {}) };
    return { ...m, orgWords: words };
  });
  const areas = d.areas.map((a) => {
    if (a.status !== "not_measurable") return a;
    const reason = engineWords(a.reason) ?? checksWords(a, report);
    return reason ? { ...a, orgWords: { ...a.orgWords, reason } } : a;
  });
  const overallReason = d.overall.status === "not_measurable" ? engineWords(d.overall.reason) : undefined;
  const overall = d.overall.status === "not_measurable" && overallReason ? { ...d.overall, orgWords: { reason: overallReason } } : d.overall;
  const note = d.plan.hoursTotal?.note;
  const noteWords = note ? engineWords(note) : undefined;
  const plan = d.plan.hoursTotal && noteWords ? { ...d.plan, hoursTotal: { ...d.plan.hoursTotal, orgWords: { note: noteWords } } } : d.plan;
  return { metrics, areas, overall, plan };
}

/**
 * An area's reason said from its own checks' reasons (DECISIONS.md 769), marked
 * part by part: our words with no marks, and each check's reason with the marks
 * the run made for it, moved to where it sits. Only while the area reads exactly
 * as the score made it from the run's findings, and every check's part still
 * reads as marked; anything else is unknown, for the checked digest to withhold.
 */
function checksWords(a: Extract<DigestArea, { status: "not_measurable" }>, report: BuiltReport): SentenceOrgWords | undefined {
  const score = (report.input.scores ?? []).find((s) => s.domain === a.domain);
  if (score?.status !== "not_measurable" || score.reason !== a.reason) return undefined;
  const byId = new Map(report.input.findings.map((f) => [f.id, f]));
  for (const today of AREA_REASON_TODAY) {
    const parts = areaReasonParts(a.domain, report.input.findings, today);
    if (!parts || parts.map((p) => p.text).join(" ") !== a.reason) continue;
    const spans: OrgSpan[] = [];
    let at = 0;
    for (const part of parts) {
      // Every check's marks for the same sentence together: a span any of them marks as the org's is the org's here.
      const marked = part.findingIds.map((id) => byId.get(id)).map((f) => (f ? spansIfCurrent(part.text, f.orgWords?.notMeasurableReason) : null)).filter((x): x is OrgSpan[] => x !== null);
      const own = part.findingIds.length === 0 ? [] : marked.length ? unionOf(marked.flat()) : null;
      if (!own) return undefined;
      spans.push(...own.map((s) => ({ start: s.start + at, end: s.end + at })));
      at += part.text.length + 1;
    }
    return { orgWordsMarked: true, orgWords: spans };
  }
  return undefined;
}

/** Spans together, sorted, with those that touch or overlap joined: sorted and apart, as a marking must be. */
function unionOf(spans: OrgSpan[]): OrgSpan[] {
  const out: OrgSpan[] = [];
  for (const s of [...spans].sort((a, b) => a.start - b.start || a.end - b.end)) {
    const last = out.at(-1);
    if (last && s.start <= last.end) last.end = Math.max(last.end, s.end);
    else out.push({ ...s });
  }
  return out;
}

/**
 * The labels and titles the engine takes from its own tables (DECISIONS.md 663),
 * marked as its words only while each, as the digest holds it, is still the
 * table's word for its key. A value group named after its counted finding takes
 * that finding's title marks while the two read the same. Anything else is unknown.
 */
export function fixedWords<P extends { phases: Array<{ key: string; title: string }> }>(d: { areas: DigestArea[]; plan: P; value: DigestValueModel }, findings: DigestFinding[]) {
  const titleOf = (key: string): string | undefined => Object.entries(PHASE_TITLES).find(([k]) => k === key)?.[1];
  const byId = new Map(findings.map((f) => [f.id, f]));
  const groupMarks = (g: DigestValueModel["groups"][number]): SentenceOrgWords | undefined => {
    if (Object.hasOwn(GROUPS, g.id) && g.label === GROUPS[g.id]!.label) return ENGINE_WORDS;
    const counted = byId.get(g.counted);
    return counted && counted.title === g.label ? counted.orgWords?.title : undefined;
  };
  return {
    areas: d.areas.map((a) => (Object.hasOwn(DOMAIN_LABELS, a.domain) && a.label === DOMAIN_LABELS[a.domain] ? { ...a, orgWords: { label: ENGINE_WORDS } } : a)),
    plan: { ...d.plan, phases: d.plan.phases.map((p) => (titleOf(p.key) === p.title ? { ...p, orgWords: { title: ENGINE_WORDS } } : p)) },
    value: {
      ...d.value,
      // The line for amounts with no named currency, ours while it reads as we write it; the locale's suggestion, the org's word, whole (DECISIONS.md 700).
      ...(d.value.currencyNote === CURRENCY_NOT_NAMED
        ? { orgWords: { currencyNote: ENGINE_WORDS, ...(d.value.currencySuggested ? { currencySuggested: { orgWordsMarked: true as const, orgWords: [{ start: 0, end: d.value.currencySuggested.length }] } } : {}) } }
        : {}),
      groups: d.value.groups.map((g) => {
        const label = groupMarks(g);
        return label ? { ...g, orgWords: { label } } : g;
      }),
    },
  };
}

/**
 * The keys whose values are an id, a code from a fixed list, a timestamp, a
 * hash or a currency code, each held to its shape by the schema, so no text
 * can sit there. Everything else is text, and goes through the guard. A key
 * added later is text until it's listed here, so it can't be missed.
 */
export const STRUCTURAL_KEYS: ReadonlySet<string> = new Set([
  "version", "runId", "product", "reviewed", "asOf", "madeAt", "baselineRunId", "status", "domain", "areaDomains", "findingIds", "id", "ruleId",
  "severity", "confidence", "recommendationType", "kind", "effortSize", "notMeasurableKind", "timeBand", "fixComplexity", "difficulty", "from", "to", "currency", "group", "counted",
  "lineIds", "leftOut", "later", "quickWins", "quickFixes", "key", "grade", "withheldNames", "partialFindingIds", "withoutHoursFindingIds", "notTotalledFindingIds", "textSha256",
  "rulesRun", "rulesKnown",
]);
/**
 * Readiness's codes and ids by full path (DECISIONS.md 742), never by a key's
 * name, so a text field added later under a name such as "verdict" or "stat"
 * still goes through the guard. The checked digest's STRUCTURAL_PATHS holds them too.
 */
export const READINESS_CODE_PATHS: ReadonlySet<string> = new Set([
  "readiness.overall", "readiness.pillars[].key", "readiness.pillars[].verdict", "readiness.pillars[].findingIds", "readiness.pillars[].metricIds",
  "readiness.pillars[].figures[].metricId", "readiness.pillars[].figures[].stat", "readiness.fixIds",
]);
/** Keyed by finding id, each holding finding ids: ids all the way down. */
export const ID_MAPS: ReadonlySet<string> = new Set(["alsoFor"]);

/** Whether a text, at its path in the digest and beside its owner's fields, is wholly a constant of ours. */
export type OursAsWritten = (path: string, text: string, owner: Readonly<Record<string, unknown>> | undefined) => boolean;

/**
 * A text that is exactly a constant of ours for its slot (DECISIONS.md 822): it
 * holds nothing from the org, so it can name nobody, and the guard is not put
 * over it. Each is known by equality, never by a part: an area's label with its
 * domain's in DOMAIN_LABELS, a phase's title with its key's in PHASE_TITLES, a
 * value group's label with its id's in GROUPS, the score's caveat by
 * isScoreCaveat (our words and our area labels only) and the edition note by
 * isEditionNote; and any other text the engine's source writes whole, with no
 * slot in it and equal to no value the org chose (engineOwn, the generated
 * engine-texts.ts), which covers a metric's label, definition, assumptions and
 * exclusions. A sentence with a slot in it is guarded as before.
 */
export function digestOurs(orgValues: ReadonlySet<string>): OursAsWritten {
  return (path, text, owner) => {
    const at = (field: string): string | undefined => (typeof owner?.[field] === "string" ? (owner[field] as string) : undefined);
    const domain = at("domain");
    const key = at("key");
    const id = at("id");
    if (path === "areas[].label" && domain !== undefined && Object.hasOwn(DOMAIN_LABELS, domain) && DOMAIN_LABELS[domain] === text) return true;
    if (path === "plan.phases[].title" && key !== undefined && Object.hasOwn(PHASE_TITLES, key) && PHASE_TITLES[key as keyof typeof PHASE_TITLES] === text) return true;
    if (path === "value.groups[].label" && id !== undefined && Object.hasOwn(GROUPS, id) && GROUPS[id]!.label === text) return true;
    if (path === "overall.caveat" && isScoreCaveat(text)) return true;
    if (path === "editionNote" && isEditionNote(text)) return true;
    return engineOwn(text, orgValues);
  };
}

/**
 * Every string in the digest outside STRUCTURAL_KEYS, through digestText: the
 * one route text takes into a digest. `ours` names the texts that are wholly
 * constants of ours (digestOurs), served as written; by default there are none.
 */
export function guardDigest<T>(value: T, pseudonyms: Pseudonymiser, key = "", path = "", ours: OursAsWritten = () => false, owner?: Readonly<Record<string, unknown>>): T {
  if (STRUCTURAL_KEYS.has(key) || ID_MAPS.has(key) || READINESS_CODE_PATHS.has(path) || PATHS_CODE_PATHS.has(path) || PROBABILITY_CODE_PATHS.has(path) || ATTRIBUTION_CODE_PATHS.has(path)) return value;
  if (typeof value === "string") return (ours(path, value, owner) ? value : digestText(value, pseudonyms)) as T;
  if (Array.isArray(value)) return value.map((v) => guardDigest(v, pseudonyms, key, `${path}[]`, ours, owner)) as T;
  if (value && typeof value === "object") {
    const self = value as Record<string, unknown>;
    return Object.fromEntries(Object.entries(self).map(([k, v]) => [k, guardDigest(v, pseudonyms, k, path ? `${path}.${k}` : k, ours, self)])) as T;
  }
  return value;
}
