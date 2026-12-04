import { attributionAreaLines, attributionNote, attributionOf } from "../progress/attribution.ts";
import { changedKinds, compareWithBaseline, firstKinds, limitsReadAt, NOT_CHECKED_HEADING, progressDays, progressFigures, progressPoints, progressTitles, storageSentences, stricterHeading, unscoredMovesOf, worthFigures, checksChangedOf, checksChangedSentence, type Progress } from "../progress/compare.ts";
import { passedOnMerit } from "../domains/scoring.ts";
import { readFromNameNote } from "../connect/stage-outcomes.ts";
import { factsText, type FactsSummary } from "../facts/summary.ts";
import { currencyStanding } from "../engine/currency.ts";
import { addedByFinding, buildValueModel, valueCurrency, MONEY_FACTS, worthOf, HEADLINE_KINDS, KIND_LABELS, TEAM_TIME_GROUP, UK_HOURLY_BENCHMARK, WORKING_WEEKS, type TeamTime, type ValueModel } from "../value/model.ts";
import { AREA_WEIGHTS, CRITICAL_CAP, GRADES, INSIGHT_METRICS, INSIGHT_RULES, overallScore, PATH_INSIGHTS_RULE, type OverallScore } from "../domains/scoring.ts";
import { PROBABILITY_RULE } from "../domains/historic-pipeline/probability/index.ts";
import { comparisonId, comparisonNotes, compareRun, OWN_RANGE_MIN, type BenchmarkInput, type Comparison } from "../benchmark/compare.ts";
import { quarterOf } from "../benchmark/export.ts";
import { buildInvestment, investmentText, INVESTMENT_METRIC_IDS, type Investment } from "../money/investment.ts";
import { ADOPTION_METRIC_IDS } from "../domains/adoption/index.ts";
import { SERVICE_OPERATIONS_METRIC_IDS } from "../domains/service/index.ts";
import { PROCESS_METRIC_IDS } from "../domains/historic-pipeline/process.ts";
import { causesOf, DRIVER_GAP, WIN_DRIVERS, type Cause } from "../domains/historic-pipeline/drivers.ts";
import { AI_METRIC_IDS } from "../domains/configuration/ai.ts";
import { readinessOf, VERDICT_WORDS, type Readiness } from "./readiness.ts";
import { DOCUMENTED_METRIC_IDS } from "../domains/configuration/documented.ts";
import { buildDataset, checkNumbers, scopeDataset, SOURCE, toNumberCheckResult, type FigureSet, type StructuralFigure } from "../numbercheck/index.ts";
import { AMOUNT_MARK, closedAgainstFirst, compactMoney, longDate, money, monthYear, probingAmounts } from "../render/format.ts";
import { BENCHMARK_MIN_GROUP, calibrationConfirmation, type Calibration, type Finding, type ManualStep, type Metric, type NumberOverride, type ReportSection, type Run, type Score, type SectionVersion } from "../schemas/index.ts";
import { checkedByCode, ReportSection as ReportSectionSchema, SectionVersion as SectionVersionSchema } from "../schemas/index.ts";
import type { SectionBrief } from "./draft.ts";
import type { Intake } from "./intake.ts";
import { applyOverrides, type OverrideRefusal } from "./overrides.ts";
import { assumptionsSource, findingSource, metricSource, planSource, statedProblemsSource, type PromptSource } from "./prompt.ts";
import { areasOf, buildPlan, bySeverity, domainLabel, domainsInOrder, isSetupReview, isThinData, issuesOf, rankBy, scorecard, teamLevelFinding, topIssues, verdictOf, type Added, type Plan } from "./select.ts";
import { chapterFigures } from "../render/chapter.ts";
import { printableName } from "../render/page-dataset.ts";
import { tokenSource, type Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { restOf } from "../render/money.ts";
import { byKind, hasKinds, kindCounts } from "./unmeasured.ts";
import { MIN_RESPONSES, SURVEY, SURVEY_METRIC_IDS, surveyHours, surveyMetrics } from "../survey/summary.ts";
import type { Survey } from "../survey/questions.ts";
import { buildSurveyView, surveyViewFigures, type SurveyView } from "../survey/view.ts";
import { CONCERN_AT, REKEYING_AT } from "../survey/pairings.ts";
import type { Interview } from "../interviews/questions.ts";
import { buildInterviewView, interviewDatasetText, interviewSource, interviewSources, interviewViewFigures, INTERVIEWS_SOURCE, READING_LABELS, SHARE_WITHIN_POINTS as SHARE_POINTS, COUNT_WITHIN_SHARE, executiveThemes, type InterviewView } from "../interviews/readings.ts";
import type { RulesRun } from "../engine/rules-run.ts";

// The three outputs, built from one findings dataset. Each section gets a first
// version written by the engine, so a report always exists even if Claude never
// runs. Sections start as drafts: only a person can approve one (rule 10).

export type ReportInput = {
  run: Run;
  calibration: Calibration;
  findings: Finding[];
  metrics: Metric[];
  manualSteps: ManualStep[];
  scores?: Score[];
  overrides?: NumberOverride[];
  intake?: Intake | null;
  /** A re-check's first health check, which the report compares against. */
  baseline?: ReportInput | null;
  /** The consultant the documents' cover names. Only the documents job sets it, and it never calls Claude. */
  preparedBy?: string | null;
  /** The team survey's anonymous answers, as the console stores them (DECISIONS.md 140). */
  survey?: Survey | null;
  /** The stakeholder interviews a consultant recorded, by role (DECISIONS.md 179). */
  interviews?: Interview[] | null;
  /** Our own customers' benchmark rows. Without them, only published research is compared. */
  benchmark?: BenchmarkInput | null;
  /** What the run's facts step found about how the org is built (DECISIONS.md 290). */
  facts?: FactsSummary | null;
  /** How many records each issue's action list holds, by finding id. Counts only: the names stay in the run folder. */
  recordCounts?: Record<string, { rows: number; total: number }>;
  /** The passes whose deals are on the action list workbook's "For review" sheet (DECISIONS.md 780), by finding id. Absent: none. */
  forReview?: string[];
  /** What each stage the calibration doesn't name was taken to mean, from Salesforce's flags (DECISIONS.md 600). The calibration's own stages aren't here. */
  stageMeanings?: Record<string, "open" | "won" | "lost"> | null;
  /** The rules the run's analysis ran and those its engine knew (DECISIONS.md 718), for the digest, and a baseline's run list for the comparison (779). Null for a run analysed before they were kept. */
  rules?: RulesRun | null;
  /**
   * When the run's kept /limits reading was taken (DECISIONS.md 726), from its folder: a resumed
   * run's limits step finishes in a later sitting than the reading it uses. Absent: the step's finish.
   */
  limitsReadAt?: string | null;
  /**
   * By rule, the version of the issue each of this run's passes stood apart from, from its folder's
   * RULE_CHANGES_FILE (DECISIONS.md 732): read when the run is a later one's baseline. Absent: none known.
   */
  carried?: Readonly<Record<string, number>> | null;
  now?: Date;
};

export type ReportOutputKey = "raw_notes" | "executive_summary" | "full_health_check";

export type BuiltOutput = { output: ReportOutputKey; sections: ReportSection[]; versions: SectionVersion[] };

export type BuiltReport = {
  /** The run's data less the insights, as the documents read it. */
  input: ReportInput;
  dataset: FigureSet;
  /**
   * Findings at team level, overrides applied: what ranks, picks and counts them, the section prose, everything sent
   * to Claude, the digest and what is stored by us read these, so a person is "one person" or a role in all of them.
   */
  teamFindings: Finding[];
  /**
   * The same findings as stored, in the same order and with the same overrides: what a customer's document prints as
   * a finding's own words, its tokens put back as names at render (DECISIONS.md 830). Never ranked, picked or counted
   * by their words: a document picks from teamFindings and prints the one with the same id (`namedOf`).
   */
  namedFindings: Finding[];
  /** Metrics with overrides applied. */
  metrics: Metric[];
  /** Each corrected figure that couldn't be carried into its finding's wording, which then stays as read. Any at all holds the documents (DECISIONS.md 511, 512). */
  refused: OverrideRefusal[];
  /**
   * How many of a re-check's earlier health check's corrected figures couldn't
   * be carried, so the comparison shows them as read (DECISIONS.md 522, item 3).
   * Never a hold: the earlier documents went out long ago. Zero without a baseline.
   */
  baselineRefused: number;
  /** The Barometer score: one figure for the org, from the area scores. */
  overall: OverallScore;
  /** What the issues are worth over the next 12 months (roadmap 1.4). */
  value: ValueModel;
  /** What each issue adds to that total, after the overlap rules: what issues are ranked on (DECISIONS.md 362). */
  added: Added;
  /** For a re-check: what changed since the first health check. Null otherwise. */
  progress: Progress | null;
  /** Where the headline figures sit against published research and our own customers. */
  comparisons: Comparison[];
  /** What the customer pays a year, by precedence, with list price for context. */
  investment: Investment;
  outputs: Record<ReportOutputKey, BuiltOutput>;
  /** What Claude would be asked for, by section id. Sections with no entry stay engine text. */
  briefs: Map<string, SectionBrief>;
  /** The dataset sources each section's number check reads, by section id. A brief's sources are always among them. */
  scopes: Map<string, string[]>;
  /** What the team survey says, and against what we found. Null when the run has no survey. */
  survey: SurveyView | null;
  /** What people told us in interviews, set against the data. Null when none were recorded. */
  interviews: InterviewView | null;
  /**
   * What separates wins from losses, linked to the issues about the same thing
   * (roadmap 3.3). Kept beside the findings rather than written into them, so a
   * rule's output stays as the rule made it.
   */
  causes: Cause[];
  /** Could this org put an AI agent to work safely (DECISIONS.md 236 to 243). Decided by code from the findings and the AI metrics. */
  readiness: Readiness;
  /**
   * The path insights' findings as the run keeps them (DECISIONS.md 703, 758), for the
   * digest's `paths` block alone: no document, section, dataset, score or plan reads them.
   */
  pathInsights?: Finding[];
  /**
   * The stage probability comparison's finding as the run keeps it (DECISIONS.md 706, 845),
   * for the digest's `probability` block alone: no document, section, dataset, score or plan reads it.
   */
  probabilityInsights?: Finding[];
};

export const TOP_ISSUE_COUNT = 5;

// Figures the structure itself needs. These are report shape, not findings, and
// they're never in a scope Claude's text is checked against.
const STRUCTURE: StructuralFigure[] = [
  ...[1, 30, 31, 60, 61, 90].map((value): StructuralFigure => ({ kind: "number", value })),
  { kind: "duration", value: 90, unit: "day" },
  { kind: "number", value: TOP_ISSUE_COUNT },
];

type Spec = {
  key: string;
  title: string;
  body: string;
  findingIds?: string[];
  metricIds?: string[];
  manualStepIds?: string[];
  /** Other dataset sources this section's text may quote. */
  sources?: string[];
  needsInput?: boolean;
  brief?: { purpose: string; sources: PromptSource[]; maxWords: number; fillsPlaceholder?: boolean; rolesOnly?: boolean };
};

/**
 * The most words Claude may write for each section it drafts (DECISIONS.md
 * 440). Each is set by the room its page gives it, not by taste: the most words
 * of a long-worded draft that fit, in the tightest of the samples and at every
 * density of the deck, with a tenth kept back and rounded down to a five. The
 * carry-over test in src/render/__tests__ holds each to its page.
 *
 *   section             room  where it's printed
 *   verdict              41   executive verdict page, above the figures and the top five
 *   pipeline             84   executive pipeline page, above its figures
 *   top_issues           88   introduction to the executive top issues
 *   plan_90_day          25   introduction to the executive plan; longer costs the quick wins an action
 *   overview            184   the full report's overview slide
 *   domain              100   "Each area at a glance" at the densest step; its divider slide holds 150
 *   pipeline_deep_dive  100   the same list; its divider slide holds 145
 *   interviews          184   "What your people told us", above its figures
 *   stated_vs_actual    250   "What you told us, against what we found"
 *   ai_readiness         36   the readiness slide, above the pillars and the fixes
 *   roadmap              30   "The first 90 days", above the phases and the quick wins
 *   appendix            150   the appendix's divider slide
 */
export const WORD_TARGETS = {
  verdict: 35,
  pipeline: 75,
  top_issues: 75,
  plan_90_day: 20,
  overview: 165,
  domain: 90,
  pipeline_deep_dive: 90,
  interviews: 165,
  stated_vs_actual: 225,
  ai_readiness: 30,
  roadmap: 25,
  appendix: 135,
} as const;

const SUMMARY_SOURCES = [SOURCE.run, SOURCE.summary, SOURCE.structure];
const INTAKE = "intake";
const CALIBRATION = "calibration";
const OVERRIDES = "overrides";
const COVER = "cover";
/** The sources read only from words, ours or the customer's: never a computed value, so the strict check never reads them (DECISIONS.md 768). */
export const PROSE_SOURCES: readonly string[] = [INTAKE, CALIBRATION, OVERRIDES, COVER];
export const PLAN = "plan";
export const OVERALL = "score:overall";
export const VALUE_TOTAL = "value:total";
export const PROGRESS = "progress";
export const SURVEY_SOURCE = "survey";

/** The survey's hours lost for every active user, for the value model. Null without both. */
function teamTimeOf(metrics: Metric[]): TeamTime | null {
  const lost = metrics.find((m) => m.id === SURVEY.lost);
  if (lost?.status !== "measured") return null;
  const active = metrics.find((m) => m.id === "adoption.monthly_active_users");
  if (active?.status === "measured" && active.value > 0) return { hoursPerWeek: lost.value, users: active.value, usersFrom: "people who logged in last month" };
  return null;
}
const CHAPTER = "chapter";
export const valueSource = (group: string): string => `value:${group}`;
/** The investment section's own figures: what the customer told us they spend. */
export const INVESTMENT_SOURCE = "investment";
const COMPARISONS = "comparisons";
// Metrics with a raw notes section of their own, kept out of the pipeline metrics.
const OWN_SECTION = new Set([...INVESTMENT_METRIC_IDS, ...ADOPTION_METRIC_IDS, ...PROCESS_METRIC_IDS, WIN_DRIVERS, ...DOCUMENTED_METRIC_IDS, ...SURVEY_METRIC_IDS, ...SERVICE_OPERATIONS_METRIC_IDS, ...AI_METRIC_IDS]);

/** Every finding readiness leans on: each pillar's, and the fixes. */
const readinessFindings = (r: Readiness): string[] => [...new Set([...r.pillars.flatMap((p) => p.findingIds), ...r.fixes.map((f) => f.id)])];

/** The verdict in a sentence, or the pillars' spread when there's no single one. No figures. */
export function readinessOpening(r: Readiness): string {
  const behind = r.pillars.filter((p) => p.verdict === "not_yet").map((p) => p.label.toLowerCase());
  const list = (items: string[]): string => (items.length === 1 ? items[0]! : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);
  const need = behind.length === 1 ? "needs" : "need";
  if (r.overall === "not_yet") return `Not yet: ${list(behind)} ${need} work before an AI agent goes live in this org.`;
  if (r.overall === "ready") return "Largely ready: the foundations an AI agent needs are in place in this org.";
  if (r.pillars.every((p) => p.verdict === "not_measurable")) return "We couldn't measure enough of this org to say whether an AI agent could work in it safely.";
  return `Some of the way there${behind.length ? `: ${list(behind)} ${need} work first` : ""}. Each pillar below says where this org stands, and why.`;
}

/**
 * What the pillars' verdicts are and aren't, said under the opening wherever the
 * readiness reading is (DECISIONS.md 762): the raw notes print it, and the digest
 * serves it as `readiness.caveat`, this one text, so the two can't drift apart. No figures.
 */
export const READINESS_CAVEAT =
  "Each pillar's verdict is decided by code from the checks and figures named with it: ready, nearly, not yet, or not measurable. There's no money figure here, because what an AI agent would be worth to this business can't be measured from Salesforce.";

function readinessText(r: Readiness, findings: Finding[]): string {
  const title = (id: string): string => findings.find((f) => f.id === id)?.title ?? id;
  return lines(
    readinessOpening(r),
    READINESS_CAVEAT,
    ...r.pillars.map((p) => `${p.label}. ${p.question} ${VERDICT_WORDS[p.verdict]}. ${p.reason}${p.findingIds.length ? ` Behind it: ${p.findingIds.map(title).join("; ")}.` : ""}`),
    r.fixes.length ? `What to fix before an agent goes live, in order: ${r.fixes.map((f) => f.title).join("; ")}.` : "We found nothing to fix first.",
  );
}

const lines = (...parts: Array<string | null | undefined | false>): string => parts.filter(Boolean).join("\n\n");
const plural = (n: number, one: string, many = `${one}s`): string => `${n} ${n === 1 ? one : many}`;

/** "1 high, none critical": a count of nothing is said in words. */
function severityCounts({ critical, high }: { critical: number; high: number }): string {
  if (critical === 0 && high === 0) return "none of them critical or high";
  if (critical === 0) return `${high} high, none critical`;
  if (high === 0) return `${critical} critical, none high`;
  return `${critical} critical and ${high} high`;
}

/** The currency as the drafts' source says it (DECISIONS.md 700): one not known by name is never named. */
function currencyLine(c: Calibration): string {
  const standing = currencyStanding(c);
  return standing === "org" || standing === "unread" ? "Amounts are in the org's own currency, which we don't know by name: write amounts as plain numbers with no symbol or code." : `Values are in ${c.currency}.`;
}

function calibrationText(run: Run, c: Calibration, facts: string[] = []): string {
  return [
    `Analysis window: ${run.analysisWindow.from} to ${run.analysisWindow.to}.`,
    `${calibrationConfirmation(c)}.`,
    `Record types in scope: ${c.scope.recordTypes === "all" ? "all" : c.scope.recordTypes.join(", ")}.`,
    `Stage meanings: ${c.stages.map((s) => `${s.name} (${s.category}${readFromNameNote(c, s)})`).join(", ")}.`,
    `A user counts as dormant after ${c.dormantDays} days without logging in.`,
    `A figure needs at least ${c.minSample} deals behind it.`,
    currencyLine(c),
    ...facts,
  ].join("\n");
}

/** The facts step's sentences, naming each affected check by its finding's title as corrected (DECISIONS.md 489). */
function factsLines(input: ReportInput, findings: Finding[]): string[] {
  return input.facts ? factsText(input.facts, (ruleId) => findings.find((f) => f.ruleId === ruleId)?.title) : [];
}

function overrideText(overrides: NumberOverride[]): string {
  return overrides.map((o) => `${o.target.type} ${o.target.id}, ${o.target.field}: changed from ${o.previousValue} to ${o.newValue} by ${o.overriddenBy} on ${o.overriddenAt.slice(0, 10)}. Reason: ${o.reason}`).join("\n");
}

function intakeText(intake: Intake): string {
  return lines(intake.summary, ...intake.statedProblems.map((p) => `${p.statement}${p.assessment ? ` ${p.assessment}` : ""}`));
}

/** The score's working, figure by figure, for the raw notes. */
function overallText(overall: OverallScore): string {
  if (overall.status === "not_measurable") return `We couldn't give the org one score. ${overall.reason}`;
  return lines(
    `Your Barometer score is ${overall.score} out of 100: grade ${overall.grade}, ${overall.word.toLowerCase()}.`,
    `It's the average of the area scores, each weighted by how directly the area affects revenue:\n${overall.areas.map((a) => `${domainLabel(a.domain)}: ${a.score}, weighted ${a.weight}`).join("\n")}`,
    "Areas we couldn't score are left out, rather than counted as zero.",
    overall.capped ? `A critical issue holds the score at ${CRITICAL_CAP}, however well the rest does. Without it, the score would be ${overall.uncapped}.` : null,
    `Grades: ${GRADES.map((g, i) => (i === GRADES.length - 1 ? `${g.grade} below ${GRADES[i - 1]!.min}` : `${g.grade} from ${g.min}`)).join(", ")}.`,
  );
}

/** Every figure the score's working quotes, under one source. */
function overallFigures(overall: OverallScore): FigureSet["figures"] {
  const number = (value: number) => ({ source: OVERALL, kind: "number" as const, value });
  const fixed = [100, CRITICAL_CAP, ...GRADES.map((g) => g.min), ...Object.values(AREA_WEIGHTS)].map(number);
  if (overall.status === "not_measurable") return fixed;
  return [...fixed, number(overall.score), { ...number(overall.score), unit: "points" }, number(overall.uncapped), ...overall.areas.flatMap((a) => [number(a.score), number(a.weight)])];
}

/** The money in a few sentences: the total, each kind, and how it was counted. */
function valueText(value: ValueModel): string {
  const m = (n: number) => money(n, value.currency);
  const { total, byKind } = value;
  const exposure = value.groups.filter((g) => g.kind === "exposure").sort((x, y) => y.counted.annual - x.counted.annual)[0];
  if (total.expected === 0) return "None of the issues we found could be given a figure in money, so there's no total. Each one is rated by the risk it carries instead.";
  const kinds = HEADLINE_KINDS.filter((k) => byKind[k].expected > 0).map((k) => `${KIND_LABELS[k]}: ${m(byKind[k].expected)}, between ${m(byKind[k].low)} and ${m(byKind[k].high)}`);
  return lines(
    `Over the next 12 months, the issues we found are worth about ${m(total.expected)} to you, and between ${m(total.low)} and ${m(total.high)}.`,
    kinds.join("\n"),
    "Figures that describe the same money are counted once: in each group below, only the largest counts. Each issue's figure is what's there if every case were won back. Not every case will come back, so we count a share of it: the expected share, with a cautious one and all of it either side. The items below show each figure, its share and why.",
    byKind.time_cost.expected > 0
      ? value.hourly.source === "customer"
        ? `Time is costed at the hourly figure you gave us, £${value.hourly.rate}.`
        : `Time is costed at £${value.hourly.rate} an hour: ${value.hourly.working.join(" ")}`
      : null,
    exposure ? `Separately, the largest exposure we found is this: ${exposure.counted.title.replace(/\.$/, "")} (${m(exposure.counted.annual)}). Pipeline at risk, or spend that isn't coming back, is exposure, not money found, so it's never added to the total.` : null,
    // A target, such as pipeline needed for coverage, is in neither (DECISIONS.md 351).
    ...[...new Set(value.left.map((l) => l.reason))].map((reason) => `Left out of the money altogether: ${reason.charAt(0).toLowerCase()}${reason.slice(1)}`),
  );
}

/** Every figure the money's working quotes: each group under its own source, and the totals. */
function valueFigures(value: ValueModel): FigureSet["figures"] {
  const cash = (source: string, amount: number) => ({ source, kind: "currency" as const, value: amount, currency: value.currency });
  const number = (source: string, n: number) => ({ source, kind: "number" as const, value: n });
  const percent = (source: string, n: number) => ({ source, kind: "percent" as const, value: n });
  const b = UK_HOURLY_BENCHMARK;
  const totals = [value.total, ...Object.values(value.byKind)].flatMap((r) => [r.low, r.expected, r.high]).map((n) => cash(VALUE_TOTAL, n));
  const duration = (n: number, unit: string) => ({ source: VALUE_TOTAL, kind: "duration" as const, value: n, unit });
  const worked = value.hourly.figures ? [value.hourly.figures.ni, value.hourly.figures.pension, value.hourly.figures.loaded].map((n) => cash(VALUE_TOTAL, n)) : [];
  const rate = [...worked, duration(12, "month"), duration(b.hoursPerWeek * b.weeksPerYear, "hour"), duration(b.hoursPerWeek, "hour"), number(VALUE_TOTAL, 1), cash(VALUE_TOTAL, value.hourly.rate), ...[b.salary, b.niThreshold, b.pensionFrom, b.pensionTo].map((n) => cash(VALUE_TOTAL, n)), ...[b.hoursPerWeek, b.hoursPerWeek * b.weeksPerYear, 12, 2025].map((n) => number(VALUE_TOTAL, n)), ...[b.employerNiRate, b.pensionRate].map((n) => percent(VALUE_TOTAL, n * 100))];
  const groups = value.groups.flatMap((g) => {
    const source = valueSource(g.id);
    const shares = [g.realisation.low, g.realisation.expected, g.realisation.high].map((n) => percent(source, n * 100));
    return [...shares, ...g.lines.flatMap((l) => [cash(source, l.annual), cash(source, l.low), cash(source, l.expected), cash(source, l.high)])];
  });
  // The money table's last row, when there are more lines than it has room for: the rest, added up (night 3 review),
  // and how many they are. The page can name any number of lines from one (DECISIONS.md 435), so each cut is here.
  const money = value.groups.filter((g) => g.kind !== "exposure").sort((a, b) => b.counted.expected - a.counted.expected);
  const rests = money.slice(1).flatMap((_, i) => [...(["low", "expected", "high"] as const).map((k) => cash(VALUE_TOTAL, restOf(money, i + 1, k))), number(VALUE_TOTAL, money.length - i - 1)]);
  return [...totals, ...rate, ...groups, ...rests];
}

/** A re-check's progress in words, every rule named, for the raw notes. */
function progressText(p: Progress, currency: string): string {
  const m = (n: number) => money(n, currency);
  const list = (title: string, items: Progress["fixed"], why = "") => (items.length ? `${title} (${items.length})${why}:\n${items.map((c) => c.title).join("\n")}` : null);
  return lines(
    p.score.before !== null && p.score.after !== null ? `Your Barometer score has gone from ${p.score.before} to ${p.score.after} since your first health check.` : null,
    // What moved it (DECISIONS.md 865): the overall's sentences, then a line for each area that moved.
    attributionNote(p.attribution),
    attributionAreaLines(p.attribution).map((s) => s.text).join("\n"),
    p.worth ? `What the open issues are worth has gone from ${m(p.worth.before)} to ${m(p.worth.after)}. Some of that change can come from the business itself, not only from fixes.` : null,
    // That our checks changed between the two runs, in the form true of the pairs above (DECISIONS.md 786).
    checksChangedSentence(p),
    list("Fixed since then", p.fixed),
    list("Still open", p.remaining),
    list("New since then", p.added),
    list("Can't tell yet", p.unknown, ", because these couldn't be measured this time"),
    // Apart by the earlier run's readings (DECISIONS.md 809): a check it didn't run, or one it ran and couldn't measure.
    list("Checked for the first time", firstKinds(p)[0], ", so not counted as new"),
    list("Measured for the first time", firstKinds(p)[1], ", so not counted as new"),
    // Open issues this run didn't check, under the portal's approved heading (DECISIONS.md 780).
    list(NOT_CHECKED_HEADING, p.notRunNow ?? []),
    // Apart by the later reading's kind (DECISIONS.md 806): a scored pass, or a version we show and don't score.
    list("Passing since we changed the check", changedKinds(p)[0], ", so not counted as fixed"),
    list("No longer scored since we changed the check", changedKinds(p)[1], ", so not counted as fixed or as open"),
    // Open, not new (DECISIONS.md 754): the heading is ours, made by said; the titles are the run's own.
    p.stricter?.length ? [stricterHeading(p.stricter.length), ...p.stricter.map((c) => c.title)].join("\n") : null,
    storageSentences(p).join("\n"),
  );
}

/**
 * The raw notes' sections, from the findings and metrics as corrected, as every
 * other section is (DECISIONS.md 489). The Word notes' own item for each finding
 * and metric is the record as read, with every override listed beside it.
 */
function rawNotesSpecs(input: ReportInput, overall: OverallScore, comparisons: Comparison[], value: ValueModel, investment: Investment, findings: Finding[], metrics: Metric[], progress: Progress | null, survey: SurveyView | null, causes: Cause[], interviews: InterviewView | null, readiness: Readiness): Spec[] {
  const { run, calibration, manualSteps, intake, overrides = [] } = input;
  const exclusions = [...new Set([...findings.flatMap((f) => f.evidence.flatMap((e) => e.exclusions)), ...metrics.flatMap((m) => m.exclusions)])];
  const notMeasurable = findings.filter((f) => f.status === "not_measurable");
  const domains = domainsInOrder(findings).filter((d) => findings.some((f) => f.domain === d));
  return [
    intake && intakeText(intake)
      ? { key: "intake_summary", title: "Intake summary", body: intakeText(intake), sources: [INTAKE] }
      : intake
        ? // Only an automatic run's intake can hold nothing the customer said (DECISIONS.md 860).
          { key: "intake_summary", title: "Intake summary", body: AUTOMATIC_NO_STATED_PROBLEMS, needsInput: true }
        : { key: "intake_summary", title: "Intake summary", body: "No intake has been recorded for this run.", needsInput: true },
    { key: "assumptions", title: "Assumptions", body: calibrationText(run, calibration, factsLines(input, findings)), sources: [SOURCE.run, CALIBRATION] },
    ...(progress ? [{ key: "progress", title: "Since your last health check", body: progressText(progress, calibration.currency), sources: [PROGRESS] }] : []),
    { key: "barometer_score", title: "Barometer score", body: overallText(overall), sources: [OVERALL] },
    {
      key: "investment",
      title: "Investment",
      body: investmentText(investment, metrics).join("\n\n"),
      metricIds: metrics.filter((m) => INVESTMENT_METRIC_IDS.includes(m.id)).map((m) => m.id),
      sources: [INVESTMENT_SOURCE],
    },
    { key: "value_model", title: "The money", body: valueText(value), sources: [VALUE_TOTAL, ...value.groups.map((g) => valueSource(g.id))] },
    {
      key: "adoption",
      title: "Adoption",
      body: "Who uses Salesforce, how often and how: active users by day, week and month, the monthly trend, how people sign in, Lightning, and report use. Each figure says what it leaves out and how far back the login history goes.",
      metricIds: metrics.filter((m) => ADOPTION_METRIC_IDS.includes(m.id)).map((m) => m.id),
    },
    // Only a run with Service Cloud has these.
    ...(metrics.some((m) => SERVICE_OPERATIONS_METRIC_IDS.includes(m.id))
      ? [{
          key: "service_cases",
          title: "Cases",
          body: "How cases come in and are handled: open cases and their age, cases created each month, how long cases take to resolve, the channels they come from, and how much routed work agents decline. Each figure covers the last year unless it says otherwise.",
          metricIds: metrics.filter((m) => SERVICE_OPERATIONS_METRIC_IDS.includes(m.id)).map((m) => m.id),
        }]
      : []),
    ...(survey ? [{ ...surveySpec(survey), body: lines(survey.paragraph, ...surveyMethod(survey)) }] : []),
    ...(interviews ? [{ ...interviewScope(interviews), key: "interviews", title: "What your people told us", body: lines(interviews.paragraph, ...interviewMethod(interviews)) }] : []),
    ...domains.map((domain): Spec => {
      const own = findings.filter((f) => f.domain === domain);
      return { key: `findings_${domain}`, title: `Findings: ${domainLabel(domain)}`, body: `Every check we ran for ${domainLabel(domain).toLowerCase()}, with what it found and how to reproduce it.`, findingIds: own.map((f) => f.id) };
    }),
    // The investment, adoption and sales process figures have their own sections.
    // A set-up review has no pipeline figures, so the section holds the set-up ones.
    isSetupReview(run)
      ? { key: "pipeline_metrics", title: "Set-up metrics", body: "How each figure was calculated, with its sample, exclusions and assumptions.", metricIds: metrics.filter((m) => !OWN_SECTION.has(m.id)).map((m) => m.id) }
      : { key: "pipeline_metrics", title: "Pipeline metrics", body: "How each pipeline figure was calculated, with its sample, exclusions and assumptions.", metricIds: metrics.filter((m) => !OWN_SECTION.has(m.id)).map((m) => m.id) },
    // Read from deal records, which a set-up review never reads.
    ...(isSetupReview(run) ? [] : [{
      key: "sales_process",
      title: "How your sales process really runs",
      body: "How deals moved through your stages, from the stage history of every deal that closed in the window after being open: each move from one stage to the next, the stages won deals skipped, the deals that went back a stage, and the paths won and lost deals most often took.",
      metricIds: metrics.filter((m) => PROCESS_METRIC_IDS.includes(m.id)).map((m) => m.id),
    }]),
    // Also from deal records. Each driver linked to an issue is set out with it.
    ...(isSetupReview(run) ? [] : [{
      key: "win_drivers",
      title: "What separates your wins from your losses",
      body: lines(
        `From your own deals that closed in the window after being open: for each thing we can read for every deal, the win rate of deals with it and without it, and the gap between them. A gap of ${DRIVER_GAP} points or more is a driver. It shows how often things went together, not proof that one caused the other.`,
        ...causes.map((c) => `${findings.filter((f) => c.findingIds.includes(f.id)).map((f) => f.title).join("; ")}: ${c.sentence}`),
      ),
      metricIds: metrics.filter((m) => m.id === WIN_DRIVERS).map((m) => m.id),
      sources: causes.flatMap((c) => c.findingIds),
    }]),
    // Always there: it re-reads the findings, and a set-up review has most of them.
    {
      key: "ai_readiness",
      title: "AI readiness",
      body: readinessText(readiness, findings),
      metricIds: metrics.filter((m) => AI_METRIC_IDS.includes(m.id)).map((m) => m.id),
      sources: readinessFindings(readiness),
    },
    // Set-up only, so a set-up review has it too.
    {
      key: "org_documented",
      title: "Your org, documented",
      body: "A reference for whoever looks after Salesforce, with every list in full: the objects and how they relate, what runs when a record is saved and in what order, what connects to the org, who uses it, and who can see what. It describes the org rather than judging it.",
      metricIds: metrics.filter((m) => DOCUMENTED_METRIC_IDS.includes(m.id)).map((m) => m.id),
    },
    {
      key: "practice",
      title: "What good looks like",
      body: "For each area we checked, what good looks like, and where each statement comes from: a public Salesforce page, with the date we read it and what it says in our words, or Black Cloud's own practice, which we label as ours.",
    },
    // Every compared figure is a pipeline figure, which a set-up review never reads.
    ...(isSetupReview(run) ? [] : [{
      key: "comparisons",
      title: "How you compare",
      body: lines(
        "Where your headline figures sit against published research and against other Black Cloud customers. We never combine them: published research measures other companies in its own way, so each published figure says what it measures and how that differs from ours.",
        `Our own customers' range is shown from ${OWN_RANGE_MIN} orgs, and groups by industry and size from ${BENCHMARK_MIN_GROUP}. Where your group is too small, we widen it: industry and size, then industry, then size, then every customer.`,
      ),
      sources: [COMPARISONS, ...comparisons.map((c) => comparisonId(c.metric.key))],
    }]),
    { key: "queries", title: "Queries", body: "The queries and metadata reads behind these notes, so each finding can be reproduced.", findingIds: findings.map((f) => f.id), metricIds: metrics.map((m) => m.id) },
    {
      key: "exclusions_limits",
      title: "Exclusions and limits",
      body: lines(exclusions.length ? `What the checks left out:\n${exclusions.join("\n")}` : "No exclusions were applied.", notMeasurable.length ? `What we couldn't measure:\n${unmeasuredLines(notMeasurable)}` : null),
      findingIds: findings.map((f) => f.id),
      metricIds: metrics.map((m) => m.id),
    },
    { key: "overrides", title: "Overrides", body: overrides.length ? overrideText(overrides) : "No figures were overridden.", sources: [OVERRIDES] },
    // Last, so the sections the decks point to are numbered without a gap.
    { key: "manual_steps", title: "Manual steps", body: manualSteps.length ? manualSteps.map((s) => `${s.title}: ${s.status}.`).join("\n") : "None raised.", manualStepIds: manualSteps.map((s) => s.id) },
  ];
}

// Rules whose value is potential revenue in open deals. The executive pipeline
// page lists them together, and they overlap, so they're never added up.
export const POTENTIAL_REVENUE_RULES = ["dq.open-opps-past-close", "dq.opps-inactive-owner", "dq.open-opps-no-activity", "cur.stale-deals", "rev.stalled-deals"];

/** The metrics the pipeline pages quote, in the order they're read. */
export const PIPELINE_TODAY_METRICS = ["current.open_deals", "current.open_pipeline", "current.open_no_amount", "current.weighted_pipeline", "current.delivery_outlook_value", "current.delivery_outlook_deals", "historic.stage_win_rate"];

type MeasuredMetric = Extract<Metric, { status: "measured" }>;

const measuredIn = (metrics: Metric[], id: string): MeasuredMetric | null => {
  const m = metrics.find((x) => x.id === id);
  return m?.status === "measured" ? m : null;
};

/** Today's pipeline in a few sentences, from metric figures only. Empty when open deals couldn't be read. */
export function pipelineTodayText(metrics: Metric[], currency: string): string[] {
  const open = measuredIn(metrics, "current.open_deals");
  if (!open) return [];
  const value = measuredIn(metrics, "current.open_pipeline");
  const blank = measuredIn(metrics, "current.open_no_amount");
  const weighted = measuredIn(metrics, "current.weighted_pipeline");
  const outlook = measuredIn(metrics, "current.delivery_outlook_value");
  const deals = measuredIn(metrics, "current.delivery_outlook_deals");
  const parts = [
    `You have ${plural(open.value, "open deal")}${value ? ` worth ${compactMoney(value.value, currency)}` : ""}.${blank && blank.value > 0 ? ` ${blank.value} of them have no amount, so they add nothing to that figure.` : ""}${weighted ? ` Weighted by how often deals at each stage have gone on to win, it's worth ${compactMoney(weighted.value, currency)}.` : ""}`,
  ];
  if (outlook) {
    // From the report date, so the first month is only what's left of it (DECISIONS.md 404).
    const range = outlook.dateRange ? `By ${longDate(outlook.dateRange.to)}` : `From ${monthYear(outlook.series[0]!.date)} to ${monthYear(outlook.series.at(-1)!.date)}`;
    parts.push(`${range}, we expect about ${compactMoney(outlook.value, currency)} of it to be won${deals ? `, across about ${plural(deals.value, "deal")}` : ""}. That's the figure to plan delivery capacity against, not the full pipeline.`);
  }
  return parts;
}

function deepDiveText(metrics: Metric[], currency: string): string {
  const repeat = measuredIn(metrics, "historic.repeat_win_share");
  const top = measuredIn(metrics, "historic.top_account_share");
  const reliable = measuredIn(metrics, "historic.close_date_reliability");
  const late = measuredIn(metrics, "historic.close_days_late");
  return lines(
    "How deals have really moved through your pipeline, measured from stage history rather than current field values.",
    ...pipelineTodayText(metrics, currency),
    repeat ? `${repeat.value}% of won value came from customers who had bought before.${top ? ` Your top ${top.stats.top} accounts brought in ${top.value}% of it.` : ""}` : null,
    reliable && late ? `${reliable.value}% of won deals closed in the quarter they were first forecast for, and the median won deal ${closedAgainstFirst(late.value)}.` : null,
  );
}

/** Each check we couldn't measure with its reason, under its kind's heading when the run has kinds (DECISIONS.md 627). */
function unmeasuredLines(notMeasurable: Finding[]): string {
  const line = (f: Finding): string => `${f.title}: ${f.notMeasurableReason}`;
  if (!hasKinds(notMeasurable)) return notMeasurable.map(line).join("\n");
  return byKind(notMeasurable).map((g) => `${g.heading}:\n${g.findings.map(line).join("\n")}`).join("\n");
}

function summaryCounts(findings: Finding[]): PromptSource {
  const issues = issuesOf(findings);
  return {
    id: SOURCE.summary,
    kind: "summary",
    checks: findings.length,
    issues: issues.length,
    critical: issues.filter((f) => f.severity === "critical").length,
    high: issues.filter((f) => f.severity === "high").length,
    passed: findings.filter(passedOnMerit).length,
    notMeasurable: findings.filter((f) => f.status === "not_measurable").length,
  };
}

/**
 * For a thin org, what the verdict's brief adds (DECISIONS.md 450), and the full
 * report's Overview's (441). Each page prints the engine's own sentence with the
 * counts beneath Claude's text, so that's the one statement: Claude writes around it
 * rather than saying it again. The Overview opens the report rather than giving the
 * verdict, so it's named for what it is.
 */
function thinDataBrief(team: Finding[], section: "verdict" | "overview"): string {
  const open = team.filter((f) => f.status === "not_measurable").length;
  const none = section === "verdict" ? "a verdict" : "a view";
  if (open === team.length) return `None of the ${team.length} checks could be measured. The page states that beneath your text; don't repeat it. Say plainly that this report can't give ${none} on the data yet, and don't present that as the customer's fault.`;
  return `${open} of the ${team.length} checks couldn't be measured. The page states that with its counts beneath your text, so don't repeat the count or say what couldn't be measured: write the ${section} from the checks we could measure, and don't present the gaps as the customer's fault.`;
}

/** The plan's shape as figures, under the id planSource uses, so a draft of a plan section can say "the first 30 days". */
function planFigures({ phases, later, quickWins }: Plan): FigureSet["figures"] {
  const number = (value: number) => ({ source: PLAN, kind: "number" as const, value });
  const days = (value: number) => ({ source: PLAN, kind: "duration" as const, value, unit: "day" });
  return [
    ...phases.flatMap((p) => [number(p.findings.length), number(p.from), number(p.to), days(p.to), days(p.to - p.from + 1)]),
    number(later.length),
    number(quickWins.length),
    number(phases.length),
    // Each phase is a month, as the engine's own text says.
    { source: PLAN, kind: "duration" as const, value: phases.length, unit: "month" },
  ];
}

/** Each action's issue, and the issues from the same rule its action also covers (night 3 review). */
const withMerged = (f: Finding, plan: Plan): Finding[] => [f, ...(plan.alsoFor[f.id] ?? [])];
const planFindings = (plan: Plan): Finding[] => [...plan.phases, { findings: plan.quickWins }].flatMap((p) => p.findings.flatMap((f) => withMerged(f, plan)));

/** What an automatic run's report says where a consultant-led one waits for the customer's stated problems (DECISIONS.md 693). */
export const AUTOMATIC_NO_STATED_PROBLEMS = "You haven't told us what problems you see yet, so there's nothing here to set against what we found.";

/** A consultant-led run's text until its consultant links the stated problems. Never on an automatic run: a page holding it is kept back (FRAME_FORBIDDEN). */
export const CONSULTANT_STATED_UNLINKED = "A consultant hasn't yet linked the stated problems to findings.";

/**
 * What an automatic run's report says where the customer has told us problems but nothing links them to findings
 * (DECISIONS.md 860, 863): it prints only when no draft that links them stands, and no person comes to make the
 * link, so nobody is promised and it claims nothing about what the check as a whole does.
 */
export const AUTOMATIC_STATED_UNLINKED = "This report doesn't set the problems you told us about against particular findings, so read them beside the issues it lists.";

const statementOf = (line: string): string => line.replace(/^\s*(?:[-*•]|\d+[.)])\s+/, "").trim();

/**
 * An automatic run's intake as the customer's own words (DECISIONS.md 860): on a
 * check made by code nobody records problems for the customer, so only those they
 * raised (`raisedBy: "customer"`) are stated problems. Any other, such as the
 * console's own line every automatic check starts with, goes, and so does each
 * paragraph of the summary made only of those lines, whatever the console sent.
 * The summary may come out empty: what reads it leaves an empty one out.
 */
export function customersOwn(intake: Intake): Intake {
  const ours = new Set(intake.statedProblems.filter((p) => p.raisedBy !== "customer").map((p) => statementOf(p.statement)));
  const onlyOurs = (paragraph: string): boolean => {
    const said = paragraph.split(/\r?\n/).map(statementOf).filter(Boolean);
    return said.length > 0 && said.every((s) => ours.has(s));
  };
  return { ...intake, summary: intake.summary.split("\n\n").filter((p) => !onlyOurs(p)).join("\n\n"), statedProblems: intake.statedProblems.filter((p) => p.raisedBy === "customer") };
}

/** Stated vs actual. Claude may draft it from the stated problems and the issues; a consultant's own links and assessment come first. */
function statedVsActualSpec(intake: Intake | null | undefined, team: Finding[], automatic = false): Spec {
  const key = "stated_vs_actual";
  const title = "Stated vs actual";
  const stated = intake?.statedProblems ?? [];
  // No consultant comes to an automatic run (DECISIONS.md 693, 860): the customer's own answer is what fills it, and no person links it.
  const placeholder = automatic ? (stated.length === 0 ? AUTOMATIC_NO_STATED_PROBLEMS : AUTOMATIC_STATED_UNLINKED) : CONSULTANT_STATED_UNLINKED;
  if (stated.length === 0) return { key, title, body: placeholder, needsInput: true };
  const linked = stated.filter((p) => p.findingIds.length > 0);
  const linkedIds = [...new Set(linked.flatMap((p) => p.findingIds))];
  // The linked findings, whatever their status, then every issue, so Claude can say what matters more.
  const shown = [...team.filter((f) => linkedIds.includes(f.id) && f.status !== "issue"), ...issuesOf(team)];
  return {
    key,
    title,
    body: linked.length ? linked.map((p) => `${p.statement}${p.assessment ? ` ${p.assessment}` : ""}`).join("\n\n") : placeholder,
    findingIds: linkedIds,
    // The issues are in scope without being the consultant's links.
    sources: [INTAKE, ...shown.map((f) => f.id)],
    needsInput: linked.length === 0,
    brief: {
      purpose:
        "Set what you told us against what we found. For each stated problem, say whether our findings support it, partly support it or don't support it, naming the issues that bear on it. Where a problem has our own assessment, follow it. Then say what we found that matters more than the problems you raised, if anything does.",
      sources: [statedProblemsSource(INTAKE, stated), ...shown.map(findingSource)],
      maxWords: WORD_TARGETS.stated_vs_actual,
      fillsPlaceholder: linked.length === 0,
    },
  };
}

/**
 * The executive pipeline page: what's open, what it's likely to be worth, and the
 * potential revenue in deals that have stalled. From the metrics as corrected, as
 * every other section, tile and chart is (DECISIONS.md 519).
 */
function pipelineSpec(input: ReportInput, team: Finding[], corrected: Metric[]): Spec {
  const metrics = corrected.filter((m) => PIPELINE_TODAY_METRICS.includes(m.id));
  const potential = POTENTIAL_REVENUE_RULES.flatMap((id) => team.find((f) => f.ruleId === id && f.status === "issue") ?? []);
  const today = pipelineTodayText(corrected, input.calibration.currency);
  const sized = potential.filter((f) => f.value.kind === "revenue");
  return {
    key: "pipeline",
    title: "Pipeline",
    body: lines(
      ...(today.length ? today : ["Open deals couldn't be measured in this run, so we can't say what the pipeline holds."]),
      sized.length
        ? "Old deals are still potential deals. Each line below sizes one kind of stalled or neglected deal at how often deals like them have still gone on to win here. The lines overlap, so they shouldn't be added together."
        : null,
    ),
    findingIds: potential.map((f) => f.id),
    metricIds: metrics.map((m) => m.id),
    brief: { purpose: "Tell an executive reader what the open pipeline holds today, what it's likely to be worth and when, and the potential revenue in deals that have stalled.", sources: [...metrics.map(metricSource), ...potential.map(findingSource)], maxWords: WORD_TARGETS.pipeline },
  };
}

/** How the survey was read, for the raw notes. Under five answers, nothing that counts anyone. */
function surveyMethod(view: SurveyView): string[] {
  const comments = view.metrics.find((m) => m.id === SURVEY.responses);
  const left = comments?.status === "measured" ? (comments.stats.comments ?? 0) : null;
  return [
    `The survey is anonymous: it never asks for a name, and a role is shown on its own only where ${MIN_RESPONSES} or more people gave it and none or ${MIN_RESPONSES} or more gave every other role, so no figure is about a group of fewer than ${MIN_RESPONSES}.`,
    left === null ? "We don't put the survey's comments in any document." : `${left === 1 ? "1 person" : `${left} people`} left a comment. We don't put comments in any document, so none is quoted here.`,
    ...(view.shown
      ? [
          `We set each answer against what we found by rule, not judgement. A median of ${CONCERN_AT} or less out of 5, or ${REKEYING_AT} hour or more a week typing data in again, is a problem your team feels. An issue in the checks it's set against is a problem we found.`,
          ...view.pairings.map((p) => `${p.title}: ${p.said} ${p.found} ${p.reading}`),
        ]
      : []),
  ];
}

/** The team survey's section, the same in every output that has one. */
function surveySpec(view: SurveyView): Spec {
  return {
    key: "team_survey",
    title: "What your team says",
    body: view.paragraph,
    findingIds: [...new Set(view.pairings.flatMap((p) => p.issues.map((f) => f.id)))],
    metricIds: view.metrics.map((m) => m.id),
    sources: [SURVEY_SOURCE],
  };
}

/** What the interview sections may quote: the readings, each interview, and the checks and figures they're set against. */
function interviewScope(view: InterviewView): Pick<Spec, "findingIds" | "metricIds" | "sources"> {
  return {
    findingIds: [...new Set(view.themes.flatMap((t) => t.issues.map((f) => f.id)))],
    metricIds: [...new Set(view.themes.flatMap((t) => (t.metricId ? [t.metricId] : [])))],
    sources: [INTERVIEWS_SOURCE, ...Array.from({ length: view.count }, (_, i) => interviewSource(i + 1))],
  };
}

/** How the interviews were read, then every reading, for the raw notes. Roles only, and never the notes themselves. */
function interviewMethod(view: InterviewView): string[] {
  return [
    `We set each answer against a matching measure by rule, not judgement. A rating of ${CONCERN_AT} or less out of 5, or ${REKEYING_AT} hour or more a week typing data in again, is a problem the person feels, and an issue in the checks it's set against is a problem we found. A share someone gave us agrees with ours within ${SHARE_POINTS} points, and a count or a number of days within ${Math.round(COUNT_WITHIN_SHARE * 100)}% of ours. Where nothing in Salesforce measures it, we can't tell.`,
    "We keep each conversation's notes with the run, and don't put them in any document.",
    ...view.themes.map((t) => `${t.roleLabel}, ${t.topic.charAt(0).toLowerCase()}${t.topic.slice(1)}: ${t.said} ${t.found} ${READING_LABELS[t.reading]}: ${t.why}`),
  ];
}

/** The chapter, the same opening in the full report and the microsite. Claude may draft it from the notes. */
function interviewSpec(input: ReportInput, view: InterviewView): Spec {
  return {
    key: "interviews",
    title: "What your people told us",
    body: view.paragraph,
    ...interviewScope(view),
    brief: {
      purpose:
        "Say what the people we interviewed told us, theme by theme, grouped by role, and set each theme against what the data shows: say where it agrees, where it disagrees and where we can't tell, following the readings you're given. Draw the themes from the notes as well as the answers. Refer to people only by their role, such as \"your sales director\" or \"two sales reps\", never by name or token. A figure from an interview is only what that person told us: write it as what they said (\"told us\", \"said\", \"put it at\"), never as a figure we measured, and cite the interview it came from.",
      sources: interviewSources(input.interviews ?? [], view) as PromptSource[],
      maxWords: WORD_TARGETS.interviews,
      rolesOnly: true,
    },
  };
}

function executiveSpecs(input: ReportInput, team: Finding[], metrics: Metric[], survey: SurveyView | null, interviews: InterviewView | null = null, added?: Added): Spec[] {
  const verdict = verdictOf(team);
  const top = topIssues(team, TOP_ISSUE_COUNT, added);
  const plan = buildPlan(team, added);
  const planned = planFindings(plan);
  const rows = scorecard(team, input.scores ?? [], areasOf(input.run, team));
  const scoreSources = rows.filter((r) => r.score !== null).map((r) => `score:${r.domain}`);
  const assessed = rows.filter((r) => r.issues > 0 || team.some((f) => f.domain === r.domain)).length;
  return [
    {
      key: "verdict",
      title: "Verdict",
      body: lines(
        `${verdict.headline}.`,
        `We ran ${plural(team.length, "check")} across ${plural(assessed, "area")} of your Salesforce and ${verdict.issues ? `found ${plural(verdict.issues, "issue")}: ${severityCounts(verdict)}` : "found no issues"}.`,
      ),
      findingIds: top.map((f) => f.id),
      sources: SUMMARY_SOURCES,
      brief: { purpose: `Tell an executive reader what state this Salesforce org is in and what matters most.${isThinData(team) ? ` ${thinDataBrief(team, "verdict")}` : ""}`, sources: [summaryCounts(team), ...top.map(findingSource)], maxWords: WORD_TARGETS.verdict },
    },
    ...(survey ? [surveySpec(survey)] : []),
    // Only what several people said the same way, and the data reads one way (DECISIONS.md 185).
    ...(executiveThemes(interviews).length ? [{ key: "interviews", title: "What your people told us", body: lines(...executiveThemes(interviews).map((t) => t.sentence)), ...interviewScope(interviews!) }] : []),
    { key: "scorecard", title: "Scorecard", body: "Each area of your Salesforce, scored out of 100. Where an area can't be scored fairly, we say why rather than guess.", findingIds: team.map((f) => f.id), sources: [...SUMMARY_SOURCES, ...scoreSources] },
    // A set-up review reads no deals, so there's no pipeline to describe.
    ...(isSetupReview(input.run) ? [] : [pipelineSpec(input, team, metrics)]),
    {
      key: "top_issues",
      title: `Top ${TOP_ISSUE_COUNT} issues`,
      body: top.length ? "The issues that matter most, ranked by severity and then by value." : "We found no issues.",
      findingIds: top.map((f) => f.id),
      sources: SUMMARY_SOURCES,
      ...(top.length
        ? {
            brief: {
              purpose: "Introduce the top issues to an executive reader: what they have in common, and why they come before everything else. Each issue is set out in full straight after this text, so don't go through them one by one.",
              sources: [summaryCounts(team), ...top.map(findingSource)],
              maxWords: WORD_TARGETS.top_issues,
            },
          }
        : {}),
    },
    {
      key: "plan_90_day",
      title: "90-day plan",
      body: plan.later.length
        ? "Urgent fixes come first, with a short list of small jobs beside them, and each month holds only what a team can take on. The full report has every action, and what comes after 90 days."
        : "Urgent fixes come first, with a short list of small jobs beside them, and each month holds only what a team can take on. The full report has every action.",
      findingIds: planned.map((f) => f.id),
      sources: [...SUMMARY_SOURCES, PLAN],
      ...(planned.length
        ? {
            brief: {
              purpose:
                "Introduce the 90-day plan to an executive reader: urgent fixes come first, with a short list of small jobs beside them, and each later phase builds on the one before. The phases' actions are listed straight after this text, so don't go through them. If some actions come after the 90 days, say the full report has them.",
              sources: [planSource(PLAN, plan), ...planned.map(findingSource)],
              maxWords: WORD_TARGETS.plan_90_day,
            },
          }
        : {}),
    },
  ];
}

function fullSpecs(input: ReportInput, team: Finding[], metrics: Metric[], survey: SurveyView | null, interviews: InterviewView | null, readiness: Readiness, added?: Added): Spec[] {
  const { intake } = input;
  const built = buildPlan(team, added);
  const { phases: plan, later, quickWins } = built;
  const roadmapFindings = [...planFindings(built), ...later.flatMap((f) => withMerged(f, built))];
  const verdict = verdictOf(team);
  const issues = issuesOf(team, added);
  const notMeasurable = team.filter((f) => f.status === "not_measurable");
  const passed = team.filter(passedOnMerit);
  const pipelineMetrics = metrics.filter((m) => m.domain === "historic_pipeline" || m.domain === "current_pipeline");
  const setupReview = isSetupReview(input.run);
  return [
    intake && intake.statedProblems.length
      ? { key: "stated_problems", title: "Stated problems", body: lines(intake.summary, ...intake.statedProblems.map((p) => p.statement)), sources: [INTAKE] }
      : { key: "stated_problems", title: "Stated problems", body: input.run.reviewMode === "automatic" ? AUTOMATIC_NO_STATED_PROBLEMS : "The customer's stated problems haven't been recorded for this run.", needsInput: true },
    {
      key: "overview",
      title: "Overview",
      body: lines(`${verdict.headline}.`, verdict.issues ? `We found ${plural(verdict.issues, "issue")}: ${severityCounts(verdict)}.` : "We found no issues."),
      findingIds: issues.map((f) => f.id),
      sources: SUMMARY_SOURCES,
      brief: {
        purpose: `Open the full report. Tell the reader what state their Salesforce is in, the few themes that run through the issues and why they matter to the business, and where to start. The verdict and the counts of issues are shown beside this text, so don't open by repeating them.${isThinData(team) ? ` ${thinDataBrief(team, "overview")}` : ""}`,
        sources: [summaryCounts(team), ...issues.map(findingSource)],
        maxWords: WORD_TARGETS.overview,
      },
    },
    ...areasOf(input.run, team).map((domain): Spec => {
      const own = team.filter((f) => f.domain === domain);
      const issues = issuesOf(own);
      const label = domainLabel(domain);
      if (own.length === 0) return { key: `domain_${domain}`, title: label, body: "We didn't assess this area, so we make no claim about it." };
      const measured = metrics.filter((m) => m.domain === domain);
      return {
        key: `domain_${domain}`,
        title: label,
        body: issues.length ? `We found ${plural(issues.length, "issue")} here. Start with this: ${issues[0]!.title}.` : "We found no issues here.",
        findingIds: own.map((f) => f.id),
        metricIds: measured.map((m) => m.id),
        sources: [SOURCE.summary],
        brief: { purpose: `Explain what we found in ${label.toLowerCase()}, what it means for the customer, and what to do first.`, sources: [...own.map(findingSource), ...measured.map(metricSource)], maxWords: WORD_TARGETS.domain },
      };
    }),
    ...(setupReview ? [] : [{
      key: "pipeline_deep_dive",
      title: "Pipeline deep dive",
      body: pipelineMetrics.some((m) => m.status === "measured") ? deepDiveText(pipelineMetrics, input.calibration.currency) : "Pipeline metrics couldn't be measured in this run.",
      metricIds: pipelineMetrics.map((m) => m.id),
      brief: {
        purpose: "Explain the pipeline for someone planning delivery as well as someone selling: what's open today and what it's likely to be worth, when it's likely to land, where wins come from, where deals are lost, and how far close dates hold.",
        sources: pipelineMetrics.map(metricSource),
        maxWords: WORD_TARGETS.pipeline_deep_dive,
      },
    }]),
    ...(survey ? [surveySpec(survey)] : []),
    ...(interviews ? [interviewSpec(input, interviews)] : []),
    statedVsActualSpec(intake, team, input.run.reviewMode === "automatic"),
    {
      key: "ai_readiness",
      title: "AI readiness",
      body: readinessOpening(readiness),
      findingIds: readinessFindings(readiness),
      metricIds: metrics.filter((m) => AI_METRIC_IDS.includes(m.id)).map((m) => m.id),
      sources: SUMMARY_SOURCES,
      brief: {
        purpose:
          "Tell a sales leader who is being pitched Agentforce whether this org could put an AI agent to work safely and what would stop it. Each pillar's verdict is already decided and shown beside this text, with the five things to fix: word the overall picture, never change a verdict, and add no figure, forecast or AI opportunity.",
        sources: [...team.filter((f) => readinessFindings(readiness).includes(f.id)).map(findingSource), ...metrics.filter((m) => AI_METRIC_IDS.includes(m.id)).map(metricSource)],
        maxWords: WORD_TARGETS.ai_readiness,
      },
    },
    {
      key: "roadmap",
      title: "Roadmap",
      body: [...plan.map((p) => `Days ${p.from} to ${p.to}, ${p.title}: ${plural(p.findings.length, "action")}.`), ...(quickWins.length ? [`Days 1 to 30, small jobs beside that: ${plural(quickWins.length, "action")}.`] : []), ...(later.length ? [`After 90 days: ${plural(later.length, "action")}.`] : [])].join("\n"),
      findingIds: roadmapFindings.map((f) => f.id),
      sources: [...SUMMARY_SOURCES, PLAN],
      ...(roadmapFindings.length
        ? {
            brief: {
              purpose:
                "Say what shapes the plan: urgent fixes first, a short list of small jobs beside them, and why the rest comes in this order. Every action is listed in full after this text, so describe its shape and priorities, not the actions. If anything is left for after the 90 days, say so.",
              sources: [planSource(PLAN, built), ...roadmapFindings.map(findingSource)],
              maxWords: WORD_TARGETS.roadmap,
            },
          }
        : {}),
    },
    {
      key: "appendix",
      title: "Appendix",
      body: lines("This part sets out how we worked, what we couldn't measure, and what passed.", notMeasurable.length ? `We couldn't measure ${plural(notMeasurable.length, "check")}${hasKinds(notMeasurable) ? `: ${kindCounts(notMeasurable)}` : ""}. We report these rather than estimate them.` : null, passed.length ? `${plural(passed.length, "check")} passed.` : null),
      findingIds: [...notMeasurable, ...passed].map((f) => f.id),
      sources: [...SUMMARY_SOURCES, CALIBRATION],
      brief: {
        purpose:
          "Explain how we carried out this health check: the period of data we looked at, the working assumptions behind the figures, what we couldn't measure and why, and how many checks passed. Where something couldn't be measured, say that we report it rather than estimate it.",
        sources: [summaryCounts(team), assumptionsSource(CALIBRATION, input.run, input.calibration), ...notMeasurable.map(findingSource)],
        maxWords: WORD_TARGETS.appendix,
      },
    },
  ];
}

/**
 * Each section whose text prints an amount in a currency not known by name
 * ends with `note` (DECISIONS.md 700): the specs are made once with each such
 * amount marked, to find them, and again for real. With no note, as made.
 */
function noted(note: string | undefined, make: () => Spec[]): Spec[] {
  if (!note) return make();
  const probe = probingAmounts(make);
  return make().map((spec, i) => (probe[i]?.body.includes(AMOUNT_MARK) && !spec.body.includes(note) ? { ...spec, body: `${spec.body}\n\n${note}` } : spec));
}

function record(run: Run, output: ReportOutputKey, specs: Spec[], dataset: FigureSet, now: Date, briefs: Map<string, SectionBrief>, scopes: Map<string, string[]>): BuiltOutput {
  const sections: ReportSection[] = [];
  const versions: SectionVersion[] = [];
  specs.forEach((spec, order) => {
    const id = `${run.id}:${output}:${spec.key}`;
    const ids = [...new Set([...(spec.findingIds ?? []), ...(spec.metricIds ?? []), ...(spec.manualStepIds ?? []), ...(spec.sources ?? [])])];
    scopes.set(id, ids);
    const scope = scopeDataset(dataset, ids);
    const numberCheck = toNumberCheckResult(checkNumbers(spec.body, scope), now);
    const version = SectionVersionSchema.parse({ id: `${id}:v1`, sectionId: id, version: 1, body: spec.body, source: "engine", changedBy: "engine", changedAt: now.toISOString(), changeSummary: "Engine draft", numberCheck });
    versions.push(version);
    sections.push(
      ReportSectionSchema.parse({
        id,
        runId: run.id,
        output,
        key: spec.key,
        title: spec.title,
        order,
        // A failed check on engine text is a bug, and it must stop for a person.
        status: spec.needsInput || !numberCheck.passed ? "needs_input" : "draft",
        currentVersionId: version.id,
        findingIds: spec.findingIds ?? [],
        metricIds: spec.metricIds ?? [],
        manualStepIds: spec.manualStepIds ?? [],
        approval: null,
      }),
    );
    if (spec.brief) briefs.set(id, { title: spec.title, ...spec.brief });
  });
  return { output, sections, versions };
}

/**
 * The finding a customer's document prints for one it picked from teamFindings: the same finding as stored, by id,
 * whose tokens the render puts back as names (DECISIONS.md 830). What picks and orders stays team-level, so a
 * document shows the same findings in the same order, and only their words name people.
 */
export function namedOf(report: Pick<BuiltReport, "namedFindings" | "teamFindings">, pseudonyms: Pseudonymiser): (f: Finding) => Finding {
  const byId = new Map(report.namedFindings.map((f) => [f.id, f]));
  const teamById = new Map(report.teamFindings.map((f) => [f.id, f]));
  // A person whose name the number check would read as a figure to trace ("Agent 9173 Smith") is not named in a
  // checked document: the issue about them reads by role, as before 830, and every other issue is named (DECISIONS.md 834).
  const unprintable = new Set(pseudonyms.entries().filter((e) => USER_TOKEN.test(e.token) && !printableName(e.name)).map((e) => e.token));
  // The words teamLevelFinding rewrites are the ones the named finding prints differently: its title, summary,
  // recommendation and subjects. Any of those holding such a person's token prints the team-level finding whole.
  const namesUnprintable = (f: Finding): boolean =>
    unprintable.size > 0 && [f.title, f.summary, f.recommendation, ...f.subjects.map((s) => s.label)].some((text) => [...text.matchAll(USER_TOKENS)].some((m) => unprintable.has(m[0])));
  return (f) => {
    const named = byId.get(f.id);
    if (!named) return f;
    return namesUnprintable(named) ? (teamById.get(f.id) ?? f) : named;
  };
}

const USER_TOKEN = new RegExp(`^${tokenSource("user")}$`);
const USER_TOKENS = new RegExp(tokenSource("user"), "g");

export function buildReport(all: ReportInput): BuiltReport {
  // The one place the documents choose their findings from a run's files (DECISIONS.md 703): the path insights and
  // their table are a comparison of how deals went, not a fault, and nothing has a place for them yet, so everything
  // built from the report (the documents, the raw notes document, the digest) leaves them out whole, as before them.
  // The run's own findings.json, metrics.json and raw-notes.md and the console's staff-side rows keep them.
  const given: ReportInput = { ...all, findings: all.findings.filter((f) => !INSIGHT_RULES.has(f.ruleId)), metrics: all.metrics.filter((m) => !INSIGHT_METRICS.has(m.id)) };
  // The team survey's figures sit with the org's. They're built here, not when the
  // org is read, because answers keep arriving after that (DECISIONS.md 141).
  // An automatic run's intake is only what the customer said (DECISIONS.md 860), for every section, page and prompt built from here.
  const own = given.intake && given.run.reviewMode === "automatic" ? { intake: customersOwn(given.intake) } : {};
  const input: ReportInput = { ...given, ...own, metrics: [...given.metrics.filter((m) => !SURVEY_METRIC_IDS.includes(m.id)), ...surveyMetrics(given.survey, given.run.asOf)] };
  const { run, calibration, findings, metrics, manualSteps, scores = [], overrides = [], intake = null } = input;
  const now = input.now ?? new Date(run.asOf);
  const effective = applyOverrides(findings, metrics, overrides);
  const team = effective.findings.map(teamLevelFinding);
  const overall = overallScore(scores, effective.findings);
  const teamTime = teamTimeOf(effective.metrics);
  // The currency line only where an amount is shown (DECISIONS.md 700): a run that can't tell its currency shows none, so says none of it.
  const amountsShown = effective.findings.some((f) => f.amountsUnnamed) || effective.metrics.some((m) => m.status === "measured" && m.unit === "currency");
  const { note: currencyNote, ...money } = valueCurrency(calibration, intake?.hourlyCost);
  const value = buildValueModel(effective.findings, run, calibration.currency, intake?.hourlyCost, teamTime, { ...money, ...(currencyNote && amountsShown ? { note: currencyNote } : {}) });
  const added = addedByFinding(value);
  const survey = buildSurveyView(effective.metrics, team);
  const interviews = buildInterviewView(input.interviews, team, effective.metrics);
  const causes = causesOf(effective.metrics, team);
  const readiness = readinessOf(run, team, effective.metrics);
  // A re-check compares with its first health check, built the same way, overrides and all.
  let progress: Progress | null = null;
  let baselineRefused = 0;
  if (input.baseline) {
    const first = buildReport({ ...input.baseline, baseline: null });
    baselineRefused = first.refused.length;
    progress = compareWithBaseline(
      { runId: first.input.run.id, asOf: first.input.run.asOf, findings: first.teamFindings, scores: first.input.scores ?? [], overall: first.overall, value: first.value, limitsReadAt: limitsReadAt(first.input.run, first.input.limitsReadAt), ...(input.baseline.carried ? { carried: input.baseline.carried } : {}), metrics: first.input.metrics, ...(first.input.rules ? { rulesRun: first.input.rules.rulesRun } : {}) },
      { runId: run.id, asOf: run.asOf, findings: team, scores, overall, value, limitsReadAt: limitsReadAt(run, input.limitsReadAt), ownCalls: run.budget.callsMade, asRead: effective.findings, checkedByCode: checkedByCode(run) },
    );
    // Where the score-moved notes print, decided once, so the slide and the number check make the same room (DECISIONS.md 782, 786).
    const unscoredMoves = unscoredMovesOf(progress, input.baseline, team);
    if (unscoredMoves.length) progress = { ...progress, unscoredMoves };
    // Whether, and in which form, every page says our checks changed between the two runs (DECISIONS.md 786).
    const checksChanged = checksChangedOf(progress, input.baseline.run.ruleSetVersion, run.ruleSetVersion);
    if (checksChanged) progress = { ...progress, checksChanged };
    // What moved the score (DECISIONS.md 865), from the findings as read on both sides: an override moves no score. A
    // throw in the split leaves the comparison as it was before it, never the report without its documents.
    try {
      progress = { ...progress, attribution: attributionOf(progress, { findings: input.baseline.findings, scores: input.baseline.scores ?? [] }, { findings, overall }) };
    } catch {
      // Nothing said of what moved the score: every page reads as before 865.
    }
  }
  // Every compared figure comes from deals, which a set-up review never reads.
  const comparisons = isSetupReview(run) ? [] : compareRun({
    metrics: effective.metrics,
    scores,
    findings: effective.findings,
    industry: intake?.industry ?? null,
    headcountBand: intake?.headcountBand ?? null,
    period: quarterOf(run.analysisWindow.to),
    benchmark: input.benchmark ?? null,
  });
  const investment = buildInvestment(effective.metrics, intake, calibration.currency);
  // The findings and metrics as corrected, and no override rows: the data already
  // holds each corrected figure, so a row could only drop one, and a refused
  // finding is as read here as everywhere (DECISIONS.md 516).
  const dataset = buildDataset({
    findings: [...effective.findings, ...team],
    metrics: effective.metrics,
    manualSteps,
    scores,
    run,
    currency: calibration.currency,
    overrides: [],
    structural: STRUCTURE,
    // The org's stage and record type names, which the calibration's text writes with no marks (DECISIONS.md 764).
    orgNames: [...calibration.stages.map((s) => s.name), ...(calibration.scope.recordTypes === "all" ? [] : calibration.scope.recordTypes)],
    extraText: [
      { source: CALIBRATION, text: calibrationText(run, calibration, factsLines(input, effective.findings)) },
      // The customer's words and names, never ours: the digest's check reads no figure from them (DECISIONS.md 764).
      ...(intake && intakeText(intake) ? [{ source: INTAKE, text: intakeText(intake), org: true as const }] : []),
      // The cover's customer name, which can be a reference such as "ACME-02", and
      // the consultant's, which can read as a number ("Ten Eyck"). No section's scope includes it.
      { source: COVER, text: [intake?.customerName, run.customerRef, input.preparedBy].filter(Boolean).join("\n"), org: true as const },
      ...(overrides.length ? [{ source: OVERRIDES, text: overrideText(overrides) }] : []),
      // Each interview's words are what someone said, and can only be quoted as that (DECISIONS.md 183).
      ...(interviews ? interviewDatasetText(input.interviews ?? [], interviews) : []),
      // The working the raw notes print, so every figure a comparison shows traces to it.
      ...comparisons.map((c) => ({ source: comparisonId(c.metric.key), text: comparisonNotes(c).map((l) => l.text).join("\n") })),
      // The rules a re-check lists, by title. Code's own text, checked in the run it came from; no brief's scope includes it.
      ...(progress ? [{ source: PROGRESS, text: progressTitles(progress).join("\n") }] : []),
    ],
  });
  // A target's money facts, such as what's left of quota, are printed as money, so they're held as money (DECISIONS.md 369).
  for (const f of team) {
    for (const name of MONEY_FACTS[f.ruleId] ?? []) {
      const amount = f.facts[name];
      if (typeof amount === "number" && amount > 0) dataset.figures.push({ source: f.id, kind: "currency", value: amount, currency: calibration.currency });
    }
  }
  // The floors, and the half of a group a quartile range holds ("the middle half").
  dataset.figures.push(
    ...[OWN_RANGE_MIN, BENCHMARK_MIN_GROUP].map((value) => ({ source: COMPARISONS, kind: "number" as const, value })),
    ...[COMPARISONS, ...comparisons.map((c) => comparisonId(c.metric.key))].map((source) => ({ source, kind: "percent" as const, value: 50 })),
  );
  dataset.figures.push(...planFigures(buildPlan(team, added)), ...overallFigures(overall), ...valueFigures(value));
  if (progress) {
    dataset.figures.push(...progressFigures(progress).map((value) => ({ source: PROGRESS, kind: "number" as const, value })));
    dataset.figures.push(...worthFigures(progress).map((value) => ({ source: PROGRESS, kind: "currency" as const, value, currency: calibration.currency })));
    dataset.figures.push(...progressDays(progress).map((value) => ({ source: PROGRESS, kind: "duration" as const, value, unit: "day" })));
    dataset.figures.push(...progressPoints(progress).map((value) => ({ source: PROGRESS, kind: "points" as const, value })));
  }
  // What each area is worth, as its chapter in the full report says it, and the chapter's counts.
  for (const domain of new Set(team.map((f) => f.domain))) {
    dataset.figures.push(...chapterFigures(team.filter((f) => f.domain === domain)).map((value) => ({ source: CHAPTER, kind: "number" as const, value })));
    const worth = worthOf(value, new Set(team.filter((f) => f.domain === domain).map((f) => f.id)));
    if (worth > 0) dataset.figures.push({ source: VALUE_TOTAL, kind: "currency", value: worth, currency: calibration.currency });
  }
  // The survey's hours read as hours, and the working year and scales they're set against.
  if (teamTime) {
    const source = valueSource(TEAM_TIME_GROUP);
    dataset.figures.push(...[teamTime.hoursPerWeek, teamTime.users, WORKING_WEEKS].map((value) => ({ source, kind: "number" as const, value })), { source, kind: "duration", value: teamTime.hoursPerWeek, unit: "hour" }, { source, kind: "duration", value: WORKING_WEEKS, unit: "week" });
  }
  if (input.survey) {
    dataset.figures.push(...surveyHours(effective.metrics).map((value) => ({ source: SURVEY_SOURCE, kind: "duration" as const, value, unit: "hour" })));
    dataset.figures.push(...[MIN_RESPONSES, 5, 10, WORKING_WEEKS, ...surveyViewFigures(survey)].map((value) => ({ source: SURVEY_SOURCE, kind: "number" as const, value })), { source: SURVEY_SOURCE, kind: "duration", value: WORKING_WEEKS, unit: "week" }, { source: SURVEY_SOURCE, kind: "duration", value: REKEYING_AT, unit: "hour" });
  }
  if (interviews) dataset.figures.push(...interviewViewFigures(interviews).map((value) => ({ source: INTERVIEWS_SOURCE, kind: "number" as const, value })), { source: INTERVIEWS_SOURCE, kind: "duration", value: REKEYING_AT, unit: "hour" }, { source: INTERVIEWS_SOURCE, kind: "points", value: SHARE_POINTS }, { source: INTERVIEWS_SOURCE, kind: "percent", value: Math.round(COUNT_WITHIN_SHARE * 100) });
  // What fixing it is worth against what they pay, as the investment page says it.
  if (investment.annualCost.status === "measured" && investment.annualCost.value > 0 && value.total.expected > 0) {
    dataset.figures.push({ source: VALUE_TOTAL, kind: "ratio", value: Math.round((value.total.expected / investment.annualCost.value) * 10) / 10 });
  }
  // A gap is printed in points. The metric holds it as a plain stat, which can't back that unit.
  const drivers = effective.metrics.find((m) => m.id === WIN_DRIVERS);
  if (drivers?.status === "measured") {
    for (const [name, gap] of Object.entries(drivers.stats)) if (/Gap$/.test(name)) dataset.figures.push({ source: WIN_DRIVERS, kind: "points", value: gap });
  }
  // The customer's own total is the one investment figure no metric holds.
  if (investment.annualCost.status === "measured" && investment.annualCost.basis === "customer") {
    dataset.figures.push({ source: INVESTMENT_SOURCE, kind: "currency", value: investment.annualCost.value, currency: calibration.currency });
  }
  const briefs = new Map<string, SectionBrief>();
  const scopes = new Map<string, string[]>();
  const ranked = team.slice().sort(rankBy(added));
  const asStored = new Map(effective.findings.map((f) => [f.id, f]));
  const build = (output: ReportOutputKey, specs: Spec[]): BuiltOutput => record(run, output, specs, dataset, now, briefs, scopes);
  return {
    input,
    dataset,
    teamFindings: ranked,
    namedFindings: ranked.map((f) => asStored.get(f.id)!),
    added,
    metrics: effective.metrics,
    refused: effective.refused,
    baselineRefused,
    overall,
    value,
    progress,
    comparisons,
    investment,
    survey,
    interviews,
    causes,
    readiness,
    pathInsights: all.findings.filter((f) => f.ruleId === PATH_INSIGHTS_RULE),
    probabilityInsights: all.findings.filter((f) => f.ruleId === PROBABILITY_RULE),
    outputs: {
      raw_notes: build("raw_notes", noted(value.currencyNote, () => rawNotesSpecs(input, overall, comparisons, value, investment, effective.findings, effective.metrics, progress, survey, causes, interviews, readiness))),
      executive_summary: build("executive_summary", noted(value.currencyNote, () => executiveSpecs(input, team, effective.metrics, survey, interviews, added))),
      full_health_check: build("full_health_check", noted(value.currencyNote, () => fullSpecs(input, team, effective.metrics, survey, interviews, readiness, added))),
    },
    briefs,
    scopes,
  };
}

/**
 * The team survey's metrics exactly as `buildReport` made them for this report,
 * before any correction, for the run's stored metrics (DECISIONS.md 645). The
 * only code that makes them is `surveyMetrics`, called once above, so what a
 * run stores is what its documents print. None when the run has no survey.
 */
export function surveyMetricsOf(report: Pick<BuiltReport, "input">): Metric[] {
  return report.input.metrics.filter((m) => SURVEY_METRIC_IDS.includes(m.id));
}

/** The text of a section's current version. */
export function currentBody(built: BuiltOutput, key: string): string {
  const section = built.sections.find((s) => s.key === key);
  return built.versions.find((v) => v.id === section?.currentVersionId)?.body ?? "";
}
