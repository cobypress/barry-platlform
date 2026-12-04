import type { Extractor, SourceInfo } from "../extract/types.ts";
import type { Calibration, DateRange, RunScope, Effort, Evidence, Guard, ManualAnswer, ManualStep, Metric, RecommendationType, SegmentCheck, Subject, Value } from "../schemas/index.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { eng, said, type LiteralText, type Said } from "./org-words.ts";

type Severity = "critical" | "high" | "medium" | "low" | "info";
type Confidence = "high" | "medium" | "low";

/** The objects an action list can hold records of. */
export type ActionObject = "Opportunity" | "Lead" | "Contact" | "Account" | "SBQQ__Quote__c" | "Contract" | "User";

/**
 * The records an issue is about, for the action lists (roadmap Stage 4). Ids
 * only, with what's wrong in words that hold no name: the engine keeps these out
 * of the finding (rule 7) and joins each record's name in the worker.
 */
export type RecordList = {
  object: ActionObject;
  rows: Array<{ id: string; problem: string }>;
  /** What to do to each record. */
  fix: string;
  /**
   * When the rows are a part of the whole: how many there are, and how to find
   * the rest. `label` says what the part is when it isn't simply the first rows
   * in order of Salesforce id, such as two lists of which one stopped short.
   */
  part?: { total: number; rest: string; label?: string };
};

/**
 * Records a pass hands on for review, never as an issue (DECISIONS.md 780): ids only, each with its line in words
 * that hold no name, for the action list workbook's "For review" sheet. Never counted, ticketed, planned or sent on.
 */
export type ReviewList = { object: ActionObject; rows: Array<{ id: string; line: string }> };

export type IssueResult = {
  outcome: "issue";
  /** Tells apart several findings from one rule. Stable across runs. */
  key?: string;
  title: string;
  summary: string;
  recommendation: string;
  recommendationType: RecommendationType;
  /** What to say instead if a guard blocks a destructive recommendation. Required with guards. */
  blockedRecommendation?: string;
  /**
   * The finding is sized as a saving when it can be, so a reason it has no
   * figure (a price or time not agreed) gives way to the guards' reason when
   * they block it. Without this, a blocked finding keeps its own reason.
   */
  sizesASaving?: true;
  severity: Severity;
  confidence: Confidence;
  evidence: Evidence[];
  value: Value;
  effort: Effort;
  owner: string;
  dependencies?: string[];
  guards?: Guard[];
  segmentsChecked?: SegmentCheck[];
  subjects?: Subject[];
  facts?: Record<string, number>;
  manualStepIds?: string[];
  records?: RecordList;
};

export type PassResult = {
  outcome: "pass";
  key?: string;
  summary: string;
  evidence: Evidence[];
  segmentsChecked?: SegmentCheck[];
  /** The only way to pass without segments, and it has to give a reason. */
  segmentExemptReason?: string;
  facts?: Record<string, number>;
  manualStepIds?: string[];
  /** Only cur.stuck-in-stage version 4 (DECISIONS.md 780): its deals for the "For review" sheet. */
  review?: ReviewList;
};

export type NotMeasurableResult = {
  outcome: "not_measurable";
  key?: string;
  /** Our own title in place of the rule's, where the rule's would be untrue of this result (DECISIONS.md 910). Written with `said`. */
  title?: string;
  reason: string;
  evidence: Evidence[];
  manualStepIds?: string[];
};

export type RuleResult = IssueResult | PassResult | NotMeasurableResult;

export type ManualState = {
  step: ManualStep;
  status: ManualStep["status"];
  answer: ManualAnswer | null;
  evidence: Evidence;
};

export type EvidenceInput = { count?: number | null; dateRange?: DateRange | null; exclusions?: string[]; note?: string };

export type RuleContext = {
  calibration: Calibration;
  now: Date;
  window: DateRange;
  metrics: Metric[];
  pseudonyms: Pseudonymiser;
  /** The output of an extractor. */
  data<T>(extractor: Extractor<T>): T;
  /**
   * Whether an extractor no module owns was part of this run, such as the
   * code-lint step only a health check from the worker gets (DECISIONS.md 673).
   * Absent outside an analysis, where it reads as not.
   */
  ran?<T>(extractor: Extractor<T>): boolean;
  /** Complete unless the run is a set-up review, which reads no CRM records. */
  scope?: RunScope;
  /** Turns a source into evidence, stamped with this run's time. */
  ev(source: SourceInfo, input?: EvidenceInput): Evidence;
  /** Raises a manual step (once) and returns where it stands. */
  manual(key: string): ManualState;
  /** A user's token. Never put a real name in a finding. */
  userLabel(userId: string): string;
  /**
   * Records an assumption the current rule or metric leaned on, in words for
   * the report. The engine adds it to what that rule or metric gives, and caps
   * a finding's confidence at medium (DECISIONS.md 598). Absent outside a run.
   */
  assume?(note: string): void;
  /**
   * The same, for named metrics of the current builder only (DECISIONS.md 756): a
   * builder that makes many metrics says an assumption only on those it touches.
   * Inside a rule, as assume.
   */
  assumeOn?(metricIds: readonly string[], note: string): void;
  /** Says the current rule reads this metric, so it carries whatever the metric leaned on. */
  leanOn?(metricId: string): void;
};

export type Rule = {
  id: string;
  version: number;
  domain: string;
  title: string;
  /** Needs an extract that reads CRM records, so a set-up review leaves the rule out rather than report it not measurable. */
  records?: true;
  /**
   * Where the rule's subject is in Setup, as the menu's labels in order, for
   * the free scan (DECISIONS.md 623). Only for a rule whose subject is in that
   * one place in every org: never a guess, a URL, an id or a name the org chose.
   */
  where?: readonly string[];
  /**
   * A step no module owns that the rule runs beside, such as the code-lint step
   * (DECISIONS.md 673): a run without it doesn't run the rule at all, so the
   * digest never lists it as checked (DECISIONS.md 718).
   */
  onlyWith?: Extractor;
  /**
   * Whether this run's calibration gives the rule anything to compare. A rule
   * it says no to isn't run at all, so the digest never lists it as checked
   * (DECISIONS.md 718): an automatic run's calibration is the org's own stage
   * flags, so a check of one against the other has nothing to compare.
   */
  onlyIf?: (calibration: Calibration) => boolean;
  evaluate(ctx: RuleContext): RuleResult | RuleResult[];
};

export const notSized = (reason: string): Value => ({ kind: "not_sized", reason });

/**
 * "1 stage", "2 stages". Pass `many` where adding an s is wrong. Given literal
 * nouns it is a sentence of the engine's own words, which `said` takes
 * (DECISIONS.md 657); given a noun read at run time it is a plain string, which
 * `said` refuses, so a name the org chose can't pass as ours this way.
 */
// Two overloads, not one with an optional plural: an optional parameter's type takes in undefined, which `any` fits, so `many: any` passed.
export function plural<const O extends string>(n: number, one: O & LiteralText<O>): Said;
export function plural<const O extends string, const M extends string>(n: number, one: O & LiteralText<O>, many: M & LiteralText<M>): Said;
export function plural(n: number, one: string, many?: string): string;
export function plural(n: number, one: string, many = `${one}s`): string {
  // The first overload holds both nouns to literal types: the only words here are ours.
  return eng(`${n} ${n === 1 ? one : many}`);
}

/**
 * A sentence of said's with our own words written into its fixed text, as a
 * template literal holds them, and only numbers put in (DECISIONS.md 882). A
 * word put in as a value is looked up among the org's words, so an org whose
 * value is spelled "leads" would have our noun marked as its own; fixed text is
 * never looked up. Said records it in the open ledger, so a sentence that quotes
 * it takes its marks from there, none, whatever the org's store holds.
 */
function saidFixed(parts: readonly string[], ...numbers: number[]): Said {
  const strings = Object.assign([...parts], { raw: [...parts] }) as unknown as TemplateStringsArray;
  return said(strings, ...numbers);
}

/**
 * "12 leads is below the calibrated minimum of 30", or at 0 "There are no leads,
 * which is below the calibrated minimum of 30" (DECISIONS.md 879). Every reader
 * of the words (the kind, scoring's thin reason, the automatic run's "our
 * minimum", the printed-words pass) matches "is below the calibrated minimum of
 * M", so the zero form keeps that phrase whole. From 1 up the text and its marks
 * are what the templates wrote before, byte for byte. `things` is literal nouns
 * only, held to literal types as plural holds them, and written as our own text
 * (DECISIONS.md 882). The caller writes what follows, the full stop included.
 */
export function belowMinimum<const T extends string>(count: number, things: T & LiteralText<T>, minimum: number): Said;
export function belowMinimum(count: number, things: string, minimum: number): Said {
  return count === 0 ? saidFixed([`There are no ${things}, which is below the calibrated minimum of `, ""], minimum) : saidFixed(["", ` ${things} is below the calibrated minimum of `, ""], count, minimum);
}

/** As belowMinimum, for a fixed minimum of ours: "12 reports is below the 20 needed", or at 0 "There are no reports, which is below the 20 needed". */
export function belowNeeded<const T extends string>(count: number, things: T & LiteralText<T>, needed: number): Said;
export function belowNeeded(count: number, things: string, needed: number): Said {
  return count === 0 ? saidFixed([`There are no ${things}, which is below the `, " needed"], needed) : saidFixed(["", ` ${things} is below the `, " needed"], count, needed);
}

/** "Only 3 cases", or at 0 "No cases" (DECISIONS.md 879), for a sentence that goes on as it would after either. Literal nouns as plural takes them, written as our own text (882). */
export function onlyCount<const O extends string>(n: number, one: O & LiteralText<O>): Said;
export function onlyCount<const O extends string, const M extends string>(n: number, one: O & LiteralText<O>, many: M & LiteralText<M>): Said;
export function onlyCount(n: number, one: string, many = `${one}s`): Said {
  return n === 0 ? saidFixed([`No ${many}`]) : saidFixed(["Only ", ` ${n === 1 ? one : many}`], n);
}

/** Months in the readable year: a run window shorter than this cuts what the readable year holds. */
const YEAR_MONTHS = 12;

/**
 * The run window's months where it is shorter than a year, else null
 * (DECISIONS.md 898). The window starts analysisWindowMonths before the run
 * (engine/run.ts), and a set bounded by both it and the readable year (the
 * leads read, deals closed in the window) is bounded by the window then, so a
 * noun that says "in the last year" says "in the last N months". Only a
 * consultant's calibration sets one: an automatic run's window is 24 months.
 */
export function windowUnderYear(calibration: Pick<Calibration, "analysisWindowMonths">): number | null {
  return calibration.analysisWindowMonths < YEAR_MONTHS ? calibration.analysisWindowMonths : null;
}

/** A pct with one decimal place, for text. The exact figure stays in `facts`. */
export const pct = (part: number, whole: number): number => (whole === 0 ? 0 : Math.round((part / whole) * 1000) / 10);

export type Hotspot = { dimension: string; key: string; n: number; hits: number; rate: number };

export type SegmentedRate = {
  n: number;
  hits: number;
  rate: number;
  segmentsChecked: SegmentCheck[];
  hotspots: Hotspot[];
};

/**
 * Rule 4 as a helper: a rate overall and across each cut of the data, with the
 * segments that break a limit even when the total looks fine.
 */
export function segmentRate<R>(
  rows: R[],
  isHit: (row: R) => boolean,
  dimensions: Record<string, (row: R) => string>,
  options: { segmentLimit: number; minSegment: number },
): SegmentedRate {
  const hits = rows.filter(isHit).length;
  const segmentsChecked: SegmentCheck[] = [];
  const hotspots: Hotspot[] = [];
  for (const [dimension, keyOf] of Object.entries(dimensions)) {
    const groups = new Map<string, { n: number; hits: number }>();
    for (const row of rows) {
      const group = groups.get(keyOf(row)) ?? { n: 0, hits: 0 };
      group.n++;
      if (isHit(row)) group.hits++;
      groups.set(keyOf(row), group);
    }
    segmentsChecked.push({ dimension, segments: groups.size });
    for (const [key, group] of groups) {
      const rate = pct(group.hits, group.n);
      if (group.n >= options.minSegment && rate > options.segmentLimit) hotspots.push({ dimension, key, n: group.n, hits: group.hits, rate });
    }
  }
  hotspots.sort((a, b) => b.rate - a.rate || a.dimension.localeCompare(b.dimension) || a.key.localeCompare(b.key));
  return { n: rows.length, hits, rate: pct(hits, rows.length), segmentsChecked, hotspots };
}
