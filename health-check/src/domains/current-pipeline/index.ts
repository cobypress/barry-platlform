import { schemaExtractor } from "../../extract/configuration.ts";
import { named, aside } from "../../engine/named.ts";
import { quotasExtractor, quotasTooLargeNote, revenueForecastType } from "../../extract/forecast.ts";
import { nextStepsExtractor, opportunitiesExtractor, stagesExtractor } from "../../extract/opportunities.ts";
import { daysBefore } from "../../extract/types.ts";
import { usersExtractor } from "../../extract/users.ts";
import { belowMinimum, notSized, pct, plural, segmentRate, type NotMeasurableResult, type Rule, type RuleContext, type RuleResult } from "../../engine/rule.ts";
import { exposure } from "../data-quality/index.ts";
import { loadPipeline, type Deal } from "../historic-pipeline/cohort.ts";
import { potentialRevenue, SITUATIONS, type Situation } from "../historic-pipeline/potential.ts";
import { fiscalStartOf, median, pushesOf, quantile, segment } from "../historic-pipeline/metrics.ts";
import type { DateRange, Evidence, Metric } from "../../schemas/index.ts";
import type { DomainModule } from "../types.ts";
import { meanStat } from "../average.ts";
import { localDay, todayIn, zoneNote, zoneOf } from "../time-zone.ts";
import { daysSince, enteredCurrentStage, quarterBounds, stageEntries, stageRuns } from "./stages.ts";
import { deliveryOutlook, openStageMetrics, OUTLOOK_LABELS, retiredStages } from "./outlook.ts";
import { eng, joinSaid, org, said, type Said, word } from "../../engine/org-words.ts";
import { moneySaid } from "../../engine/said-forms.ts";

// Every title, summary, recommendation and reason is written with `said`, and
// every name the org chose (a stage, a record type, a team, a person's token)
// with `org`, so the digest can say which words are the org's (DECISIONS.md 655,
// 657). A reason passed on from an extract quotes Salesforce and stays plain.

/** What a deal with no amount counts as in open pipeline: its definition says "counts as zero" (DECISIONS.md 773). */
const NO_AMOUNT = 0;
const DOMAIN = "current_pipeline";
const MIN_SEGMENT = 10;
const STUCK_PERCENTILE = 0.75;
/** The same line as a percentage, the value "three quarters" is named with (DECISIONS.md 768). */
const STUCK_PCT = STUCK_PERCENTILE * 100;
const QUIET_DAYS = 30;
const REPEAT_PUSHES = 2;
const NEXT_STEP_LIMIT = 30;
const NEXT_STEP_SEGMENT_LIMIT = 60;
const ACCOUNT_SHARE_LIMIT = 25;
const REP_SHARE_LIMIT = 40;
const MIN_REPS = 3;
const MAX_BLANK_AMOUNT_SHARE = 20;
const COVERAGE_TARGET = 3;

type Ready = Extract<ReturnType<typeof loadPipeline>, { status: "ok" }>;

function openDeals(ctx: RuleContext | Omit<RuleContext, "metrics">): { data: Ready; deals: Deal[] } | NotMeasurableResult {
  const data = loadPipeline(ctx);
  if (data.status !== "ok") return { outcome: "not_measurable", reason: data.reason, evidence: data.evidence };
  if (data.unmapped.finalStages.length > 0) return { outcome: "not_measurable", reason: said`The calibration doesn't say whether these stages are open: ${joinSaid(data.unmapped.finalStages.map((s) => said`${org(s)}`), ", ")}.`, evidence: data.evidence };
  return { data, deals: data.deals.filter((d) => d.category === "open") };
}

const DIMENSION_WORDS = ["stage", "record type", "team", "rep"] as const;

/** A dimension's name in a sentence: one of the keys below is our own word; anything else is treated as the org's. */
const dimensionWords = (dimension: string) => DIMENSION_WORDS.find((k) => k === dimension) ?? org(dimension);

const dimensions = (ctx: RuleContext): Record<(typeof DIMENSION_WORDS)[number], (d: Deal) => string> => ({
  stage: (d) => d.StageName,
  "record type": (d) => d.RecordType ?? "No record type",
  team: (d) => d.team,
  rep: (d) => ctx.userLabel(d.OwnerId),
});

/** `problem` is an affected deal's line in the action list, in words that hold no name. */
export type Scoped =
  | {
      deals: Deal[];
      isHit: (d: Deal) => boolean;
      problem?: (d: Deal) => string;
      exclusions?: string[];
      evidence?: Evidence[];
      /** A sentence for the open deals left out of the count, so its figures add up to the open pipeline. */
      leftOut?: Said;
    }
  | { reason: string; evidence?: Evidence[] };

type ShareRule = {
  id: string;
  /** Defaults to current pipeline. Forecast rules share this shape. */
  domain?: string;
  title: string;
  /** Defaults to 1. */
  version?: number;
  totalLimit: number;
  segmentLimit: number;
  severity: "high" | "medium" | "low";
  scope: (ctx: RuleContext, data: Ready, open: Deal[]) => Scoped;
  /** Our own words, for the summary and the evidence's note; made from the run where its words depend on it (DECISIONS.md 898). */
  scopeLabel: Said | ((ctx: RuleContext) => Said);
  issueTitle: Said;
  sentence: (hits: number, n: number, rate: number, ctx: RuleContext) => Said;
  recommendation: Said;
  owner: string;
  /** True sizes the raw exposure. A situation sizes potential revenue at how often comparable deals still won. */
  sized: boolean | ((ctx: RuleContext, data: Ready) => Situation);
  /** What to do to each affected deal, for the action list. With the scope's `problem`, the issue lists its deals. */
  fix?: string;
};

// The shape every share-of-open-deals rule takes: scope, hit test, then the
// total and each segment against a limit, so a bad rep can't hide in a good total.
export function shareRule(options: ShareRule): Rule {
  return {
    id: options.id,
    version: options.version ?? 1,
    domain: options.domain ?? DOMAIN,
    title: options.title,
    evaluate(ctx): RuleResult | RuleResult[] {
      const loaded = openDeals(ctx);
      if ("outcome" in loaded) return loaded;
      const { data } = loaded;
      const scoped = options.scope(ctx, data, loaded.deals);
      const scopeLabel = typeof options.scopeLabel === "function" ? options.scopeLabel(ctx) : options.scopeLabel;
      const base = { ...data.evidence[0]!, dateRange: { from: ctx.window.to, to: ctx.window.to } };
      if ("reason" in scoped) return { outcome: "not_measurable", reason: scoped.reason, evidence: [{ ...base, count: null }, ...(scoped.evidence ?? [])] };
      const evidence: Evidence[] = [{ ...base, count: scoped.deals.length, exclusions: [...data.exclusions, ...(scoped.exclusions ?? [])], note: scopeLabel }, ...(scoped.evidence ?? [])];
      if (scoped.deals.length === 0) return { outcome: "pass", summary: said`There are no ${scopeLabel} to check.`, evidence, segmentExemptReason: "There are no deals to segment." };
      const result = segmentRate(scoped.deals, scoped.isHit, dimensions(ctx), { segmentLimit: options.segmentLimit, minSegment: MIN_SEGMENT });
      const overLimit = result.rate > options.totalLimit;
      const leftOut = scoped.leftOut ? said` ${scoped.leftOut}` : said``;
      if (!overLimit && result.hotspots.length === 0) {
        return { outcome: "pass", summary: named(said`Affected: ${result.hits} of ${result.n} ${scopeLabel} (${result.rate}%), with no segment above ${options.segmentLimit}%.${leftOut}`, { hits: result.hits, n: result.n, rate: [result.rate, "percent"], segmentLimit: [options.segmentLimit, "percent"] }), evidence, segmentsChecked: result.segmentsChecked, facts: { hits: result.hits, n: result.n, rate: result.rate } };
      }
      const worst = result.hotspots[0];
      // A segment's key is the org's: a stage, a record type, a team or a person's token.
      const hidden = !overLimit ? named(said` The total looks acceptable, but by ${dimensionWords(worst!.dimension)}, ${org(worst!.key)} is at ${worst!.rate}% (${worst!.hits} of ${worst!.n}).`, { worstPct: worst!.rate, worstHits: worst!.hits, worstN: worst!.n }) : worst ? named(said` Worst by ${dimensionWords(worst.dimension)}: ${org(worst.key)}, at ${worst.rate}%.`, { worstPct: worst.rate }) : said``;
      return {
        outcome: "issue",
        // Made once when the rule is declared, so said again here, in the analysis, whose ledger vouches for it.
        title: said`${options.issueTitle}`,
        summary: said`${options.sentence(result.hits, result.n, result.rate, ctx)}${leftOut}${hidden}`,
        recommendation: said`${options.recommendation}`,
        recommendationType: "change",
        severity: options.severity,
        confidence: "high",
        evidence,
        value:
          typeof options.sized === "function"
            ? potentialRevenue(ctx, data, scoped.deals.filter(scoped.isHit), () => (options.sized as (c: RuleContext, d: Ready) => Situation)(ctx, data))
            : options.sized
              ? exposure(ctx, scoped.deals.filter(scoped.isHit), data.multiCurrency, named(said`${result.hits} deals affected`, { hits: result.hits }))
              : notSized(said`This affects how far the pipeline can be trusted, which has no direct figure.`),
        effort: { size: "S" },
        owner: options.owner,
        segmentsChecked: result.segmentsChecked,
        subjects: result.hotspots.slice(0, 5).map((h) => ({ type: h.dimension, label: h.key })),
        facts: { hits: result.hits, n: result.n, rate: result.rate, ...(worst ? { worstSegmentRate: worst.rate } : {}) },
        ...(scoped.problem && options.fix ? { records: { object: "Opportunity" as const, rows: scoped.deals.filter(scoped.isHit).map((d) => ({ id: d.Id, problem: scoped.problem!(d) })), fix: options.fix } } : {}),
      };
    },
  };
}

/** How long won deals took in each stage, at the 75th percentile. A stage with too few won deals has no line. */
function stageLines(ctx: RuleContext, data: Ready): Map<string, number> {
  const byStage = new Map<string, number[]>();
  for (const deal of data.deals.filter((d) => d.category === "won")) {
    for (const run of stageRuns(deal)) {
      if (data.stages.categoryOf(run.stage) !== "open") continue;
      const days = byStage.get(run.stage);
      if (days) days.push(run.days);
      else byStage.set(run.stage, [run.days]);
    }
  }
  return new Map([...byStage].filter(([, days]) => days.length >= ctx.calibration.minSample).map(([stage, days]) => [stage, quantile(days, STUCK_PERCENTILE)]));
}

/** The open deals stuck-in-stage couldn't compare, in a sentence, or nothing when it compared them all. */
function leftOutSentence(noLine: number, noEntry: number): Said | undefined {
  const n = noLine + noEntry;
  if (n === 0) return undefined;
  const lead = named(said`${n === 1 ? "One more open deal" : said`${n} more open deals`} couldn't be compared`, { leftOut: n, noLine, noEntry });
  const line = (k: number) => said`${k === 1 ? "a stage" : "stages"} with too few won deals to set a line`;
  const entry = (k: number) => said`history that doesn't show when ${k === 1 ? "it" : "they"} entered ${k === 1 ? "its" : "their"} stage`;
  if (!noEntry) return said`${lead}, as ${n === 1 ? "it's" : "they're"} in ${line(n)}.`;
  if (!noLine) return said`${lead}, as ${n === 1 ? "it has" : "they have"} ${entry(n)}.`;
  return named(said`${lead}: ${noLine} in ${line(noLine)}, and ${noEntry} with ${entry(noEntry)}.`, { noLine, noEntry });
}

/**
 * Stuck-in-stage's pass with no deal to compare (DECISIONS.md 779): the scope's label doesn't fit "There are no … to
 * check." Made each time it is said, inside the analysis, so the sentence's marks are kept.
 */
const stuckNone = (): Said => said`There are no open deals we can compare with won deals in their stage.`;

const staleDeals = shareRule({
  id: "cur.stale-deals",
  version: 2,
  title: "Open deals with no movement and no activity",
  totalLimit: 25,
  segmentLimit: 50,
  severity: "high",
  scopeLabel: said`open deals`,
  scope(ctx, _data, open) {
    const cutoff = daysBefore(ctx.now, QUIET_DAYS);
    const day = localDay(cutoff, zoneOf(ctx));
    const moved = (d: Deal): boolean => {
      const entered = enteredCurrentStage(d) ?? new Date(d.CreatedDate);
      return entered >= cutoff;
    };
    return {
      deals: open,
      isHit: (d) => !moved(d) && (d.LastActivityDate === null || d.LastActivityDate < day),
      problem: (d) => `No stage change in ${QUIET_DAYS} days, and ${d.LastActivityDate ? `last activity ${d.LastActivityDate}` : "no activity logged"}`,
    };
  },
  // Titled by its test, as two other checks find quiet deals by theirs (night 3 reading pass, item 16).
  issueTitle: named(said`Open deals with no stage change or activity in ${QUIET_DAYS} days`, { quietDays: QUIET_DAYS }),
  sentence: (hits, n, rate) => named(said`Open deals with no stage change and no logged activity in ${QUIET_DAYS} days: ${hits} of ${n} (${rate}%).`, { quietDays: QUIET_DAYS }),
  recommendation: said`Check that activity is being captured, then re-engage these deals or close them.`,
  owner: "Head of sales",
  sized: (_ctx, data) => SITUATIONS.inStageFor(QUIET_DAYS, data),
  fix: "Re-engage the customer and log it, or close the deal",
});

const repeatedPushes = shareRule({
  id: "cur.close-date-pushes",
  title: "Open deals whose close date keeps moving",
  totalLimit: 15,
  segmentLimit: 40,
  severity: "medium",
  scopeLabel: said`open deals with stage history`,
  scope(ctx, _data, open) {
    const fiscal = fiscalStartOf(ctx);
    const deals = open.filter((d) => d.history.length > 0);
    const noHistory = open.length - deals.length;
    return { deals, isHit: (d) => pushesOf(d, fiscal).length >= REPEAT_PUSHES, problem: (d) => `Close date moved later ${pushesOf(d, fiscal).length} times`, exclusions: noHistory ? [named(said`${plural(noHistory, "deal")} with no stage history`, { noHistory })] : [] };
  },
  issueTitle: said`Close dates are being pushed again and again`,
  sentence: (hits, n, rate) => named(said`Open deals whose close date has moved later ${REPEAT_PUSHES} or more times: ${hits} of ${n} (${rate}%). A date that keeps moving usually means the deal isn't really on track.`, { repeatPushes: REPEAT_PUSHES, hits, n, rate: [rate, "percent"] }),
  recommendation: said`Treat a second push as a trigger for a manager to review the deal.`,
  owner: "Head of sales",
  sized: true,
  fix: "Have a manager review it and agree a date the customer has confirmed",
});

const missingNextSteps = shareRule({
  id: "cur.missing-next-steps",
  title: "Open deals with no next step",
  totalLimit: NEXT_STEP_LIMIT,
  segmentLimit: NEXT_STEP_SEGMENT_LIMIT,
  severity: "medium",
  scopeLabel: said`open deals`,
  scope(ctx, _data, open) {
    const steps = ctx.data(nextStepsExtractor);
    if (steps.status !== "ok") return { reason: `Next steps couldn't be read: ${steps.reason}`, evidence: [ctx.ev(steps.source, { count: null })] };
    const filled = new Set(steps.data);
    return { deals: open, isHit: (d) => !filled.has(d.Id), problem: () => "Next step is empty", evidence: [ctx.ev(steps.source, { count: steps.data.length, note: "Read as filled or empty only. The text itself is never fetched" })] };
  },
  issueTitle: said`Deals are missing a next step`,
  sentence: (hits, n, rate) => named(said`Open deals with an empty next step: ${hits} of ${n} (${rate}%).`, { hits, n, rate: [rate, "percent"] }),
  recommendation: said`Make a next step part of how a deal stays in the forecast, and check it in pipeline reviews.`,
  owner: "Head of sales",
  sized: false,
  fix: "Write the next step, with a date",
});

function concentrationRule(options: { id: string; title: string; limit: number; keyOf: (d: Deal) => string | null | undefined; subject: "account" | "rep"; labelOf: (ctx: RuleContext, key: string) => string; minKeys: number; issueTitle: Said; sentence: (share: number) => Said; recommendation: Said }): Rule {
  return {
    id: options.id,
    version: 1,
    domain: DOMAIN,
    title: options.title,
    evaluate(ctx): RuleResult | RuleResult[] {
      const loaded = openDeals(ctx);
      if ("outcome" in loaded) return loaded;
      const { data, deals } = loaded;
      if (data.multiCurrency) return { outcome: "not_measurable", reason: said`The org is multi-currency, and amounts can't be added until historic rates are supplied.`, evidence: data.evidence };
      const blank = deals.filter((d) => d.Amount === null).length;
      if (pct(blank, deals.length) > MAX_BLANK_AMOUNT_SHARE) return { outcome: "not_measurable", reason: named(said`${blank} of ${deals.length} open deals have no amount, so shares of the total would mislead.`, { blank, deals: deals.length }), evidence: data.evidence };
      const byKey = new Map<string, number>();
      let unkeyed = 0;
      for (const deal of deals) {
        const key = options.keyOf(deal);
        if (!key) unkeyed++;
        else byKey.set(key, (byKey.get(key) ?? 0) + (deal.Amount ?? 0));
      }
      const total = [...byKey.values()].reduce((a, b) => a + b, 0);
      const exclusions = [...data.exclusions, ...(blank ? [named(said`${plural(blank, "deal")} with no amount`, { blank })] : []), ...(unkeyed ? [named(said`${plural(unkeyed, "deal")} with no ${options.subject}`, { unkeyed })] : [])];
      const evidence = [{ ...data.evidence[0]!, count: deals.length, dateRange: { from: ctx.window.to, to: ctx.window.to }, exclusions, note: "Open deals" }];
      if (total === 0) return { outcome: "not_measurable", reason: said`Open deals have no amounts to compare.`, evidence };
      if (byKey.size < options.minKeys) return { outcome: "not_measurable", reason: named(said`Only ${plural(byKey.size, options.subject)} ${byKey.size === 1 ? "holds" : "hold"} open pipeline, so a share means little.`, { size: byKey.size }), evidence };
      const [top, amount] = [...byKey].sort(([ka, a], [kb, b]) => b - a || ka.localeCompare(kb))[0]!;
      const share = pct(amount, total);
      const segments = [{ dimension: options.subject, segments: byKey.size }];
      // The one account or rep the finding is about: "one account holds…" counts them (DECISIONS.md 773).
      const subjects = [{ type: options.subject, label: options.labelOf(ctx, top) }];
      if (share <= options.limit) return { outcome: "pass", summary: named(said`The largest ${options.subject} holds ${share}% of open pipeline, at or under our working limit of ${options.limit}%.`, { limitPct: options.limit }), evidence, segmentsChecked: segments, facts: { share } };
      return {
        outcome: "issue",
        // Made once when the rule is declared, so said again here, in the analysis, whose ledger vouches for it.
        title: named(said`${options.issueTitle}`, { holders: subjects.length }),
        summary: named(options.sentence(share), { holders: subjects.length }),
        recommendation: said`${options.recommendation}`,
        recommendationType: "investigate",
        severity: "medium",
        confidence: "high",
        evidence,
        value: { kind: "revenue", amount: Math.round(amount), unit: ctx.calibration.currency, period: "open pipeline today", assumptions: [said`The Amount on open deals for the largest ${options.subject}: exposure, not expected loss`, named(said`${options.limit}% is our working limit, not a Salesforce figure`, { limit: [options.limit, "percent"] })] },
        effort: { size: "M" },
        owner: "Head of sales",
        segmentsChecked: segments,
        subjects,
        facts: { share, limit: options.limit, keys: byKey.size },
      };
    },
  };
}

const accountConcentration = concentrationRule({
  id: "cur.account-concentration",
  // The check's name, which a pass carries: "one" names no count (DECISIONS.md 773).
  title: aside("Open pipeline resting on one account", "one"),
  limit: ACCOUNT_SHARE_LIMIT,
  keyOf: (d) => d.AccountId,
  subject: "account",
  // The account's name isn't read, so the token restores to its id for the consultant to look up.
  labelOf: (ctx, key) => ctx.pseudonyms.label("account", key, key),
  minKeys: 2,
  issueTitle: said`Too much of your pipeline rests on ${word("one")} account`,
  sentence: (share) => named(said`${word("One")} account holds ${share}% of open pipeline. If that relationship stalls, the number goes with it.`, { share: [share, "percent"] }),
  recommendation: said`Check how much of this is real, then build pipeline elsewhere so ${word("one")} account can't decide the quarter.`,
});

const repConcentration = concentrationRule({
  id: "cur.rep-concentration",
  title: aside("Open pipeline resting on one rep", "one"),
  limit: REP_SHARE_LIMIT,
  keyOf: (d) => d.OwnerId,
  subject: "rep",
  labelOf: (ctx, key) => ctx.userLabel(key),
  minKeys: MIN_REPS,
  issueTitle: said`Too much of your pipeline rests on ${word("one")} rep`,
  sentence: (share) => named(said`${word("One")} rep holds ${share}% of open pipeline, so an absence or a departure would leave a large gap.`, { share: [share, "percent"] }),
  recommendation: said`Check the territory split, and make sure someone else knows these deals.`,
});

type Coverage = { coverage: number; quota: number; won: number; remaining: number; open: number; quarter: DateRange; reps: Array<{ owner: string; quota: number; won: number; open: number }> };

/** Open pipeline closing this fiscal quarter against what's left of quota, for the people who own deals. */
export function coverageOf(ctx: RuleContext | Omit<RuleContext, "metrics">, deals: Deal[]): Coverage | { reason: string; evidence: Evidence[] } {
  const { source } = ctx.calibration.targets;
  const { quotas, types } = ctx.data(quotasExtractor);
  const noTarget = [ctx.ev(quotas.source, { count: null })];
  // "None" is the console's preselected answer, so it may be a default nobody
  // chose: we ask for targets rather than report the org has none (DECISIONS.md 627).
  if (source === "none") return { reason: said`No targets were given in the calibration. Tell us your targets to see pipeline coverage.`, evidence: noTarget };
  if (source !== "forecasting_quota") return { reason: said`The calibration keeps targets in ${source === "custom_object" ? "a custom object" : "a spreadsheet"}, and we don't read that yet.`, evidence: noTarget };
  if (types.status !== "ok") return { reason: `Forecast types couldn't be read: ${types.reason}`, evidence: [ctx.ev(types.source, { count: null })] };
  if (quotas.status !== "ok") return { reason: `Quotas couldn't be read: ${quotas.reason}`, evidence: noTarget };
  const type = revenueForecastType(types.data);
  // Quotas belong to a revenue forecast type, so with none active the calibration's answer can't be right as given.
  if ("switchedOff" in type) return { reason: said`The calibration keeps targets in Forecasting quotas, but no revenue forecast type is active, so there is no quota to read. Tell us where targets are kept.`, evidence: noTarget };
  if ("reason" in type) return { reason: type.reason, evidence: noTarget };
  const fiscal = fiscalStartOf(ctx);
  if (!fiscal) return { reason: said`The org's fiscal year couldn't be read, and the calibration doesn't set ${word("one")}.`, evidence: noTarget };

  const today = todayIn(ctx);
  const quarter = quarterBounds(new Date(`${today}T00:00:00Z`), fiscal);
  const data = loadPipeline(ctx);
  const everyone = data.status === "ok" ? data.deals : deals;
  const owners = new Set(everyone.filter((d) => d.category === "open" || d.category === "won").map((d) => d.OwnerId));
  const reps = new Map<string, number>();
  // A quota whose amount couldn't be a real figure was read as none (DECISIONS.md 919), and is counted here to be said.
  let tooLarge = 0;
  // Only people who own deals: a manager's quota is the sum of the team's, and
  // adding it in would double the target.
  for (const quota of quotas.data) {
    if (quota.ForecastingTypeId !== type.id || quota.StartDate < quarter.from || quota.StartDate > quarter.to || !owners.has(quota.QuotaOwnerId)) continue;
    if (quota.QuotaAmountTooLarge) tooLarge++;
    if (quota.QuotaAmount === null) continue;
    reps.set(quota.QuotaOwnerId, (reps.get(quota.QuotaOwnerId) ?? 0) + quota.QuotaAmount);
  }
  const tooLargeNote = quotasTooLargeNote(tooLarge);
  // The quarter's first day is worked out from the as-of day and the fiscal year, so it is filed with each sentence (DECISIONS.md 921).
  const quarterStart = [quarter.from, "date"] as const;
  // "Has no quota" would be untrue of an owner whose quota is there but can't be a real figure, so that case has its own words.
  if (reps.size === 0) return { reason: tooLargeNote ? joinSaid([named(said`No deal owner has a revenue quota we can use for the quarter starting ${eng(quarter.from)}.`, { quarterStart }), tooLargeNote], " ") : named(said`No deal owner has a revenue quota for the quarter starting ${eng(quarter.from)}.`, { quarterStart }), evidence: noTarget };
  // With one left out, a total of zero isn't the org's quota: nothing is set against it, and no reader says the quota is zero or covered.
  if (tooLargeNote && [...reps.values()].reduce((sum, q) => sum + q, 0) === 0) return { reason: joinSaid([named(said`The revenue quotas we can use for the quarter starting ${eng(quarter.from)} set no target to measure against.`, { quarterStart }), tooLargeNote], " "), evidence: noTarget };
  // Every quota in scope is summed, so each one left out changed the figure, even beside another of the same owner's.
  if (tooLargeNote) ctx.assume?.(tooLargeNote);
  const inQuarter = (day: string): boolean => day >= quarter.from && day <= quarter.to;
  const rows = [...reps].map(([owner, quota]) => ({
    owner,
    quota,
    won: everyone.filter((d) => d.OwnerId === owner && d.category === "won" && inQuarter(d.closedDay)).reduce((sum, d) => sum + (d.Amount ?? 0), 0),
    open: deals.filter((d) => d.OwnerId === owner && d.CloseDate >= today && inQuarter(d.CloseDate)).reduce((sum, d) => sum + (d.Amount ?? 0), 0),
  }));
  const quota = rows.reduce((sum, r) => sum + r.quota, 0);
  const won = rows.reduce((sum, r) => sum + r.won, 0);
  const open = rows.reduce((sum, r) => sum + r.open, 0);
  const remaining = quota - won;
  return { coverage: remaining > 0 ? Math.round((open / remaining) * 100) / 100 : Infinity, quota, won, remaining, open, quarter, reps: rows };
}

const coverage: Rule = {
  id: "cur.coverage",
  version: 1,
  domain: DOMAIN,
  title: "Pipeline coverage against quota",
  evaluate(ctx): RuleResult | RuleResult[] {
    const loaded = openDeals(ctx);
    if ("outcome" in loaded) return loaded;
    if (loaded.data.multiCurrency) return { outcome: "not_measurable", reason: said`The org is multi-currency, and amounts can't be added until historic rates are supplied.`, evidence: loaded.data.evidence };
    const result = coverageOf(ctx, loaded.deals);
    if ("reason" in result) return { outcome: "not_measurable", reason: result.reason, evidence: result.evidence };
    const { quotas } = ctx.data(quotasExtractor);
    const evidence = [ctx.ev(quotas.source, { count: result.reps.length, dateRange: result.quarter, exclusions: ["Quotas held by people who own no deals, because a manager's quota repeats the team's", "Open deals closing outside this quarter or already past their close date"] }), { ...loaded.data.evidence[0]!, count: loaded.deals.length }];
    const segments = [{ dimension: "rep", segments: result.reps.length }];
    const facts = { quota: result.quota, won: result.won, remaining: result.remaining, openThisQuarter: result.open };
    if (result.remaining <= 0) return { outcome: "pass", summary: named(said`Won deals have already covered this quarter's quota of ${result.quota}.`, { quota: result.quota }), evidence, segmentsChecked: segments, facts };
    const low = result.reps.filter((r) => r.quota > r.won && r.open / (r.quota - r.won) < COVERAGE_TARGET).sort((a, b) => a.open / (a.quota - a.won) - b.open / (b.quota - b.won) || a.owner.localeCompare(b.owner));
    if (result.coverage >= COVERAGE_TARGET && low.length === 0) {
      return { outcome: "pass", summary: named(said`Coverage is ${result.coverage} times what's left of quota this quarter, at or above our working target of ${COVERAGE_TARGET}.`, { coverage: [result.coverage, "ratio"], coverageTarget: [COVERAGE_TARGET, "ratio"] }), evidence, segmentsChecked: segments, facts: { ...facts, coverage: result.coverage } };
    }
    const shortfall = Math.max(0, Math.round(result.remaining * COVERAGE_TARGET - result.open));
    return {
      outcome: "issue",
      title: said`There isn't enough pipeline to cover this quarter's quota`,
      summary: named(said`Open pipeline closing this quarter is ${result.coverage} times what's left of quota, against our working target of ${COVERAGE_TARGET}. Quota ${moneySaid(result.quota, ctx.calibration.currency)}, won ${moneySaid(result.won, ctx.calibration.currency)}, open ${moneySaid(result.open, ctx.calibration.currency)}.`, { coverage: [result.coverage, "ratio"], coverageTarget: [COVERAGE_TARGET, "ratio"], quota: [result.quota, "money"], won: [result.won, "money"], open: [result.open, "money"] }),
      recommendation: said`Decide this month whether to build more pipeline or reset the number. Coverage can't be fixed in the last weeks of ${word("a quarter")}.`,
      recommendationType: "investigate",
      severity: result.coverage < COVERAGE_TARGET / 2 ? "high" : "medium",
      confidence: "medium",
      evidence,
      value: { kind: "revenue", amount: shortfall, unit: ctx.calibration.currency, period: said`more pipeline needed for the quarter starting ${eng(result.quarter.from)}`, assumptions: [named(said`A target of ${COVERAGE_TARGET} times the remaining quota, which is our working figure`, { coverageTarget: [COVERAGE_TARGET, "ratio"] }), said`Quota comes from Collaborative Forecasts, for people who own deals`, said`Open pipeline in the quarter is taken at full Amount, with no stage weighting`] },
      // The decision is the small part, and it's the urgent part. Building pipeline afterwards is the dependency.
      effort: { size: "S" },
      owner: "Head of sales",
      dependencies: ["Building pipeline, if that's the decision, is a larger piece of work"],
      segmentsChecked: segments,
      subjects: low.slice(0, 5).map((r) => ({ type: "rep", label: ctx.userLabel(r.owner) })),
      facts: { ...facts, coverage: result.coverage, target: COVERAGE_TARGET, shortfall },
    };
  },
};

type Ctx = Omit<RuleContext, "metrics">;

function currentMetrics(ctx: Ctx): Metric[] {
  const loaded = openDeals(ctx);
  const definitions = {
    count: { id: "current.open_deals", domain: DOMAIN, label: "Open deals", unit: "count" as const, definition: "Deals in a stage the calibration calls open, today." },
    value: { id: "current.open_pipeline", domain: DOMAIN, label: "Open pipeline", unit: "currency" as const, definition: named("Total Amount of open deals today. A deal with no amount counts as zero.", { countedAs: NO_AMOUNT }) },
    age: { id: "current.median_days_in_stage", domain: DOMAIN, label: "Days in current stage", unit: "days" as const, definition: "Median days open deals have been in their current stage." },
  };
  const shared = { exclusions: [] as string[], assumptions: [zoneNote(ctx)] };
  if ("outcome" in loaded) return [...Object.values(definitions), ...OUTLOOK_LABELS.map((m) => ({ ...m, domain: DOMAIN }))].map((d) => ({ ...d, ...shared, evidence: loaded.evidence, status: "not_measurable", reason: loaded.reason }));
  const { data, deals } = loaded;
  const today = { from: ctx.window.to, to: ctx.window.to };
  const evidence = [{ ...data.evidence[0]!, count: deals.length, dateRange: today }];
  const common = { ...shared, exclusions: data.exclusions, evidence };
  const { minSample } = ctx.calibration;
  const dims: Record<string, (d: Deal) => string> = { stage: (d) => d.StageName, "record type": (d) => d.RecordType ?? "No record type", team: (d) => d.team, rep: (d) => ctx.userLabel(d.OwnerId) };
  const rest = { dateRange: today, series: [], stats: {}, segmentExemptReason: deals.length === 0 ? "There are no open deals." : null };
  const metrics: Metric[] = [{ ...definitions.count, ...common, status: "measured", value: deals.length, n: deals.length, segments: [...segment(deals, dims, 1, (group) => group.length), ...retiredStages(ctx, deals)], ...rest }];
  if (data.multiCurrency) metrics.push({ ...definitions.value, ...common, status: "not_measurable", reason: "The org is multi-currency, and amounts can't be added until historic rates are supplied." });
  else {
    const total = (group: Deal[]): number => Math.round(group.reduce((sum, d) => sum + (d.Amount ?? NO_AMOUNT), 0));
    metrics.push({ ...definitions.value, ...common, status: "measured", value: total(deals), n: deals.length, segments: segment(deals, dims, 1, total), ...rest });
  }
  const placed = deals.filter((d) => enteredCurrentStage(d));
  const days = (d: Deal): number => daysSince(enteredCurrentStage(d)!, ctx.now);
  const round = (n: number): number => Math.round(n * 10) / 10;
  if (placed.length < minSample) metrics.push({ ...definitions.age, ...common, status: "not_measurable", reason: named(said`${belowMinimum(placed.length, "open deals with stage history", minSample)}.`, { placed: placed.length, minSample }) });
  else metrics.push({ ...definitions.age, ...common, status: "measured", value: round(median(placed.map(days))), n: placed.length, segments: segment(placed, dims, minSample, (group) => round(median(group.map(days)))), ...rest, stats: meanStat(placed.map(days)) });
  metrics.push(...openStageMetrics(ctx, data, deals, evidence), ...deliveryOutlook(ctx, data, deals, evidence));
  return metrics;
}


/**
 * cur.stuck-in-stage, version 4 (DECISIONS.md 778, the check since 781): version 2's line and count, shown and never
 * scored. A snapshot of open deals over-samples long stays (777), so the share past the line says nothing on its own
 * about a problem. Always a pass the score leaves out (UNSCORED_VERSIONS in scoring.ts): never an issue, never scored,
 * never counted in an area's coverage nor as a pass that reflects well; its figure and its own words, and its deals
 * on the action list workbook's "For review" sheet (780).
 */
const stuckInStage: Rule = {
  id: "cur.stuck-in-stage",
  version: 4,
  domain: DOMAIN,
  title: "Open deals that have waited longest in their stage",
  evaluate(ctx): RuleResult | RuleResult[] {
    const loaded = openDeals(ctx);
    if ("outcome" in loaded) return loaded;
    const { data, deals: open } = loaded;
    const base = { ...data.evidence[0]!, dateRange: { from: ctx.window.to, to: ctx.window.to } };
    const lines = stageLines(ctx, data);
    if (lines.size === 0) return { outcome: "not_measurable", reason: named(said`No open stage has ${ctx.calibration.minSample} won deals to compare with.`, { minSample: ctx.calibration.minSample }), evidence: [{ ...base, count: null }] };
    const deals = open.filter((d) => lines.has(d.StageName) && enteredCurrentStage(d));
    const noLine = open.filter((d) => !lines.has(d.StageName)).length;
    const noEntry = open.filter((d) => lines.has(d.StageName) && !enteredCurrentStage(d)).length;
    const exclusions = [...(noLine ? [named(said`${plural(noLine, "deal")} in stages with too few won deals to compare`, { noLine })] : []), ...(noEntry ? [named(said`${plural(noEntry, "deal")} whose history doesn't show when they entered this stage`, { noEntry })] : [])];
    const evidence: Evidence[] = [{ ...base, count: deals.length, exclusions: [...data.exclusions, ...exclusions], note: said`open deals with a stage to compare` }];
    const left = leftOutSentence(noLine, noEntry);
    const leftOut = left ? said` ${left}` : said``;
    if (deals.length === 0) return { outcome: "pass", summary: stuckNone(), evidence, segmentExemptReason: "There are no deals to segment." };
    const days = (d: Deal): number => daysSince(enteredCurrentStage(d)!, ctx.now);
    const isPast = (d: Deal): boolean => days(d) > lines.get(d.StageName)!;
    // Every segment of ten or more, read for the facts as version 2 read them.
    const read = segmentRate(deals, isPast, dimensions(ctx), { segmentLimit: -Infinity, minSegment: MIN_SEGMENT });
    const facts = { hits: read.hits, n: read.n, rate: read.rate, wonLineRate: read.rate, ...(read.hotspots[0] ? { wonLineWorstSegmentRate: read.hotspots[0].rate } : {}) };
    // "About": the line is a percentile of won deals' stays, read between two of them.
    const lead = named(said`Open deals that have been in their stage longer than about three quarters of won deals stayed there: ${read.hits} of ${read.n} (${read.rate}%).`, { wonWithinPct: STUCK_PCT, hits: read.hits, n: read.n, rate: [read.rate, "percent"] });
    // Always a pass (DECISIONS.md 778, option (a)): it never asserts a fault, so it is no issue in any count, list, plan,
    // ticket file, alert or comparison, and carries no deal list. Its own words say what the figure can't show.
    const note = read.hits > 0 ? said` Some open deals are usually past this point, because the deals still open at any moment tend to be the slower ones. Whether this share is a problem depends on what is normal for these stages, which we can't tell from it.` : said``;
    // The deals past the line, for the workbook's "For review" sheet (DECISIONS.md 780), never an issue's list, each
    // deal's time against its line as reviewTimes says them. The line is the owner's approved wording, 27 November 2026.
    const rows = reviewRows(deals.filter(isPast), days, (d) => lines.get(d.StageName)!);
    const review = rows.length ? { review: { object: "Opportunity" as const, rows } } : {};
    return { outcome: "pass", summary: said`${lead}${leftOut}${note}`, evidence, segmentsChecked: read.segmentsChecked, facts, ...review };
  },
};

/** A figure on the "For review" sheet with its unit: en-GB thousands separators, one decimal at most, "1 hour" and "1 day". */
const reviewFigure = (x: number, hours: boolean): string => `${x.toLocaleString("en-GB", { maximumFractionDigits: 1 })} ${hours ? (x === 1 ? "hour" : "hours") : x === 1 ? "day" : "days"}`;

/**
 * A deal's time in its stage and its stage's line, both in days, as the "For review" sheet says them (DECISIONS.md 780,
 * 782), and whether they read apart. The line is rounded up, so "ended within" stays true: in whole hours under a day
 * and never 0 (under an hour it is 1 hour, as 776's lines are), in days to one decimal otherwise. The deal's time is
 * rounded down: in days to one decimal once it is a day or more, even where the line is in hours (never "1488 hours"),
 * in whole hours under a day. They read apart only where the deal's, as printed, is longer than the line's, as printed,
 * compared in one unit: hours where either is said in hours.
 */
export function reviewTimes(dealDays: number, lineDays: number): { time: string; line: string; apart: boolean } {
  const lineInHours = lineDays < 1;
  const line = lineInHours ? Math.max(1, Math.ceil(lineDays * 24)) : Math.ceil(lineDays * 10) / 10;
  const timeInHours = dealDays < 1;
  const time = timeInHours ? Math.floor(dealDays * 24) : Math.floor(dealDays * 10) / 10;
  const inHours = (x: number, hours: boolean): number => (hours ? x : x * 24);
  const apart = lineInHours || timeInHours ? inHours(time, timeInHours) > inHours(line, lineInHours) : time > line;
  return { time: reviewFigure(time, timeInHours), line: reviewFigure(line, lineInHours), apart };
}

/** The "For review" sheet's rows: each deal past its line whose time reads apart from the line, in the approved words. */
export const reviewRows = <D extends { Id: string; StageName: string }>(deals: D[], days: (d: D) => number, line: (d: D) => number): Array<{ id: string; line: string }> =>
  deals.flatMap((d) => {
    const t = reviewTimes(days(d), line(d));
    return t.apart ? [{ id: d.Id, line: stuckLine(d.StageName, t.time, t.line) }] : [];
  });

/** A deal's line on the "For review" sheet, as the owner approved it on 27 November 2026 (DECISIONS.md 780). */
export const stuckLine = (stage: string, time: string, line: string): string => `In ${stage} for ${time}, where about three quarters of won deals' stays there ended within ${line}`;

export const currentPipelineModule: DomainModule = {
  id: DOMAIN,
  cloud: "sales",
  label: "Current pipeline",
  extractors: [schemaExtractor, usersExtractor, stagesExtractor, opportunitiesExtractor, nextStepsExtractor, quotasExtractor],
  metrics: [currentMetrics],
  rules: [stuckInStage, staleDeals, repeatedPushes, missingNextSteps, accountConcentration, repConcentration, coverage],
};
