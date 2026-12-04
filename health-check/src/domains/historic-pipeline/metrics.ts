import type { RuleContext } from "../../engine/rule.ts";
import { named } from "../../engine/named.ts";
import { eng, joinSaid, org, passedOn, said, type Said } from "../../engine/org-words.ts";
import { belowMinimum, pct } from "../../engine/rule.ts";
import { orgExtractor } from "../../extract/configuration.ts";
import type { DateRange, Evidence, Metric, MetricSegment, SeriesPoint } from "../../schemas/index.ts";
import { meanStat, partMean } from "../average.ts";
import { localDay, zoneNote, zoneOf } from "../time-zone.ts";
import { loadPipeline, unorderedReason, unsplitLostReason, type Deal, type HistoryAnalysis, type PipelineData } from "./cohort.ts";

type Ctx = Omit<RuleContext, "metrics">;
type Ready = Extract<PipelineData, { status: "ok" }>;

/** What a deal with no amount counts as in a win rate by value: "count as zero" says it, and is named with it (DECISIONS.md 773). */
const NO_AMOUNT = 0;
const DAY = 86_400_000;
const DOMAIN = "historic_pipeline";
export const SEGMENT_NOTE = "Sample below the calibrated minimum";
export const MAX_MISSING_AMOUNT_PCT = 20;
const MAX_MISSING_HISTORY_PCT = 20;

export function median(values: number[]): number {
  return quantile(values, 0.5);
}

/** Linear interpolation between ranks, the same method as Excel's PERCENTILE.INC. */
export function quantile(values: number[], q: number): number {
  if (values.length === 0) return NaN;
  const sorted = [...values].sort((a, b) => a - b);
  const position = (sorted.length - 1) * q;
  const low = Math.floor(position);
  const high = Math.ceil(position);
  return sorted[low]! + (sorted[high]! - sorted[low]!) * (position - low);
}

export const round1 = (n: number): number => Math.round(n * 10) / 10;

export function groupBy<R>(rows: R[], keyOf: (row: R) => string): Map<string, R[]> {
  const groups = new Map<string, R[]>();
  for (const row of rows) {
    const key = keyOf(row);
    const group = groups.get(key);
    if (group) group.push(row);
    else groups.set(key, [row]);
  }
  return groups;
}

export function fiscalQuarter(date: Date, startMonth: number): string {
  const offset = (date.getUTCMonth() + 1 - startMonth + 12) % 12;
  const quarter = Math.floor(offset / 3) + 1;
  // Fiscal year is named for the calendar year it ends in, as Salesforce does by default.
  const year = date.getUTCFullYear() + (startMonth > 1 && date.getUTCMonth() + 1 >= startMonth ? 1 : 0);
  return `FY${year}-Q${quarter}`;
}

export const closedInWindow = (d: Deal, window: DateRange): boolean => d.closedDay >= window.from && d.closedDay <= window.to;

/** The calibration's fiscal year, or the org's own. Null if neither can be read, because a guess moves every quarter. */
export function fiscalStartOf(ctx: Ctx): number | null {
  if (ctx.calibration.fiscalYearStartMonth) return ctx.calibration.fiscalYearStartMonth;
  const org = ctx.data(orgExtractor);
  return org.status === "ok" ? (org.data[0]?.FiscalYearStartMonth ?? null) : null;
}

// By category, so a stage whose meaning came from Salesforce's flags counts (DECISIONS.md 598).
export const hasOpenStage = (d: Deal, data: Ready): boolean => d.history.some((h) => data.stages.categoryOf(h.StageName) === "open");

export function dimensions(ctx: Ctx): Record<string, (d: Deal) => string> {
  const fiscalStart = fiscalStartOf(ctx);
  return {
    "record type": (d) => d.RecordType ?? "No record type",
    team: (d) => d.team,
    rep: (d) => ctx.userLabel(d.OwnerId),
    "lead source": (d) => d.LeadSource ?? "No lead source",
    type: (d) => d.Type ?? "No type",
    ...(fiscalStart ? { "closed quarter": (d: Deal) => fiscalQuarter(new Date(`${d.closedDay}T00:00:00Z`), fiscalStart) } : {}),
  };
}

/**
 * `averaged`, where given, names the measure and the values a segment's median is taken from, so the segment a
 * document prints keeps their average beside it (DECISIONS.md 844, 847).
 */
export function segment(rows: Deal[], dims: Record<string, (d: Deal) => string>, minSample: number, calculate: (group: Deal[]) => number | null, averaged?: { id: string; values: (group: Deal[]) => number[] }): MetricSegment[] {
  const segments: MetricSegment[] = [];
  for (const [dimension, keyOf] of Object.entries(dims)) {
    for (const [key, group] of [...groupBy(rows, keyOf)].sort(([a], [b]) => a.localeCompare(b))) {
      const thin = group.length < minSample;
      const value = thin ? null : calculate(group);
      segments.push({
        dimension,
        key,
        n: group.length,
        value,
        notMeasurableReason: thin ? `${SEGMENT_NOTE} (${group.length} of ${minSample})` : value === null ? "No usable values in this segment" : null,
        ...(averaged && value !== null ? partMean(averaged.id, dimension, value, averaged.values(group)) : {}),
      });
    }
  }
  return segments;
}

export type Base = { id: string; label: string; definition: string; unit: Metric["unit"]; evidence: Evidence[]; exclusions: string[]; assumptions: string[] };

export const notMeasurable = (base: Base, reason: string): Metric => ({ status: "not_measurable", domain: DOMAIN, ...base, reason });

export function measured(base: Base, fields: { value: number; n: number; dateRange: DateRange | null; segments?: MetricSegment[]; series?: SeriesPoint[]; stats?: Record<string, number>; segmentExemptReason?: string }): Metric {
  return {
    status: "measured",
    domain: DOMAIN,
    ...base,
    value: fields.value,
    n: fields.n,
    dateRange: fields.dateRange,
    segments: fields.segments ?? [],
    segmentExemptReason: fields.segmentExemptReason ?? null,
    series: fields.series ?? [],
    stats: fields.stats ?? {},
  };
}

export function base(ctx: Ctx, data: Ready | Extract<PipelineData, { status: "unavailable" }>, fields: Pick<Base, "id" | "label" | "definition" | "unit"> & { assumptions?: string[] }): Base {
  return { ...fields, evidence: data.evidence, exclusions: data.status === "ok" ? data.exclusions : [], assumptions: [zoneNote(ctx), ...(fields.assumptions ?? [])] };
}

export const unmappedReason = (kind: "stages", stages: string[]): Said => said`The calibration doesn't say what these ${kind} mean: ${joinSaid(stages.map((s) => said`${org(s)}`), ", ")}.`;

function winRate(ctx: Ctx, data: Ready): Metric[] {
  const { minSample } = ctx.calibration;
  const definitions = {
    count: base(ctx, data, { id: "historic.win_rate", label: "Win rate", unit: "percent", definition: "Won deals as a share of won and lost deals that closed in the window. No decision deals are left out, and reported separately." }),
    value: base(ctx, data, { id: "historic.win_rate_by_value", label: "Win rate by value", unit: "percent", definition: "Amount of won deals as a share of the amount of won and lost deals that closed in the window." }),
    withNoDecision: base(ctx, data, { id: "historic.win_rate_including_no_decision", label: "Win rate including no decision", unit: "percent", definition: "Won deals as a share of all deals that closed in the window, counting no decision as a loss." }),
    noDecision: base(ctx, data, { id: "historic.no_decision_rate", label: "No decision rate", unit: "percent", definition: "Deals closed as no decision, as a share of all deals that closed in the window." }),
  };
  if (data.unmapped.finalStages.length > 0) {
    const reason = unmappedReason("stages", data.unmapped.finalStages);
    return Object.values(definitions).map((d) => notMeasurable(d, reason));
  }
  const closed = data.deals.filter((d) => closedInWindow(d, ctx.window) && (d.category === "won" || d.category === "lost" || d.category === "no_decision"));
  const decided = closed.filter((d) => d.category !== "no_decision");
  // Each of these but the rate including no decision leaves no decision out, or
  // reports it, and Salesforce's flags can't tell it from lost (DECISIONS.md 600).
  // The rate including no decision counts both as not won, so it doesn't lean on which is which.
  const unsplit = unsplitLostReason(data, ctx, [definitions.count.id, definitions.value.id, definitions.noDecision.id]);
  const won = decided.filter((d) => d.category === "won");
  const rate = (group: Deal[]): number => pct(group.filter((d) => d.category === "won").length, group.length);
  const thin = (n: number): Said => named(said`${belowMinimum(n, "closed deals", minSample)}.`, { n, minSample });
  // The win rates leave no decision out, so their count is of won and lost alone (DECISIONS.md 898).
  const thinDecided = (n: number): Said => named(said`${belowMinimum(n, "won and lost deals", minSample)}.`, { n, minSample });
  const dims = dimensions(ctx);
  const metrics: Metric[] = [];

  if (unsplit) metrics.push(notMeasurable(definitions.count, unsplit));
  else if (decided.length < minSample) metrics.push(notMeasurable(definitions.count, thinDecided(decided.length)));
  else metrics.push(measured(definitions.count, { value: rate(decided), n: decided.length, dateRange: ctx.window, segments: segment(decided, dims, minSample, rate), stats: { won: won.length, lost: decided.length - won.length } }));

  const missingAmount = decided.filter((d) => d.Amount === null).length;
  const missingAmountPct = pct(missingAmount, decided.length);
  if (unsplit) metrics.push(notMeasurable(definitions.value, unsplit));
  else if (data.multiCurrency) metrics.push(notMeasurable(definitions.value, "The org is multi-currency, and amounts can't be added until historic rates are supplied."));
  else if (decided.length < minSample) metrics.push(notMeasurable(definitions.value, thinDecided(decided.length)));
  else if (missingAmountPct > MAX_MISSING_AMOUNT_PCT) metrics.push(notMeasurable(definitions.value, named(said`${missingAmountPct}% of closed deals have no amount, so a value-weighted rate would mislead.`, { missingAmountPct: [missingAmountPct, "percent"] })));
  else {
    const valueRate = (group: Deal[]): number | null => {
      if (pct(group.filter((d) => d.Amount === null).length, group.length) > MAX_MISSING_AMOUNT_PCT) return null;
      const total = group.reduce((sum, d) => sum + (d.Amount ?? NO_AMOUNT), 0);
      return total === 0 ? null : pct(group.filter((d) => d.category === "won").reduce((sum, d) => sum + (d.Amount ?? NO_AMOUNT), 0), total);
    };
    const value = valueRate(decided);
    if (value === null) metrics.push(notMeasurable(definitions.value, "Closed deals have no amounts."));
    else {
      const assumptions = [...definitions.value.assumptions, ...(missingAmount > 0 ? [named(said`${missingAmount} closed deals have no amount and count as zero`, { missingAmount, countedAs: NO_AMOUNT })] : [])];
      metrics.push(measured({ ...definitions.value, assumptions }, { value, n: decided.length, dateRange: ctx.window, segments: segment(decided, dims, minSample, valueRate) }));
    }
  }

  if (closed.length < minSample) {
    metrics.push(notMeasurable(definitions.withNoDecision, thin(closed.length)), notMeasurable(definitions.noDecision, thin(closed.length)));
  } else {
    const noDecisionRate = (group: Deal[]): number => pct(group.filter((d) => d.category === "no_decision").length, group.length);
    metrics.push(
      measured(definitions.withNoDecision, { value: rate(closed), n: closed.length, dateRange: ctx.window, segments: segment(closed, dims, minSample, rate) }),
      unsplit ? notMeasurable(definitions.noDecision, unsplit) : measured(definitions.noDecision, { value: noDecisionRate(closed), n: closed.length, dateRange: ctx.window, segments: segment(closed, dims, minSample, noDecisionRate) }),
    );
  }
  return metrics;
}

/** Deals closed in the window, in a closed stage. */
const closedStaged = (ctx: Pick<Ctx, "window">, data: Ready): Deal[] => data.deals.filter((d) => closedInWindow(d, ctx.window) && d.category !== "open" && d.category !== null);

/**
 * The deals stage conversion counts (DECISIONS.md 910): closed in the window,
 * in a closed stage, with a recorded stage in the sales order. Every step's
 * first count is these, so the share of them that passed through a stage your
 * org no longer has is the share of the figure.
 */
export const CONVERTED: HistoryAnalysis = {
  population: (ctx, data) => closedStaged(ctx, data).filter((d) => d.history.some((h) => data.stages.orderOf(h.StageName) !== null)),
};

function stageConversion(ctx: Ctx, data: Ready): Metric[] {
  const definition = base(ctx, data, {
    id: "historic.stage_conversion",
    label: "Stage conversion",
    unit: "percent",
    definition: "Of closed deals that reached the first stage, the share won. Each step shows the share of deals reaching a stage that reached the next.",
    assumptions: ["A deal that skipped a stage counts as having passed through it, and skips are shown separately"],
  });
  // The deals counted (CONVERTED): one through a stage your org no longer has is left out of them, or none is measured (DECISIONS.md 910).
  const own = loadPipeline(ctx, { ...CONVERTED, metrics: [definition.id] });
  if (own.status !== "ok") return [notMeasurable(definition, own.reason)];
  if (own.goneReason) return [notMeasurable(definition, own.goneReason)];
  data = own;
  const gaps = [...data.unmapped.finalStages, ...data.unmapped.historyStages];
  if (gaps.length > 0) return [notMeasurable(definition, unmappedReason("stages", [...new Set(gaps)].sort()))];
  // Each step is a place in the sales order, which Salesforce's flags don't give (DECISIONS.md 598).
  if (data.unmapped.unordered.length > 0) return [notMeasurable(definition, unorderedReason(data.unmapped.unordered))];
  const { openStages, orderOf } = data.stages;
  if (openStages.length < 2) return [notMeasurable(definition, "The calibration needs at least two ordered open stages.")];

  const closed = closedStaged(ctx, data);
  // How far each deal got. A won deal went all the way, but only if it was ever
  // open: one created as Closed Won says nothing about any stage, and counting it
  // while dropping one created as Closed Lost would inflate every step.
  const furthest = (d: Deal): number | null => {
    const reached = d.history.map((h) => orderOf(h.StageName)).filter((i): i is number => i !== null);
    if (reached.length === 0) return null;
    return d.category === "won" ? openStages.length : Math.max(...reached);
  };
  // Every step's first count, reaching(0), is these deals: CONVERTED's.
  const withStages = closed.filter((d) => furthest(d) !== null);
  const neverOpen = closed.length - withStages.length;
  const exclusions = [...definition.exclusions, ...(neverOpen ? [named(said`${neverOpen} deals with no recorded open stage`, { neverOpen })] : [])];
  const { minSample } = ctx.calibration;
  if (withStages.length < minSample) return [notMeasurable({ ...definition, exclusions }, named(said`${belowMinimum(withStages.length, "closed deals with stage history", minSample)}.`, { withStages: withStages.length, minSample }))];

  // Only stages a deal in the window actually sat in. A retired stage earlier in
  // the order would otherwise show every deal passing through it: on a real org,
  // eleven retired stages read as 100% steps nobody took.
  const used = openStages.filter((stage) => withStages.some((d) => d.history.some((h) => h.StageName === stage)));
  const unused = openStages.filter((stage) => !used.includes(stage));
  if (unused.length > 0) exclusions.push(said`Stages no closed deal in the window was in: ${joinSaid(unused.map((s) => said`${org(s)}`), ", ")}`);
  const steps = used.map((stage) => orderOf(stage)!);
  const reaching = (step: number): Deal[] => (step >= steps.length ? withStages.filter((d) => d.category === "won") : withStages.filter((d) => furthest(d)! >= steps[step]!));
  const segments: MetricSegment[] = [];
  for (let i = 0; i < used.length; i++) {
    const entered = reaching(i);
    const next = reaching(i + 1);
    const label = i + 1 < used.length ? `${used[i]} to ${used[i + 1]}` : `${used[i]} to won`;
    const thin = entered.length < minSample;
    segments.push({
      dimension: "step",
      key: label,
      n: entered.length,
      value: thin ? null : pct(next.length, entered.length),
      notMeasurableReason: thin ? `${SEGMENT_NOTE} (${entered.length} of ${minSample})` : null,
    });
    const skipped = entered.filter((d) => !d.history.some((h) => h.StageName === used[i])).length;
    segments.push({
      dimension: "skipped stage",
      key: used[i]!,
      n: entered.length,
      value: thin ? null : pct(skipped, entered.length),
      notMeasurableReason: thin ? `${SEGMENT_NOTE} (${entered.length} of ${minSample})` : null,
    });
  }
  const won = withStages.filter((d) => d.category === "won").length;
  return [measured({ ...definition, exclusions }, { value: pct(won, reaching(0).length), n: reaching(0).length, dateRange: ctx.window, segments, stats: { won } })];
}

function salesCycle(ctx: Ctx, data: Ready): Metric[] {
  const { minSample, salesCycleAssumptionDays } = ctx.calibration;
  const make = (outcome: "won" | "lost", id: string, label: string): Metric => {
    const definition = base(ctx, data, {
      id,
      label,
      unit: "days",
      // Each whole, so the digest knows it as the engine's own text (DECISIONS.md 693).
      definition: outcome === "won" ? "Median days from creation to final close, for won deals closed in the window. The close comes from stage history, or CloseDate where there is none." : "Median days from creation to final close, for lost deals closed in the window. The close comes from stage history, or CloseDate where there is none.",
      assumptions: salesCycleAssumptionDays ? [named(said`The calibration assumes a sales cycle of ${salesCycleAssumptionDays} days`, { salesCycleAssumptionDays: [salesCycleAssumptionDays, "day"] })] : [],
    });
    if (data.unmapped.finalStages.length > 0) return notMeasurable(definition, unmappedReason("stages", data.unmapped.finalStages));
    // Lost deals here leave no decision out (DECISIONS.md 600).
    const unsplit = outcome === "lost" ? unsplitLostReason(data, ctx, [definition.id]) : null;
    if (unsplit) return notMeasurable(definition, unsplit);
    const rawDays = (d: Deal): number => (d.closedAt.getTime() - new Date(d.CreatedDate).getTime()) / DAY;
    const inWindow = data.deals.filter((d) => d.category === outcome && closedInWindow(d, ctx.window));
    // A deal created already closed, or closed before it was created, has no cycle
    // to measure: it's a data load, and counting it as 0 days flatters the median.
    const deals = inWindow.filter((d) => (d.history.length === 0 || hasOpenStage(d, data)) && rawDays(d) >= -1);
    const unusable = inWindow.length - deals.length;
    const exclusions = [...definition.exclusions, ...(unusable ? [named(said`${unusable} deals created already closed, or closed before they were created`, { unusable })] : [])];
    if (deals.length < minSample) return notMeasurable({ ...definition, exclusions }, named(said`${belowMinimum(deals.length, `${outcome} deals with a sales cycle we can measure`, minSample)}.`, { deals: deals.length, minSample }));
    const days = (d: Deal): number => Math.max(0, rawDays(d));
    const all = deals.map(days);
    const fallback = deals.filter((d) => d.closedAtSource === "close_date").length;
    const assumptions = [...definition.assumptions, ...(fallback ? [named(said`${fallback} deals have no closing history row, so CloseDate was used`, { fallback })] : [])];
    return measured(
      { ...definition, assumptions, exclusions },
      {
        value: round1(median(all)),
        n: deals.length,
        dateRange: ctx.window,
        segments: segment(deals, dimensions(ctx), minSample, (group) => round1(median(group.map(days)))),
        stats: { p25: round1(quantile(all, 0.25)), p75: round1(quantile(all, 0.75)), ...(salesCycleAssumptionDays ? { assumedDays: salesCycleAssumptionDays } : {}), ...meanStat(all) },
      },
    );
  };
  return [make("won", "historic.sales_cycle_won", "Sales cycle, won deals"), make("lost", "historic.sales_cycle_lost", "Sales cycle, lost deals")];
}

type Push = { days: number; crossedQuarter: boolean };

export function pushesOf(deal: Deal, fiscalStart: number | null): Push[] {
  const pushes: Push[] = [];
  for (let i = 1; i < deal.history.length; i++) {
    const before = new Date(`${deal.history[i - 1]!.CloseDate}T00:00:00Z`);
    const after = new Date(`${deal.history[i]!.CloseDate}T00:00:00Z`);
    if (after > before) pushes.push({ days: (after.getTime() - before.getTime()) / DAY, crossedQuarter: fiscalStart !== null && fiscalQuarter(before, fiscalStart) !== fiscalQuarter(after, fiscalStart) });
  }
  return pushes;
}

function slippage(ctx: Ctx, data: Ready): Metric[] {
  const { minSample } = ctx.calibration;
  const fiscalYearStartMonth = fiscalStartOf(ctx);
  const rateDefinition = base(ctx, data, { id: "historic.slippage_rate", label: "Slippage rate", unit: "percent", definition: "Deals closed in the window whose close date was moved later at least once, as a share of those deals." });
  const quarterDefinition = base(ctx, data, { id: "historic.slippage_quarter_cross_rate", label: "Deals pushed across a quarter", unit: "percent", definition: "Deals closed in the window whose close date moved into a later fiscal quarter, as a share of those deals." });
  const daysDefinition = base(ctx, data, { id: "historic.slippage_days", label: "Days pushed per slipped deal", unit: "days", definition: "Median total days of later moves on deals that slipped. Moves to an earlier date aren't netted off." });
  if (data.unmapped.finalStages.length > 0) {
    const reason = unmappedReason("stages", data.unmapped.finalStages);
    return [rateDefinition, quarterDefinition, daysDefinition].map((d) => notMeasurable(d, reason));
  }
  const deals = data.deals.filter((d) => d.category !== "open" && d.category !== null && closedInWindow(d, ctx.window));
  // A deal that was never open had no close date to slip.
  const withHistory = deals.filter((d) => hasOpenStage(d, data));
  const missing = deals.length - withHistory.length;
  const exclusions = [...data.exclusions, ...(missing ? [named(said`${missing} deals with no recorded open stage`, { missing })] : [])];
  if (withHistory.length < minSample) {
    const reason = named(said`${belowMinimum(withHistory.length, "closed deals with history", minSample)}.`, { withHistory: withHistory.length, minSample });
    return [rateDefinition, quarterDefinition, daysDefinition].map((d) => notMeasurable({ ...d, exclusions }, reason));
  }
  const dims = dimensions(ctx);
  const slipRate = (group: Deal[]): number => pct(group.filter((d) => pushesOf(d, fiscalYearStartMonth).length > 0).length, group.length);
  const crossRate = (group: Deal[]): number => pct(group.filter((d) => pushesOf(d, fiscalYearStartMonth).some((p) => p.crossedQuarter)).length, group.length);
  const slipped = withHistory.filter((d) => pushesOf(d, fiscalYearStartMonth).length > 0);
  const totalDays = (d: Deal): number => pushesOf(d, fiscalYearStartMonth).reduce((sum, p) => sum + p.days, 0);
  const metrics: Metric[] = [
    measured({ ...rateDefinition, exclusions }, { value: slipRate(withHistory), n: withHistory.length, dateRange: ctx.window, segments: segment(withHistory, dims, minSample, slipRate), stats: { slipped: slipped.length } }),
    fiscalYearStartMonth === null
      ? notMeasurable({ ...quarterDefinition, exclusions }, "The org's fiscal year couldn't be read, and the calibration doesn't set one.")
      : measured({ ...quarterDefinition, exclusions }, { value: crossRate(withHistory), n: withHistory.length, dateRange: ctx.window, segments: segment(withHistory, dims, minSample, crossRate) }),
  ];
  if (slipped.length < minSample) metrics.push(notMeasurable({ ...daysDefinition, exclusions }, named(said`${belowMinimum(slipped.length, "slipped deals", minSample)}.`, { slipped: slipped.length, minSample })));
  else metrics.push(measured({ ...daysDefinition, exclusions }, { value: round1(median(slipped.map(totalDays))), n: slipped.length, dateRange: ctx.window, segments: segment(slipped, dims, minSample, (group) => round1(median(group.map(totalDays)))), stats: meanStat(slipped.map(totalDays)) }));
  return metrics;
}

/** Each month end from the window start up to `now`. */
export function monthEnds(window: DateRange): string[] {
  const out: string[] = [];
  const cursor = new Date(`${window.from.slice(0, 7)}-01T00:00:00Z`);
  for (;;) {
    const end = new Date(Date.UTC(cursor.getUTCFullYear(), cursor.getUTCMonth() + 1, 0)).toISOString().slice(0, 10);
    if (end > window.to) return out;
    if (end >= window.from) out.push(end);
    cursor.setUTCMonth(cursor.getUTCMonth() + 1);
  }
}

type Snapshot = { stage: string; amount: number | null };

/** What a deal looked like at the end of `day`, or null if it had no history by then. */
export function stateAt(deal: Deal, day: string, zone: string | null = null): Snapshot | null {
  let latest: { StageName: string; Amount: number | null } | null = null;
  for (const row of deal.history) {
    if (localDay(row.CreatedDate, zone) <= day) latest = row;
    else break;
  }
  return latest ? { stage: latest.StageName, amount: latest.Amount } : null;
}

type MonthEnd = { open: Array<{ deal: Deal; snapshot: Snapshot }>; unknown: Deal[]; gapped: number; placed: number };

/** The deals open at the end of `day`, those in a stage with no meaning then, and how many existed then with history and without. */
function monthEnd(data: Ready, day: string, zone: string | null): MonthEnd {
  const out: MonthEnd = { open: [], unknown: [], gapped: 0, placed: 0 };
  for (const deal of data.deals) {
    if (localDay(deal.CreatedDate, zone) > day) continue;
    const snapshot = stateAt(deal, day, zone);
    if (!snapshot) {
      // Created by then, with no history: a migrated or bulk-loaded deal we can't place.
      out.gapped++;
      continue;
    }
    out.placed++;
    const category = data.stages.categoryOf(snapshot.stage);
    if (category === "open") out.open.push({ deal, snapshot });
    else if (category === null) out.unknown.push(deal);
  }
  return out;
}

const placedEnough = (gapped: number, placed: number): boolean => pct(gapped, gapped + placed) <= MAX_MISSING_HISTORY_PCT;

/**
 * The deals the month-end series counts (DECISIONS.md 910): open at a month end
 * it measures, from the stage history's start. A deal then in a stage with no
 * meaning is one it might count, so it is in them too: that is where a stage
 * your org no longer has would be.
 */
export const OPEN_AT_MONTH_ENDS: HistoryAnalysis = {
  population: (ctx, data) => {
    const zone = zoneOf(ctx);
    const counted = new Set<Deal>();
    for (const day of monthEnds(ctx.window)) {
      if (!data.historyStart || day < data.historyStart) continue;
      const end = monthEnd(data, day, zone);
      if (!placedEnough(end.gapped, end.placed)) continue;
      for (const o of end.open) counted.add(o.deal);
      for (const d of end.unknown) counted.add(d);
    }
    return [...counted];
  },
};

function pointInTime(ctx: Ctx, data: Ready): Metric[] {
  const countDefinition = base(ctx, data, {
    id: "historic.pipeline_point_in_time_count",
    label: "Open deals at each month end",
    unit: "count",
    definition: "Deals whose stage at each month end was open, rebuilt from stage history. The value is the latest month end.",
  });
  const valueDefinition = base(ctx, data, {
    id: "historic.pipeline_point_in_time_value",
    label: "Open pipeline at each month end",
    unit: "currency",
    definition: "Total amount of deals whose stage at each month end was open, using the amount recorded then. The value is the latest month end.",
    assumptions: [named("A deal with no amount at the time counts as zero", { countedAs: NO_AMOUNT })],
  });
  // The deals counted (OPEN_AT_MONTH_ENDS): one through a stage your org no longer has is left out, or none is measured (DECISIONS.md 910).
  const own = loadPipeline(ctx, { ...OPEN_AT_MONTH_ENDS, metrics: [countDefinition.id, valueDefinition.id] });
  if (own.status !== "ok") return [notMeasurable(countDefinition, own.reason), notMeasurable(valueDefinition, own.reason)];
  if (own.goneReason) return [notMeasurable(countDefinition, own.goneReason), notMeasurable(valueDefinition, own.goneReason)];
  data = own;
  const gaps = [...data.unmapped.finalStages, ...data.unmapped.historyStages];
  if (gaps.length > 0) {
    const reason = unmappedReason("stages", [...new Set(gaps)].sort());
    return [notMeasurable(countDefinition, reason), notMeasurable(valueDefinition, reason)];
  }
  if (!data.historyStart) return [notMeasurable(countDefinition, "OpportunityHistory has no rows."), notMeasurable(valueDefinition, "OpportunityHistory has no rows.")];

  const days = monthEnds(ctx.window);
  const zone = zoneOf(ctx);
  const countSeries: SeriesPoint[] = [];
  const valueSeries: SeriesPoint[] = [];
  let latestOpen: Array<{ deal: Deal; snapshot: Snapshot }> = [];
  const historyStart = data.historyStart;
  let missingHistory = 0;

  for (const day of days) {
    if (day < historyStart) {
      const reason = `Before the earliest stage history (${historyStart})`;
      countSeries.push({ date: day, value: null, n: 0, notMeasurableReason: reason });
      valueSeries.push({ date: day, value: null, n: 0, notMeasurableReason: reason });
      continue;
    }
    const { open, gapped, placed } = monthEnd(data, day, zone);
    // Judged month by month. One old row shouldn't make earlier months look
    // measured when most deals that existed then have no history yet.
    if (!placedEnough(gapped, placed)) {
      const reason = named(said`${gapped} of ${gapped + placed} deals that existed then have no stage history yet`, { gapped });
      countSeries.push({ date: day, value: null, n: 0, notMeasurableReason: reason });
      valueSeries.push({ date: day, value: null, n: 0, notMeasurableReason: reason });
      continue;
    }
    missingHistory = gapped;
    countSeries.push({ date: day, value: open.length, n: open.length, notMeasurableReason: null });
    const blank = open.filter((o) => o.snapshot.amount === null).length;
    if (pct(blank, open.length) > MAX_MISSING_AMOUNT_PCT) {
      valueSeries.push({ date: day, value: null, n: open.length, notMeasurableReason: named(said`${blank} of ${open.length} open deals had no amount`, { blank, open: open.length }) });
    } else {
      valueSeries.push({ date: day, value: Math.round(open.reduce((sum, o) => sum + (o.snapshot.amount ?? 0), 0)), n: open.length, notMeasurableReason: null });
    }
    latestOpen = open;
  }

  const measuredPoints = countSeries.filter((p) => p.value !== null);
  if (measuredPoints.length === 0) return [notMeasurable(countDefinition, "No month end falls inside the stage history."), notMeasurable(valueDefinition, "No month end falls inside the stage history.")];
  const exclusions = [...data.exclusions, ...(missingHistory ? [named(said`${missingHistory} deals with no stage history by the latest month end`, { missingHistory })] : [])];
  const range: DateRange = { from: measuredPoints[0]!.date, to: measuredPoints.at(-1)!.date };

  const byStage = (rows: typeof latestOpen, calculate: (group: typeof latestOpen) => number): MetricSegment[] => {
    return [...groupBy(rows, (r) => r.snapshot.stage)].sort(([a], [b]) => a.localeCompare(b)).map(([key, group]) => ({ dimension: "stage", key, n: group.length, value: calculate(group), notMeasurableReason: null }));
  };

  const metrics: Metric[] = [
    measured({ ...countDefinition, exclusions }, { value: measuredPoints.at(-1)!.value!, n: latestOpen.length, dateRange: range, series: countSeries, segments: byStage(latestOpen, (g) => g.length), segmentExemptReason: latestOpen.length === 0 ? "No deals were open at the latest month end." : undefined }),
  ];
  if (data.multiCurrency) metrics.push(notMeasurable(valueDefinition, "The org is multi-currency, and amounts can't be added until historic rates are supplied."));
  else {
    const total = (group: typeof latestOpen): number => Math.round(group.reduce((sum, o) => sum + (o.snapshot.amount ?? 0), 0));
    const latest = valueSeries.find((p) => p.date === range.to)!;
    if (latest.value === null) {
      // The latest month end is worked out here, not one of the run's own dates, so it is filed with the sentence (DECISIONS.md 921).
      metrics.push(notMeasurable({ ...valueDefinition, exclusions }, named(said`At ${eng(range.to)}: ${passedOn(latest.notMeasurableReason!)}.`, { latestMonthEnd: [range.to, "date"] })));
      return metrics;
    }
    metrics.push(measured({ ...valueDefinition, exclusions }, { value: latest.value, n: latestOpen.length, dateRange: range, series: valueSeries, segments: byStage(latestOpen, total), segmentExemptReason: latestOpen.length === 0 ? "No deals were open at the latest month end." : undefined }));
  }
  return metrics;
}

const ALL_METRIC_LABELS: Array<Pick<Base, "id" | "label" | "definition" | "unit">> = [
  { id: "historic.win_rate", label: "Win rate", unit: "percent", definition: "Won deals as a share of won and lost deals." },
  { id: "historic.stage_conversion", label: "Stage conversion", unit: "percent", definition: "Share of deals progressing between stages." },
  { id: "historic.sales_cycle_won", label: "Sales cycle, won deals", unit: "days", definition: "Median days from creation to close." },
  { id: "historic.slippage_rate", label: "Slippage rate", unit: "percent", definition: "Share of deals whose close date moved later." },
  { id: "historic.pipeline_point_in_time_count", label: "Open deals at each month end", unit: "count", definition: "Deals open at each month end." },
];

export function pipelineMetrics(ctx: Ctx): Metric[] {
  // Read once without filing a note, to see whether any stage is gone.
  const peek = loadPipeline(ctx, { metrics: [] });
  if (peek.status !== "ok") return ALL_METRIC_LABELS.map((m) => notMeasurable(base(ctx, peek, m), peek.reason));
  // With none, the pipeline's notes go on every metric, first, as they always have. With one, stage
  // conversion and the month-end series may count fewer deals (DECISIONS.md 910) and say only what
  // those lean on, so the whole pipeline's go on the others by name: filed before the builders run,
  // so they stay ahead of any note a builder adds on one metric, as they were.
  const data = peek.gone.length === 0 ? loadPipeline(ctx) : loadPipeline(ctx, { metrics: WHOLE_ORG });
  if (data.status !== "ok") return ALL_METRIC_LABELS.map((m) => notMeasurable(base(ctx, data, m), data.reason));
  return [...winRate(ctx, data), ...stageConversion(ctx, data), ...salesCycle(ctx, data), ...slippage(ctx, data), ...pointInTime(ctx, data)];
}

/** The metrics built here on every deal the pipeline holds: all but stage conversion and the month-end series, which load their own (CONVERTED, OPEN_AT_MONTH_ENDS). */
const WHOLE_ORG = [
  "historic.win_rate", "historic.win_rate_by_value", "historic.win_rate_including_no_decision", "historic.no_decision_rate",
  "historic.sales_cycle_won", "historic.sales_cycle_lost", "historic.slippage_rate", "historic.slippage_quarter_cross_rate", "historic.slippage_days",
];

