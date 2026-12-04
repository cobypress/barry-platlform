import { activityExtractor } from "../../extract/activity.ts";
import { named } from "../../engine/named.ts";
import { schemaExtractor } from "../../extract/configuration.ts";
import { opportunitiesExtractor, stagesExtractor } from "../../extract/opportunities.ts";
import { daysBefore } from "../../extract/types.ts";
import { activityCaptureExtractor, usersExtractor } from "../../extract/users.ts";
import { belowMinimum, notSized, windowUnderYear, onlyCount, plural, segmentRate, type NotMeasurableResult, type Rule, type RuleContext, type RuleResult } from "../../engine/rule.ts";
import { shareRule } from "../current-pipeline/index.ts";
import { loadPipeline, unsplitLostReason, type Deal } from "../historic-pipeline/cohort.ts";
import { closedInWindow, groupBy, median, segment } from "../historic-pipeline/metrics.ts";
import { localDay, todayIn, zoneNote, zoneOf } from "../time-zone.ts";
import type { Evidence, Metric, SeriesPoint } from "../../schemas/index.ts";
import type { DomainModule } from "../types.ts";
import { loadActivity, type ActivityData, type Touch } from "./load.ts";
import { org, said, type Said, word } from "../../engine/org-words.ts";

/** Our name for a segment's dimension: one of the rules' own keys, or, to be safe, the org's words (DECISIONS.md 657). */
const DIMENSION_WORDS = ["team", "rep", "task type"] as const;
const dimensionWords = (dimension: string) => DIMENSION_WORDS.find((k) => k === dimension) ?? org(dimension);

// Every title, summary, recommendation and reason is written with `said`, and
// every value the org chose (a role, a person's token, a task type) with `org`,
// so the digest can say which words are the org's (DECISIONS.md 655, 657). A
// reason passed on from a read or the pipeline's loader stays plain: unknown.

const DOMAIN = "activity";
const RECENT_MONTHS = 3;
const PRIOR_MONTHS = 6;
const COLLAPSE_RATIO = 0.5;
/** The fall COLLAPSE_RATIO means, as a percentage: "falling by half" is this threshold, named where it is said (DECISIONS.md 892). */
const COLLAPSE_FALL_PCT = (1 - COLLAPSE_RATIO) * 100;
const STEADY_VOLUME = 0.25;
const MIN_GROUP_EVENTS = 10;
const RECENT_DAYS = 90;
const REP_FLOOR_SHARE = 0.25;
/** The same floor as a percentage, as the sentence says it and its named value is (DECISIONS.md 768). */
const REP_FLOOR_PCT = REP_FLOOR_SHARE * 100;
const MIN_REPS = 3;
const UNLINKED_LIMIT = 30;
const UNLINKED_SEGMENT_LIMIT = 60;

type Ctx = Omit<RuleContext, "metrics">;
type Ready = Extract<ActivityData, { status: "ok" }>;

function activityOr(ctx: Ctx): Ready | NotMeasurableResult {
  const data = loadActivity(ctx);
  if (data.status === "ok") return data;
  return { outcome: "not_measurable", reason: data.reason, evidence: data.evidence };
}

const stamped = (ctx: Ctx, data: Ready, count: number | null, note?: string): Evidence => ({ ...data.evidence[1]!, count, exclusions: data.exclusions, ...(note ? { note } : {}) });
const confidence = (data: Ready): "high" | "medium" => (data.captureInUse ? "medium" : "high");

/** Whole months before the one holding `today`, oldest first. A part month can't be compared. */
function fullMonths(from: string, today: string): string[] {
  const months: string[] = [];
  const cursor = new Date(`${from.slice(0, 7)}-01T00:00:00Z`);
  // The first month is only whole if the window starts on its first day.
  if (from.slice(8, 10) !== "01") cursor.setUTCMonth(cursor.getUTCMonth() + 1);
  while (cursor.toISOString().slice(0, 7) < today.slice(0, 7)) {
    months.push(cursor.toISOString().slice(0, 7));
    cursor.setUTCMonth(cursor.getUTCMonth() + 1);
  }
  return months;
}

type Window = { total: number; linked: number; share: number };
type Comparison = { prior: Window; recent: Window; collapsed: boolean; volumeFell: boolean };

function compare(events: Array<{ month: string; WhatId: string | null }>, prior: Set<string>, recent: Set<string>): Comparison {
  const window = (months: Set<string>): Window => {
    const rows = events.filter((e) => months.has(e.month));
    const linked = rows.filter((e) => e.WhatId !== null).length;
    return { total: rows.length, linked, share: rows.length === 0 ? 0 : Math.round((linked / rows.length) * 1000) / 10 };
  };
  const [before, after] = [window(prior), window(recent)];
  const perMonth = (w: Window, months: Set<string>): number => w.total / months.size;
  const volumeFell = perMonth(after, recent) < perMonth(before, prior) * (1 - STEADY_VOLUME);
  return { prior: before, recent: after, collapsed: before.share > 0 && after.share <= before.share * COLLAPSE_RATIO, volumeFell };
}

// Rule 4's reason for existing. A real check once missed a collapse here because
// total events looked normal: they were still syncing, but no longer linked to
// any record, so deals went dark while the chart stayed flat. So this watches the
// linked share over time, overall and for each team and rep, never the total.
const eventLinkCollapse: Rule = {
  id: "act.event-link-collapse",
  version: 1,
  domain: DOMAIN,
  title: "Events no longer linked to records",
  evaluate(ctx): RuleResult | RuleResult[] {
    const data = activityOr(ctx);
    if ("outcome" in data) return data;
    const users = ctx.data(usersExtractor);
    const months = fullMonths(data.from, todayIn(ctx));
    if (months.length < RECENT_MONTHS + PRIOR_MONTHS) return { outcome: "not_measurable", reason: named(said`${plural(months.length, "whole month")} of events is too few to compare ${RECENT_MONTHS} recent months with the ${PRIOR_MONTHS} before them.`, { months: months.length, recentMonths: RECENT_MONTHS, priorMonths: PRIOR_MONTHS }), evidence: data.evidence };
    const recent = new Set(months.slice(-RECENT_MONTHS));
    const prior = new Set(months.slice(-(RECENT_MONTHS + PRIOR_MONTHS), -RECENT_MONTHS));
    const overall = compare(data.events, prior, recent);
    const { minSample } = ctx.calibration;
    const evidence = [stamped(ctx, data, overall.prior.total + overall.recent.total, `Linked means the event has a related record. Compares ${[...prior][0]} to ${[...prior].at(-1)} with ${[...recent][0]} to ${[...recent].at(-1)}`)];
    if (overall.prior.total < minSample) return { outcome: "not_measurable", reason: named(said`${belowMinimum(overall.prior.total, "events in the comparison months", minSample)}.`, { total: overall.prior.total, minSample }), evidence };
    // A real org went from 3 linked events to 1, which halves the share and means nothing.
    if (overall.prior.linked < MIN_GROUP_EVENTS) {
      return { outcome: "not_measurable", reason: named(said`${onlyCount(overall.prior.linked, "event")} in the earlier months ${overall.prior.linked === 1 ? "was" : "were"} linked to a record, too few to call a fall.`, { linked: overall.prior.linked }), evidence };
    }

    const roles = new Map(users.status === "ok" ? users.data.map((u) => [u.Id, u.UserRole?.Name ?? "No role"]) : []);
    const dimensions: Record<string, (e: { OwnerId: string }) => string> = { team: (e) => roles.get(e.OwnerId) ?? "No role", rep: (e) => ctx.userLabel(e.OwnerId) };
    const segmentsChecked = Object.entries(dimensions).map(([dimension, keyOf]) => ({ dimension, segments: new Set(data.events.map(keyOf)).size }));
    const hotspots = Object.entries(dimensions).flatMap(([dimension, keyOf]) => {
      return [...groupBy(data.events, keyOf)].flatMap(([key, rows]) => {
        const comparison = compare(rows, prior, recent);
        return comparison.prior.total >= MIN_GROUP_EVENTS && comparison.collapsed ? [{ dimension, key, comparison }] : [];
      });
    }).sort((a, b) => a.comparison.recent.share - b.comparison.recent.share || a.dimension.localeCompare(b.dimension) || a.key.localeCompare(b.key));

    // Month by month, so a narrative can quote the fall and the number check can trace it.
    const byMonth = Object.fromEntries(months.map((month) => [`linkedShare ${month}`, compare(data.events, new Set([month]), new Set([month])).prior.share]));
    const facts = { priorShare: overall.prior.share, recentShare: overall.recent.share, priorEvents: overall.prior.total, recentEvents: overall.recent.total, ...byMonth };
    if (!overall.collapsed && hotspots.length === 0) {
      return { outcome: "pass", summary: named(said`Events linked to a record were ${overall.prior.share}% before and ${overall.recent.share}% in the last ${RECENT_MONTHS} whole months, with no team or rep falling by half.`, { share: [overall.prior.share, "percent"], share2: [overall.recent.share, "percent"], recentMonths: RECENT_MONTHS, collapseFallPct: COLLAPSE_FALL_PCT }), evidence, segmentsChecked, facts };
    }
    const volume = overall.volumeFell ? said`Total events fell as well, so check whether events are syncing at all.` : said`Total events held steady, so a monthly total won't show this: events are still arriving, but they aren't reaching the records they belong to.`;
    const capture = ctx.data(activityCaptureExtractor);
    const manualStepIds = capture.status === "ok" && capture.data.length === 0 ? [] : [ctx.manual("eac-advanced-sync").step.id];
    return {
      outcome: "issue",
      title: overall.collapsed ? said`Events have stopped being linked to your deals` : said`Some teams' events have stopped being linked to deals`,
      // The dimension is one of our own two names; the team's role name or the rep's token is the org's.
      summary: overall.collapsed
        ? named(said`Events linked to a record fell from ${overall.prior.share}% to ${overall.recent.share}% in the last ${RECENT_MONTHS} whole months. ${volume}`, { share: [overall.prior.share, "percent"], share2: [overall.recent.share, "percent"], recentMonths: RECENT_MONTHS })
        : named(said`The overall linked share looks fine at ${overall.recent.share}%, but it has fallen by at least half for ${dimensionWords(hotspots[0]!.dimension)} ${org(hotspots[0]!.key)}, from ${hotspots[0]!.comparison.prior.share}% to ${hotspots[0]!.comparison.recent.share}%.`, { share: [overall.recent.share, "percent"], collapseFallPct: COLLAPSE_FALL_PCT, fallerPriorShare: [hotspots[0]!.comparison.prior.share, "percent"], fallerRecentShare: [hotspots[0]!.comparison.recent.share, "percent"] }),
      recommendation: said`Find what changed when the drop began. Check Einstein Activity Capture's Relate Synced Events setting, and any change to how calendars sync.`,
      recommendationType: "investigate",
      severity: "high",
      confidence: "high",
      evidence,
      value: notSized(said`Lost links make deals look quiet, and we can't tell which deals they belonged to.`),
      effort: { size: "S" },
      owner: "Salesforce admin",
      dependencies: ["Activity won't relink itself: ask Salesforce support whether synced events can be related after the fix"],
      segmentsChecked,
      subjects: hotspots.slice(0, 5).map((h) => ({ type: h.dimension, label: h.key })),
      facts,
      manualStepIds,
    };
  },
};

const touchesByDeal = (data: Ready): Map<string, Touch[]> => {
  const byDeal = new Map<string, Touch[]>();
  for (const touch of data.touches) {
    if (!touch.dealId) continue;
    const list = byDeal.get(touch.dealId);
    if (list) list.push(touch);
    else byDeal.set(touch.dealId, [touch]);
  }
  return byDeal;
};

// Only deals whose whole life is inside the readable year. An older deal has lost
// its early activity to archiving, which would read as a deal nobody worked.
const closedThisYear = (ctx: Ctx, deals: Deal[], from: string): Deal[] =>
  deals.filter((d) => (d.category === "won" || d.category === "lost") && localDay(d.CreatedDate, zoneOf(ctx)) >= from && closedInWindow(d, ctx.window));

/**
 * The deals closedThisYear counts, in words (DECISIONS.md 898): created in the readable year and closed in the
 * window. A window of a year or more holds every close of a deal created in the readable year, so only the year is
 * said; a shorter one leaves some out, so its months are said too.
 */
const closedScope = (months: number | null): Said => (months === null ? said`won and lost deals created in the last year` : named(said`won and lost deals created in the last year and closed in the last ${months} months`, { windowMonths: months }));
const closedSubject = (months: number | null): Said => (months === null ? said`Won and lost deals created in the last year` : named(said`Won and lost deals created in the last year and closed in the last ${months} months`, { windowMonths: months }));

const dealsWithoutActivity = shareRule({
  id: "act.deals-without-activity",
  domain: DOMAIN,
  title: "Closed deals with nothing logged",
  totalLimit: 25,
  segmentLimit: 50,
  severity: "medium",
  scopeLabel: (ctx) => closedScope(windowUnderYear(ctx.calibration)),
  scope(ctx, pipeline) {
    // Won and lost, with no decision left out (DECISIONS.md 600).
    const unsplit = unsplitLostReason(pipeline, ctx);
    if (unsplit) return { reason: unsplit };
    const data = loadActivity(ctx);
    if (data.status !== "ok") return { reason: data.reason, evidence: data.evidence };
    const touches = touchesByDeal(data);
    return { deals: closedThisYear(ctx, pipeline.deals, data.from), isHit: (d) => !touches.has(d.Id), exclusions: [...data.exclusions, "Deals created before the readable year"], evidence: data.evidence.slice(0, 1) };
  },
  issueTitle: said`Deals are closing with nothing logged against them`,
  sentence: (hits, n, rate, ctx) =>
    named(said`${closedSubject(windowUnderYear(ctx.calibration))} with no task, event or email against them: ${hits} of ${n} (${rate}%). This usually reflects process rather than effort: when logging isn't expected and nothing captures email or meetings automatically, the work happens but Salesforce never sees it. The cost is that nobody can look back at how a deal was won or why it was lost.`, { hits, n, rate: [rate, "percent"] }),
  recommendation: said`Agree the few moments worth recording on a deal, such as the first meeting and the proposal going out, or turn on automatic capture.`,
  owner: "Head of sales",
  sized: false,
});

/**
 * "12 won and 3 lost deals created in the last year is below the calibrated
 * minimum of 20 each", with a side that is 0 read as "no" (DECISIONS.md 882):
 * "No won and 12 lost deals created in the last year is below ...". The noun is
 * the set closedThisYear counts (898). The matched phrase stays whole, and each
 * count is put in as the template always put it.
 */
export const thinBoth = (won: number, lost: number, minSample: number, months: number | null = null): Said =>
  months !== null
    ? named(
        won === 0 && lost === 0
          ? said`No won and no lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.`
          : won === 0
            ? said`No won and ${lost} lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.`
            : lost === 0
              ? said`${won} won and no lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.`
              : said`${won} won and ${lost} lost deals created in the last year and closed in the last ${months} months is below the calibrated minimum of ${minSample} each.`,
        { windowMonths: months },
      )
    : won === 0 && lost === 0
      ? said`No won and no lost deals created in the last year is below the calibrated minimum of ${minSample} each.`
      : won === 0
        ? said`No won and ${lost} lost deals created in the last year is below the calibrated minimum of ${minSample} each.`
        : lost === 0
          ? said`${won} won and no lost deals created in the last year is below the calibrated minimum of ${minSample} each.`
          : said`${won} won and ${lost} lost deals created in the last year is below the calibrated minimum of ${minSample} each.`;

const wonAgainstLost: Rule = {
  id: "act.won-vs-lost-activity",
  version: 1,
  domain: DOMAIN,
  title: "Activity on won deals against lost deals",
  evaluate(ctx): RuleResult | RuleResult[] {
    const data = activityOr(ctx);
    if ("outcome" in data) return data;
    const pipeline = loadPipeline(ctx);
    if (pipeline.status !== "ok") return { outcome: "not_measurable", reason: pipeline.reason, evidence: pipeline.evidence };
    const unsplit = unsplitLostReason(pipeline, ctx);
    if (unsplit) return { outcome: "not_measurable", reason: unsplit, evidence: pipeline.evidence };
    const touches = touchesByDeal(data);
    const count = (d: Deal): number => touches.get(d.Id)?.length ?? 0;
    const deals = closedThisYear(ctx, pipeline.deals, data.from);
    const won = deals.filter((d) => d.category === "won");
    const lost = deals.filter((d) => d.category === "lost");
    const { minSample } = ctx.calibration;
    const evidence = [stamped(ctx, data, deals.length, "Won and lost deals created in the readable year")];
    if (won.length < minSample || lost.length < minSample) return { outcome: "not_measurable", reason: named(thinBoth(won.length, lost.length, minSample, windowUnderYear(ctx.calibration)), { won: won.length, lost: lost.length, minSample }), evidence };
    const wonMedian = median(won.map(count));
    const lostMedian = median(lost.map(count));
    const teams = new Set(deals.map((d) => d.team)).size;
    const segments = [{ dimension: "outcome", segments: 2 }, { dimension: "team", segments: teams }];
    const facts = { wonMedian, lostMedian, won: won.length, lost: lost.length };
    if (wonMedian > lostMedian) return { outcome: "pass", summary: named(said`Won deals have a median of ${wonMedian} logged activities against ${lostMedian} on lost deals.`, { wonMedian, lostMedian }), evidence, segmentsChecked: segments, facts };
    return {
      outcome: "issue",
      title: said`Lost deals get as much logged effort as won ones`,
      summary: named(said`Lost deals have a median of ${lostMedian} logged activities against ${wonMedian} on won deals, so effort isn't going where deals are won, or isn't being logged evenly.`, { lostMedian, wonMedian }),
      recommendation: said`Look at when deals are qualified out. If they're dropped late, that's where the time goes.`,
      recommendationType: "investigate",
      severity: "low",
      confidence: "medium",
      evidence,
      value: notSized(said`We can't convert logged activity into hours without knowing what each one took.`),
      effort: { size: "S" },
      owner: "Head of sales",
      segmentsChecked: segments,
      facts,
    };
  },
};

const repActivity: Rule = {
  id: "act.rep-activity-spread",
  version: 1,
  domain: DOMAIN,
  title: "Reps logging far less than their peers",
  evaluate(ctx): RuleResult | RuleResult[] {
    const data = activityOr(ctx);
    if ("outcome" in data) return data;
    const pipeline = loadPipeline(ctx);
    if (pipeline.status !== "ok") return { outcome: "not_measurable", reason: pipeline.reason, evidence: pipeline.evidence };
    const users = ctx.data(usersExtractor);
    if (users.status !== "ok") return { outcome: "not_measurable", reason: `Users couldn't be read: ${users.reason}`, evidence: [ctx.ev(users.source, { count: null })] };
    const active = new Set(users.data.filter((u) => u.IsActive).map((u) => u.Id));
    const cutoff = daysBefore(ctx.now, RECENT_DAYS).toISOString();
    const openByRep = new Map<string, number>();
    for (const deal of pipeline.deals) if (deal.category === "open" && active.has(deal.OwnerId)) openByRep.set(deal.OwnerId, (openByRep.get(deal.OwnerId) ?? 0) + 1);
    const evidence = [stamped(ctx, data, openByRep.size, named(`Logged in the last ${RECENT_DAYS} days, per open deal`, { recentDays: RECENT_DAYS }))];
    if (openByRep.size < MIN_REPS) return { outcome: "not_measurable", reason: named(said`${plural(openByRep.size, "rep")} with open deals is too few to compare.`, { size: openByRep.size }), evidence };
    // Each rep's recent touches, counted in one pass over them all.
    const recentByRep = new Map<string, number>();
    for (const t of data.touches) if (new Date(t.at).toISOString() >= cutoff) recentByRep.set(t.ownerId, (recentByRep.get(t.ownerId) ?? 0) + 1);
    const rates = [...openByRep].map(([rep, deals]) => ({ rep, deals, rate: Math.round(((recentByRep.get(rep) ?? 0) / deals) * 100) / 100 }));
    const typical = median(rates.map((r) => r.rate));
    const low = rates.filter((r) => r.rate < typical * REP_FLOOR_SHARE).sort((a, b) => a.rate - b.rate || a.rep.localeCompare(b.rep));
    const segments = [{ dimension: "rep", segments: rates.length }];
    const facts = { typicalPerDeal: typical, reps: rates.length, low: low.length };
    if (low.length === 0) return { outcome: "pass", summary: named(said`No rep logs under ${REP_FLOOR_PCT}% of the typical ${typical} activities per open deal.`, { typical, floorPct: REP_FLOOR_PCT }), evidence, segmentsChecked: segments, facts };
    return {
      outcome: "issue",
      title: said`Some reps are logging far less than their peers`,
      summary: named(said`${plural(low.length, "rep")} logged under ${REP_FLOOR_PCT}% of the typical ${typical} activities per open deal in the last ${RECENT_DAYS} days. This may be a logging gap rather than a performance ${word("one")}.`, { floorPct: REP_FLOOR_PCT, recentDays: RECENT_DAYS }),
      recommendation: said`Check their email and calendar connections first, then look at how they're working these deals.`,
      recommendationType: "investigate",
      severity: "medium",
      confidence: confidence(data),
      evidence,
      value: notSized(said`A low count may be a logging gap, so it can't be sized as lost revenue.`),
      effort: { size: "XS" },
      owner: "Head of sales",
      segmentsChecked: segments,
      subjects: low.map((r) => ({ type: "user", label: ctx.userLabel(r.rep) })),
      facts,
    };
  },
};

const unlinkedTasks: Rule = {
  id: "act.unlinked-tasks",
  version: 1,
  domain: DOMAIN,
  title: "Tasks linked to nothing",
  evaluate(ctx): RuleResult | RuleResult[] {
    const data = activityOr(ctx);
    if ("outcome" in data) return data;
    const evidence = [{ ...data.evidence[0]!, count: data.tasks.length, exclusions: data.exclusions }];
    if (data.tasks.length === 0) return { outcome: "not_measurable", reason: said`No tasks were logged in the last year, so we can't tell a clean record from an unused ${word("one")}.`, evidence };
    const result = segmentRate(data.tasks, (t) => t.WhatId === null && t.WhoId === null, { rep: (t) => ctx.userLabel(t.OwnerId), "task type": (t) => t.TaskSubtype ?? "No type" }, { segmentLimit: UNLINKED_SEGMENT_LIMIT, minSegment: MIN_GROUP_EVENTS });
    const facts = { hits: result.hits, n: result.n, rate: result.rate };
    if (result.rate <= UNLINKED_LIMIT && result.hotspots.length === 0) return { outcome: "pass", summary: named(said`Tasks linked to no record: ${result.hits} of ${result.n} (${result.rate}%), with no rep above ${UNLINKED_SEGMENT_LIMIT}%.`, { hits: result.hits, n: result.n, rate: [result.rate, "percent"], unlinkedSegmentLimit: [UNLINKED_SEGMENT_LIMIT, "percent"] }), evidence, segmentsChecked: result.segmentsChecked, facts };
    const worst = result.hotspots[0];
    return {
      outcome: "issue",
      title: said`Tasks are being logged against nothing`,
      // The dimension is one of our own two names; the rep's token or the task type is the org's.
      summary: named(said`Tasks linked to no record: ${result.hits} of ${result.n} (${result.rate}%).${worst ? said` Worst by ${dimensionWords(worst.dimension)}: ${org(worst.key)}, at ${worst.rate}%.` : ""} This work won't show on any deal, contact or account.`, { worstPct: worst?.rate }),
      recommendation: said`Show these people how to log against the deal, and check any tool that's creating tasks automatically.`,
      recommendationType: "change",
      severity: "low",
      confidence: "high",
      evidence,
      value: notSized(said`We can't say which deals these tasks belonged to.`),
      effort: { size: "XS" },
      owner: "Sales operations",
      segmentsChecked: result.segmentsChecked,
      subjects: result.hotspots.slice(0, 5).map((h) => ({ type: h.dimension, label: h.key })),
      facts,
    };
  },
};

function activityMetrics(ctx: Ctx): Metric[] {
  const shared = (label: string) => ({ domain: DOMAIN, label, exclusions: [] as string[], assumptions: [zoneNote(ctx)] });
  const definitions = {
    linked: { ...shared("Events linked to a record"), id: "activity.event_linked_share", unit: "percent" as const, definition: "Events with a related record, as a share of all events, by month. The value is the latest whole month." },
    won: { ...shared("Activities per won deal"), id: "activity.per_won_deal", unit: "count" as const, definition: "Median tasks, events and emails logged on won deals created in the readable year." },
    lost: { ...shared("Activities per lost deal"), id: "activity.per_lost_deal", unit: "count" as const, definition: "Median tasks, events and emails logged on lost deals created in the readable year." },
  };
  const data = loadActivity(ctx);
  if (data.status !== "ok") return Object.values(definitions).map((d) => ({ ...d, status: "not_measurable", reason: data.reason, evidence: data.evidence }));
  const common = { exclusions: data.exclusions, assumptions: [...definitions.won.assumptions, ...data.assumptions], evidence: data.evidence.slice(0, 2) };
  const { minSample } = ctx.calibration;
  const metrics: Metric[] = [];
  // No metric is published without the deals it's about, the link share included:
  // it says deals are going dark, which can't be stood behind with no deals to hand.
  const pipeline = loadPipeline(ctx);
  if (pipeline.status !== "ok") return Object.values(definitions).map((d) => ({ ...d, ...common, status: "not_measurable", reason: pipeline.reason }));
  const months = fullMonths(data.from, todayIn(ctx));
  const series: SeriesPoint[] = months.map((month) => {
    const rows = data.events.filter((e) => e.month === month);
    const thin = rows.length < minSample;
    const last = new Date(Date.UTC(Number(month.slice(0, 4)), Number(month.slice(5, 7)), 0)).toISOString().slice(0, 10);
    return { date: last, value: thin ? null : Math.round((rows.filter((e) => e.WhatId !== null).length / rows.length) * 1000) / 10, n: rows.length, notMeasurableReason: thin ? belowMinimum(rows.length, "events", minSample) : null };
  });
  const latest = series.filter((p) => p.value !== null).at(-1);
  if (!latest) metrics.push({ ...definitions.linked, ...common, status: "not_measurable", reason: named(said`No whole month has ${minSample} events.`, { minSample }) });
  else metrics.push({ ...definitions.linked, ...common, status: "measured", value: latest.value!, n: data.events.length, dateRange: { from: data.from, to: ctx.window.to }, segments: [], segmentExemptReason: "Shown by month. Team and rep cuts are in the event link check.", series, stats: {} });

  const touches = touchesByDeal(data);
  const count = (d: Deal): number => touches.get(d.Id)?.length ?? 0;
  const deals = closedThisYear(ctx, pipeline.deals, data.from);
  const dims: Record<string, (d: Deal) => string> = { team: (d) => d.team, rep: (d) => ctx.userLabel(d.OwnerId) };
  const unsplit = unsplitLostReason(pipeline, ctx, [definitions.lost.id]);
  const shortWindow = windowUnderYear(ctx.calibration);
  for (const [category, definition] of [["won", definitions.won], ["lost", definitions.lost]] as const) {
    const rows = deals.filter((d) => d.category === category);
    // Lost leaves no decision out (DECISIONS.md 600).
    if (unsplit && category === "lost") metrics.push({ ...definition, ...common, status: "not_measurable", reason: unsplit });
    else if (rows.length < minSample) metrics.push({ ...definition, ...common, status: "not_measurable", reason: named(said`${shortWindow !== null ? (rows.length === 0 ? said`There are no ${category} deals created in the last year and closed in the last ${shortWindow} months, which is below the calibrated minimum of ${minSample}` : said`${rows.length} ${category} deals created in the last year and closed in the last ${shortWindow} months is below the calibrated minimum of ${minSample}`) : belowMinimum(rows.length, `${category} deals created in the last year`, minSample)}.`, { rows: rows.length, minSample, windowMonths: shortWindow }) });
    else metrics.push({ ...definition, ...common, status: "measured", value: median(rows.map(count)), n: rows.length, dateRange: { from: data.from, to: ctx.window.to }, segments: segment(rows, dims, minSample, (group) => median(group.map(count))), segmentExemptReason: null, series: [], stats: {} });
  }
  return metrics;
}

export const activityModule: DomainModule = {
  id: DOMAIN,
  cloud: "sales",
  label: "Activity",
  extractors: [schemaExtractor, usersExtractor, stagesExtractor, opportunitiesExtractor, activityCaptureExtractor, activityExtractor],
  metrics: [activityMetrics],
  rules: [eventLinkCollapse, dealsWithoutActivity, wonAgainstLost, repActivity, unlinkedTasks],
};
