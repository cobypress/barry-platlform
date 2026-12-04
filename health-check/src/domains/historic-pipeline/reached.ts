import { named } from "../../engine/named.ts";
import { said, type Said } from "../../engine/org-words.ts";
import type { RuleContext } from "../../engine/rule.ts";
import { localDay, zoneOf } from "../time-zone.ts";
import type { Deal, HistoryAnalysis, PipelineData } from "./cohort.ts";
import { hasOpenStage, quantile } from "./metrics.ts";
import { daysToClose, openPathOf, type PathDeal, type Paths } from "./paths/variants.ts";

// Deals chosen by when they reached a stage (DECISIONS.md 706) or were made
// (the path insights, 712), never by when they closed. Chosen by when they
// closed, a sample over-counts whichever outcome closes faster whenever deals
// arrive faster or slower than before: the stage probabilities named a true
// setting in 40 of 100 simulated shrinking orgs, and the path insights, where
// only the won deals that skipped a stage closed sooner, raised a gap that
// wasn't there in up to 66% of orgs in a cell.
//
// A stage's period runs from the start of the window to the run's date less
// the stage's maturity lag, the time within which LAG_QUANTILE of the closed
// deals that reached it had closed, counted from the day each entered the
// period, so nearly every deal in it has closed; a figure is read from a period
// only while at most OPEN_SHARE of its deals are still open, and the few that
// are are counted both ways by the reader.

type Ctx = Omit<RuleContext, "metrics">;
type Ready = Extract<PipelineData, { status: "ok" }>;

const DAY = 86_400_000;
/** The share of closed deals that reached a stage whose time to close sets the stage's maturity lag. */
export const LAG_QUANTILE = 0.9;
/** A stage's period may hold at most this share of deals still open; more, and it isn't read. */
export const OPEN_SHARE = 0.05;

/** A deal as a reached-stage cohort reads it: open or closed, with when it first entered each open stage. */
export type CohortDeal = PathDeal & { open: boolean; reachedAt: Map<string, number>; closedAtMs: number | null };

/** A deal reached a stage when its own stage history shows it there. Nothing before the first recorded stage is inferred. */
export const reached = (d: Pick<PathDeal, "path">, stage: string): boolean => d.path.includes(stage);

/** When the deal first entered each open stage, from its stage history. */
function reachedTimes(deal: Deal, open: (stage: string) => boolean): Map<string, number> {
  const at = new Map<string, number>();
  for (const row of deal.history) if (open(row.StageName) && !at.has(row.StageName)) at.set(row.StageName, new Date(row.CreatedDate).getTime());
  return at;
}

/** Deals created before the org's stage history starts can't show every stage they were in, so they aren't compared. */
export function comparable<T extends PathDeal>(ctx: Ctx, p: { closed: T[] } | Pick<Paths, "closed">, historyStart: string | null): T[] {
  const deals = p.closed as T[];
  if (!historyStart) return deals;
  const zone = zoneOf(ctx);
  return deals.filter((d) => localDay(new Date(d.deal.CreatedDate), zone) >= historyStart);
}

/** Every deal with a recorded open stage, open or closed, whenever it closed, and those left out as made before the history starts. */
export function cohortDeals(ctx: Ctx, data: Ready): { deals: CohortDeal[]; beforeHistory: number; before: CohortDeal[] } {
  const open = (stage: string): boolean => data.stages.categoryOf(stage) === "open";
  const all: CohortDeal[] = data.deals.filter((d) => hasOpenStage(d, data)).map((deal) => {
    const isOpen = deal.category === "open";
    return { id: deal.Id, deal, path: openPathOf(deal, data.stages), won: deal.category === "won", days: isOpen ? 0 : daysToClose(deal), open: isOpen, reachedAt: reachedTimes(deal, open), closedAtMs: isOpen ? null : deal.closedAt.getTime() };
  });
  const deals = comparable(ctx, { closed: all }, data.historyStart);
  const kept = new Set(deals);
  return { deals, beforeHistory: all.length - deals.length, before: all.filter((d) => !kept.has(d)) };
}

/**
 * The deals the probability comparison and the path insights count: the
 * reached-stage cohort, every deal with a recorded open stage, open or closed,
 * made since the stage history starts (DECISIONS.md 910). Each stage or
 * comparison takes its own from these by when they reached it.
 */
export const REACHED_COHORT: HistoryAnalysis = { population: (ctx, data) => cohortDeals(ctx, data).deals.map((d) => d.deal) };

/** The calendar day `days` after `day`. */
export const dayPlus = (day: string, days: number): string => new Date(Date.parse(`${day}T00:00:00Z`) + days * DAY).toISOString().slice(0, 10);

/** The deals that reached a stage in its period: the lag, the period's two ends as local days, and who is in it. */
export type Period = {
  stage: string;
  /** Days within which LAG_QUANTILE of the closed deals that reached it had closed; null with none closed. */
  lagDays: number | null;
  /** The period: reached the stage (or made) from `from` to `to`. Null when no day fits. `to` is still set then, so a reason can say why. */
  from: string | null;
  to: string | null;
  /** Deals that reached it in the period, open or closed, and the closed ones. */
  cohort: CohortDeal[];
  closed: CohortDeal[];
  open: number;
  /** More than OPEN_SHARE of the period's deals still open. */
  tooOpen: boolean;
  /** The local day a deal reached the stage (or was made). */
  dayOf: (d: CohortDeal) => string;
  /** Deals made before the stage history starts that reached the stage in the period: left out, so a sentence must say so. */
  leftOut: number;
  /** The day the period would start: the window's start, or the stage history's if later. */
  start: string;
  /**
   * No period only because the stage history starts after the day it would end:
   * the window alone would have one (DECISIONS.md 886, 890). Said with
   * `historyTooRecentSaid`, never as deals too slow to close or too few won and
   * lost. The lag is left unsaid: it is read from the deals already closed, so
   * with young history it describes only the quick ones.
   */
  historyTooRecent: boolean;
};

/**
 * A stage's period and the deals that reached it in it. `by`: when a deal enters
 * the period, on the day it reached the stage (706) or on the day it was created,
 * for a comparison whose sides could reach the stage at different speeds. The
 * period starts at the window's start, or the day the stage history starts if
 * that is later (712): before it, no deal can be seen reaching a stage, and the
 * deals made before it are left out (`history.before`, counted in `leftOut`).
 */
export function periodOf(ctx: Ctx, deals: CohortDeal[], stage: string, by: "reached" | "created", history: { start: string | null; before: CohortDeal[] }): Period {
  const zone = zoneOf(ctx);
  const there = deals.filter((d) => reached(d, stage));
  const startOf = (d: CohortDeal): number => (by === "reached" ? d.reachedAt.get(stage)! : new Date(d.deal.CreatedDate).getTime());
  const durations = there.filter((d) => d.closedAtMs !== null).map((d) => Math.max(0, (d.closedAtMs! - startOf(d)) / DAY));
  const lagDays = durations.length ? Math.ceil(quantile(durations, LAG_QUANTILE)) : null;
  const to = lagDays === null ? null : localDay(new Date(ctx.now.getTime() - lagDays * DAY), zone);
  const start = history.start !== null && history.start > ctx.window.from ? history.start : ctx.window.from;
  const from = to !== null && to >= start ? start : null;
  const dayOf = (d: CohortDeal): string => localDay(new Date(startOf(d)), zone);
  const inside = (d: CohortDeal): boolean => from !== null && to !== null && dayOf(d) >= from && dayOf(d) <= to;
  const cohort = there.filter(inside);
  const closed = cohort.filter((d) => !d.open);
  const open = cohort.length - closed.length;
  const leftOut = history.before.filter((d) => reached(d, stage) && inside(d)).length;
  const historyTooRecent = from === null && to !== null && history.start !== null && history.start > to && to >= ctx.window.from;
  return { stage, lagDays, from, to, cohort, closed, open, tooOpen: cohort.length > 0 && open > OPEN_SHARE * cohort.length, dayOf, leftOut, start, historyTooRecent };
}

const MONTHS: ReadonlyArray<() => Said> = [
  () => said`January`, () => said`February`, () => said`March`, () => said`April`, () => said`May`, () => said`June`,
  () => said`July`, () => said`August`, () => said`September`, () => said`October`, () => said`November`, () => said`December`,
];
const monthOf = (day: string): Said => MONTHS[Number(day.slice(5, 7)) - 1]!();

/** A calendar day in full, as "21 September 2026", so the period is one the customer can check. */
export const daySaid = (day: string): Said => said`${Number(day.slice(8, 10))} ${monthOf(day)} ${Number(day.slice(0, 4))}`;

/**
 * The day stage history begins, as a sentence may say it beside the check's own
 * date (DECISIONS.md 876, 890). The check's date is printed as the UTC day of its
 * moment (the documents) or the London day (the portal), never earlier than the
 * UTC day, and history days are the org's: so a day is printed only when it is
 * on or before both the org's day and the UTC day of the check. East of UTC the
 * org's day can be a day ahead: then it is "the day of this check", and a
 * history read after the check's moment begins "after the day of this check".
 */
export type HistoryDay = { kind: "on"; day: string } | { kind: "check_day" } | { kind: "after" };
export function historyDayOf(ctx: Ctx, start: string): HistoryDay {
  const today = localDay(ctx.now, zoneOf(ctx));
  if (start <= today && start <= ctx.now.toISOString().slice(0, 10)) return { kind: "on", day: start };
  return start <= today ? { kind: "check_day" } : { kind: "after" };
}

/** "begins on 31 October 2026", or the words for a day that can't be printed beside the check's. */
export const beginsSaid = (h: HistoryDay): Said =>
  h.kind === "on" ? said`begins on ${daySaid(h.day)}` : h.kind === "check_day" ? said`begins on the day of this check` : said`begins after the day of this check`;

/**
 * Why there is no period when the stage history began too lately (DECISIONS.md
 * 886, 890): the day it begins and what the code can stand behind, with no
 * figure for how long deals take, which young history can't give.
 */
export function historyTooRecentSaid(ctx: Ctx, start: string): Said {
  const h = historyDayOf(ctx, start);
  const text = said`Stage history ${beginsSaid(h)}. That is not yet long enough to compare stages: we only count deals that have had time to close since they reached a stage, and how long that takes is not yet known. Later checks will measure deals from ${h.kind === "after" ? said`the day it begins` : said`that day`}.`;
  // The day, the one figure, named for the strict check when it is printed.
  return h.kind === "on" ? named(text, { historyStart: [h.day, "date"] }) : text;
}
