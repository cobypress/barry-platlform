import { printableMoney } from "../engine/money-limit.ts";
import { named } from "../engine/named.ts";
import { said, type Said } from "../engine/org-words.ts";
import { grouped } from "../engine/said-forms.ts";
import { forecastTypesAmbiguous } from "../salesforce/refusal-words.ts";
import { FIELD_SPECS, planFields } from "./fields.ts";
import { monthsBefore, readSoql, soqlDate, soqlDateTime, soqlUpTo, type Extractor, type SourceInfo, type Sourced } from "./types.ts";

export type ForecastTypeRow = { Id: string; DeveloperName: string; IsActive: boolean; IsAmount: boolean };
export type QuotaRow = {
  QuotaOwnerId: string;
  QuotaAmount: number | null;
  StartDate: string;
  ForecastingTypeId: string | null;
  /** Its QuotaAmount was not finite or past MONEY_LIMIT, so it is read as none, as a blank one is (DECISIONS.md 919). Absent otherwise. */
  QuotaAmountTooLarge?: true;
};
export type QuotaData = { types: Sourced<ForecastTypeRow[]>; quotas: Sourced<QuotaRow[]> };

const QUOTA_MONTHS_BACK = 15;

/** Whether a money field as read is no real figure: a number not finite or past MONEY_LIMIT (DECISIONS.md 916, 919). Null and absent are blank, not this. */
export const tooLarge = (amount: unknown): boolean => typeof amount === "number" && !printableMoney(amount);

/** A quota whose amount is no real figure, read as none and marked (DECISIONS.md 919). Any other row is returned as it is. */
export const quotaRead = (q: QuotaRow): QuotaRow => (tooLarge(q.QuotaAmount) ? { ...q, QuotaAmount: null, QuotaAmountTooLarge: true } : q);

/** What a figure that read quotas says of those it counted as not set for being too large (DECISIONS.md 919). Null when none were. */
export function quotasTooLargeNote(quotasTooLarge: number): Said | null {
  if (quotasTooLarge === 1) return named(said`1 quota has an amount that can't be a real figure, so we count it as not set.`, { quotasTooLarge });
  if (quotasTooLarge > 1) return named(said`${grouped(quotasTooLarge)} quotas have an amount that can't be a real figure, so we count them as not set.`, { quotasTooLarge });
  return null;
}

// INVALID_TYPE here means Forecasting isn't turned on, which arrives as
// `unavailable` and becomes not measurable. It's never read as a zero.
export const quotasExtractor: Extractor<QuotaData> = {
  id: "forecast-quotas",
  // 2: a QuotaAmount past MONEY_LIMIT is read as none and its row marked (DECISIONS.md 919), so a
  // checkpoint from 1, which may hold one as read, is read again rather than summed into coverage.
  version: 2,
  async run(ctx) {
    const types = await readSoql<ForecastTypeRow>(ctx, "SELECT Id, DeveloperName, IsActive, IsAmount FROM ForecastingType");
    const quotas = await readSoql<QuotaRow>(ctx, `SELECT QuotaOwnerId, QuotaAmount, StartDate, ForecastingTypeId FROM ForecastingQuota WHERE StartDate >= ${soqlDate(monthsBefore(ctx.now, QUOTA_MONTHS_BACK))}`);
    return { types, quotas: quotas.status === "ok" ? { ...quotas, data: quotas.data.map(quotaRead) } : quotas };
  },
};

/** The one revenue forecast type to read, or why there isn't one. Adding two types together would double count. */
/**
 * The revenue forecast type, or why there isn't one to read. `switchedOff` is
 * set only when Salesforce listed forecast types and none is an active revenue
 * one: a fact about the org's set-up, not about what the connection can see
 * (DECISIONS.md 627). No types at all could be either, so it isn't set then.
 */
export function revenueForecastType(types: ForecastTypeRow[]): { id: string } | { reason: string; switchedOff?: true } {
  if (types.length === 0) return { reason: "Salesforce returned no forecast types, so we can't tell whether Forecasting is in use." };
  const amount = types.filter((t) => t.IsActive && t.IsAmount);
  if (amount.length === 1) return { id: amount[0]!.Id };
  if (amount.length === 0) return { reason: "No revenue forecast type is active, so Forecasting isn't in use for revenue.", switchedOff: true };
  const standard = amount.find((t) => t.DeveloperName === "OpportunityRevenue");
  return standard ? { id: standard.Id } : { reason: forecastTypesAmbiguous(amount.length) };
}

export type PeriodRow = { Id: string; Type: string; StartDate: string; EndDate: string };
export type ForecastItemRow = {
  OwnerId: string;
  PeriodId: string;
  ForecastingTypeId: string;
  ForecastCategoryName: string | null;
  ForecastAmount: number | null;
  /** Absent when the org doesn't have the field: see `missingFields` on the source. */
  AmountWithoutAdjustments?: number | null;
  HasAdjustment?: boolean;
  /**
   * Which of its amounts were not finite or past MONEY_LIMIT, each read as none, as a blank one is
   * (DECISIONS.md 919). Absent otherwise.
   */
  AmountsTooLarge?: Array<"ForecastAmount" | "AmountWithoutAdjustments">;
};

/** What a figure that read forecast amounts says of the rows it counted as having none for being too large (DECISIONS.md 919). Null when none were. */
export function forecastRowsTooLargeNote(rowsTooLarge: number): Said | null {
  if (rowsTooLarge === 1) return named(said`1 forecast row has an amount that can't be a real figure, so we count it as having no amount.`, { rowsTooLarge });
  if (rowsTooLarge > 1) return named(said`${grouped(rowsTooLarge)} forecast rows have an amount that can't be a real figure, so we count them as having no amount.`, { rowsTooLarge });
  return null;
}

/** A forecast row with an amount that is no real figure: that amount read as none, and the row marked (DECISIONS.md 919). Any other row as it is. */
export function forecastItemRead(r: ForecastItemRow): ForecastItemRow {
  const forecast = tooLarge(r.ForecastAmount);
  const before = tooLarge(r.AmountWithoutAdjustments);
  if (!forecast && !before) return r;
  const dropped: NonNullable<ForecastItemRow["AmountsTooLarge"]> = [...(forecast ? ["ForecastAmount" as const] : []), ...(before ? ["AmountWithoutAdjustments" as const] : [])];
  return { ...r, ...(forecast ? { ForecastAmount: null } : {}), ...(before ? { AmountWithoutAdjustments: null } : {}), AmountsTooLarge: dropped };
}

/**
 * A row that would have had both amounts but for one read as none (DECISIONS.md 919): one a figure
 * comparing the two would have used, so it says so. A row with another amount blank wouldn't have been used.
 */
export const forecastRowDropped = (r: ForecastItemRow): boolean =>
  !!r.AmountsTooLarge?.length && (r.ForecastAmount !== null || r.AmountsTooLarge.includes("ForecastAmount")) && (r.AmountWithoutAdjustments != null || r.AmountsTooLarge.includes("AmountWithoutAdjustments"));
export type ForecastFactRow = { OpportunityId: string; ForecastCategoryName: string | null; PeriodId: string };
export type ForecastData = {
  periods: Sourced<PeriodRow[]>;
  items: Sourced<ForecastItemRow[]>;
  facts: Sourced<ForecastFactRow[]>;
  /**
   * Deals closed now and changed since the run's start, read after the facts
   * (DECISIONS.md 466). A deal the deals read holds as open that is here closed
   * after the run's date, so its fact gives the category it has now, not the
   * one it had then. Ids only. `truncated` means it stopped at its row limit,
   * and a part of it can't be used (decision 467).
   */
  closedSinceTheRun: Sourced<string[]>;
};

/**
 * The most forecast rows read: the periods holding today only, never history.
 * A 500-user org's quarter holds about 31,000 open deals, so it's read in full
 * (DECISIONS.md 383). More is a part, and the checks say so.
 */
export const FORECAST_MAX_ROWS = 100_000;

// Only the periods holding today: these objects show the forecast as it stands,
// so an older period says nothing about what was forecast back then.
export const forecastExtractor: Extractor<ForecastData> = {
  id: "forecast",
  // 4: the deals closed since the run's date are read beside the facts, so the
  // Commit figures can leave out a deal whose category then can't be read
  // (DECISIONS.md 466). A version 3 checkpoint has no such list, and its facts
  // may have been read after a deal open at the run's date had closed.
  // 5: a forecast row's amount past MONEY_LIMIT is read as none and the row marked (DECISIONS.md 919), so
  // a checkpoint from 4, which may hold one as read, is read again rather than set against the others.
  version: 5,
  // Nothing is kept under this key now. It's declared only so pages a run
  // stopped on the earlier keyset read left behind are cleared (decision 467).
  partialKeys: ["closed-since-the-run"],
  async run(ctx) {
    const today = soqlDate(ctx.now);
    const periods = await readSoql<PeriodRow>(ctx, `SELECT Id, Type, StartDate, EndDate FROM Period WHERE Type IN ('Month', 'Quarter') AND StartDate <= ${today} AND EndDate >= ${today}`);
    const ids = periods.status === "ok" ? periods.data.map((p) => `'${p.Id}'`).join(", ") : "";
    const inPeriods = ids ? `PeriodId IN (${ids})` : "";
    const plan = planFields(ctx, FIELD_SPECS.forecastingItem);
    const itemSoql = `SELECT ${plan.ok ? plan.select : FIELD_SPECS.forecastingItem.required.join(", ")} FROM ForecastingItem`;
    const factSoql = "SELECT OpportunityId, ForecastCategoryName, PeriodId FROM ForecastingFact";
    // Closing a deal changes it, so one closed after the run's date, whenever,
    // is closed now and changed since its start. Read after the facts, so a deal
    // closed while they were read is here too.
    const closedWhere = `IsClosed = true AND LastModifiedDate >= ${soqlDateTime(ctx.now)} AND ${soqlUpTo("CreatedDate", ctx.now)}`;
    const closedSoql = `SELECT Id FROM Opportunity WHERE ${closedWhere}`;
    const closedSource: SourceInfo = { kind: "soql", api: "rest", query: closedSoql };
    if (!ids) {
      const reason = periods.status === "ok" ? "Salesforce returned no period holding today." : `Periods couldn't be read: ${periods.reason}`;
      return {
        periods,
        items: { status: "unavailable", reason, source: { kind: "soql", api: "rest", query: itemSoql } },
        facts: { status: "unavailable", reason, source: { kind: "soql", api: "rest", query: factSoql } },
        closedSinceTheRun: { status: "unavailable", reason, source: closedSource },
      };
    }
    const read: Sourced<ForecastItemRow[]> = plan.ok
      ? await readSoql(ctx, `${itemSoql} WHERE ${inPeriods}`, { maxRecords: FORECAST_MAX_ROWS, missingFields: plan.missing })
      : { status: "unavailable", reason: plan.reason, source: { kind: "soql", api: "rest", query: `${itemSoql} WHERE ${inPeriods}` } };
    const items: Sourced<ForecastItemRow[]> = read.status === "ok" ? { ...read, data: read.data.map(forecastItemRead) } : read;
    const facts = await readSoql<ForecastFactRow>(ctx, `${factSoql} WHERE ${inPeriods}`, { maxRecords: FORECAST_MAX_ROWS });
    // Read whole, from its first row, every time the step runs: set against facts
    // read afresh, pages kept from before a stop would miss a deal closed since
    // the stop (DECISIONS.md 467).
    const closed = await readSoql<{ Id: string }>(ctx, closedSoql, { maxRecords: FORECAST_MAX_ROWS });
    const closedSinceTheRun: Sourced<string[]> = closed.status === "ok" ? { ...closed, data: closed.data.map((r) => r.Id) } : closed;
    return { periods, items, facts, closedSinceTheRun };
  },
};
