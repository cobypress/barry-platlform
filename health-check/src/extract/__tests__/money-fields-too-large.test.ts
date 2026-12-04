import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { ALL_MODULES } from "../../domains/index.ts";
import { writeCheckpoint } from "../../engine/checkpoint.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { checkedDigest } from "../../digest/checked.ts";
import { buildReport } from "../../narrative/sections.ts";
import { executiveHtml } from "../../render/executive.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { loadRun } from "../../render/render-run.ts";
import { pageText } from "../../worker/portal-documents.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { clone, loadExtracts, tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator, SYNTHETIC_RECORDS, type OrgRecords } from "../../testing/simulator.ts";
import * as org from "../../testing/synthetic-org.ts";
import { campaignRead, campaignsTooLargeNote, type LeadExtract } from "../leads.ts";
import { forecastItemRead, quotaRead, type ForecastData, type QuotaData } from "../forecast.ts";
import { quoteRead, type CpqQuotes } from "../cpq.ts";

// DECISIONS.md 919: a quota, forecast, quote or campaign-cost amount that is not finite or is past 1e15 is
// read as none, as a blank one is (decision 916 did this for a deal's Amount), counted, and said by each
// figure that reads it. Where the sentence for a blank one would then be untrue, the case has its own words.

const QUOTA_NOTE = "1 quota has an amount too large to be a real figure, so we count it as not set.";
const FORECAST_NOTE = "1 forecast row has an amount too large to be a real figure, so we count it as having no amount.";
const QUOTE_NOTE = "1 quote has an amount too large to be a real figure, so we count it as having no amount.";
const CAMPAIGN_NOTE = "1 campaign has an actual cost too large to be a real figure, so we count it as having no cost recorded.";

type Quota = (typeof org.QUOTAS)[number];
type Campaign = (typeof org.CAMPAIGNS)[number];
const REVENUE = org.FORECAST_TYPES.find((t) => t.IsAmount)!.Id;
const T = Date.parse(org.AS_OF);

/** The won deal closed latest by the org's date: its quote is in every quote check's window. */
const lastWon = org.pipeline.opportunities.filter((o) => o.IsWon && Date.parse(`${o.CloseDate}T00:00:00Z`) <= T).sort((a, b) => b.CloseDate.localeCompare(a.CloseDate))[0]!;

/** The synthetic org with one of each amount planted past the limit (`one`), or every one each check reads (`all`). */
function planted(how: "one" | "all"): { records: OrgRecords; quotas: Quota[]; campaigns: Campaign[] } {
  const quotas = clone(org.QUOTAS);
  const campaigns = clone(org.CAMPAIGNS);
  const forecastItems = clone(org.FORECAST_ITEMS);
  const cpqQuotes = clone(org.CPQ_QUOTES);
  if (how === "one") {
    quotas.find((q) => q.QuotaOwnerId === org.userId(1) && q.ForecastingTypeId === REVENUE)!.QuotaAmount = 2e15;
    forecastItems.find((i) => i.ForecastCategoryName === "Commit" && i.ForecastingTypeId === REVENUE)!.AmountWithoutAdjustments = 3e15;
    cpqQuotes.find((q) => q.SBQQ__Opportunity2__c === lastWon.Id)!.SBQQ__ListAmount__c = 5e15;
    campaigns.find((c) => c.Type === "Webinar")!.ActualCost = 2e15;
  } else {
    for (const q of quotas) if (q.ForecastingTypeId === REVENUE) q.QuotaAmount = 2e15;
    for (const i of forecastItems) if (i.ForecastCategoryName === "Commit") i.ForecastAmount = -4e15;
    for (const q of cpqQuotes) q.SBQQ__NetAmount__c = 6e15;
    for (const c of campaigns) if (c.ActualCost !== null) c.ActualCost = 7e15;
  }
  return { records: { ...SYNTHETIC_RECORDS, forecastItems, cpqQuotes }, quotas, campaigns };
}

/**
 * A run of every area on the org given. Quotas and campaigns are read by the simulator from the synthetic
 * org's own lists, so they are put in place for the run and put back after.
 */
async function run(org_: ReturnType<typeof planted> | null, outDir = tempDir(), resume?: string) {
  const quotas = [...org.QUOTAS];
  const campaigns = [...org.CAMPAIGNS];
  if (org_) {
    org.QUOTAS.splice(0, org.QUOTAS.length, ...org_.quotas);
    org.CAMPAIGNS.splice(0, org.CAMPAIGNS.length, ...org_.campaigns);
  }
  try {
    return await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: ALL_MODULES, outDir, now: new Date(org.AS_OF), transport: new Simulator(org_ ? { records: org_.records } : {}), connectedUser: org.CONNECTED_USER, log: () => {}, ...(resume ? { resume } : {}) });
  } finally {
    org.QUOTAS.splice(0, org.QUOTAS.length, ...quotas);
    org.CAMPAIGNS.splice(0, org.CAMPAIGNS.length, ...campaigns);
  }
}

const finding = (findings: Finding[], ruleId: string): Finding => findings.find((f) => f.ruleId === ruleId)!;
const metric = (metrics: Metric[], id: string): Metric => metrics.find((m) => m.id === id)!;
const ok = <T>(s: { status: string; data?: T }): T => (s.status === "ok" ? s.data! : assert.fail("not read"));

describe("each amount read past the limit, or not finite, is read as none and marked", () => {
  test("a quota", () => {
    for (const amount of [2e15, -2e15, Infinity, -Infinity, Number.NaN]) assert.deepEqual(quotaRead({ QuotaOwnerId: "005", QuotaAmount: amount, StartDate: "2026-10-01", ForecastingTypeId: null }), { QuotaOwnerId: "005", QuotaAmount: null, StartDate: "2026-10-01", ForecastingTypeId: null, QuotaAmountTooLarge: true });
    // At the limit, or blank, it is as read: the same row, so an ordinary checkpoint doesn't change.
    for (const amount of [1e15, -1e15, 0, null]) {
      const row = { QuotaOwnerId: "005", QuotaAmount: amount, StartDate: "2026-10-01", ForecastingTypeId: null };
      assert.equal(quotaRead(row), row);
    }
  });

  test("a forecast row: only the amount past it", () => {
    const row = { OwnerId: "005", PeriodId: "026", ForecastingTypeId: "0Db", ForecastCategoryName: "Commit", ForecastAmount: 10, AmountWithoutAdjustments: Infinity, HasAdjustment: true };
    assert.deepEqual(forecastItemRead(row), { ...row, AmountWithoutAdjustments: null, AmountTooLarge: true });
    assert.deepEqual(forecastItemRead({ ...row, ForecastAmount: -3e15, AmountWithoutAdjustments: 10 }), { ...row, ForecastAmount: null, AmountWithoutAdjustments: 10, AmountTooLarge: true });
    // A row without the optional field keeps it absent.
    const { AmountWithoutAdjustments: _a, HasAdjustment: _h, ...bare } = row;
    assert.equal(forecastItemRead(bare), bare);
    assert.ok(!("AmountWithoutAdjustments" in forecastItemRead({ ...bare, ForecastAmount: 2e15 })));
  });

  test("a quote: only the amount past it", () => {
    const quote = { Id: "a1Q", Name: "Q-1", OwnerId: "005", SBQQ__Opportunity2__c: "006", SBQQ__ListAmount__c: 100, SBQQ__NetAmount__c: 90, CreatedDate: "2026-10-01T00:00:00.000+0000" };
    assert.deepEqual(quoteRead({ ...quote, SBQQ__NetAmount__c: Infinity }), { ...quote, SBQQ__NetAmount__c: null, AmountTooLarge: true });
    assert.deepEqual(quoteRead({ ...quote, SBQQ__ListAmount__c: 5e15 }), { ...quote, SBQQ__ListAmount__c: null, AmountTooLarge: true });
    assert.equal(quoteRead(quote), quote);
  });

  test("a campaign's cost", () => {
    assert.deepEqual(campaignRead({ Id: "701", Type: "Webinar", ActualCost: -Infinity }), { Id: "701", Type: "Webinar", ActualCost: null, ActualCostTooLarge: true });
    const blank = { Id: "701", Type: "Webinar", ActualCost: null };
    assert.equal(campaignRead(blank), blank);
    assert.equal(campaignsTooLargeNote(2), "2 campaigns have an actual cost too large to be a real figure, so we count them as having no cost recorded.");
  });
});

// The runs one after another, as each puts the org's quotas and campaigns in place for itself.
const res = await run(planted("one"));
const every = await run(planted("all"));

describe("one of each planted past the limit", () => {
  const { input, pseudonyms } = loadRun(res.dir);

  test("the steps read each as none, marked", () => {
    const extracts = loadExtracts(res.dir);
    const quotas = ok((extracts.get("forecast-quotas") as QuotaData).quotas);
    assert.deepEqual(quotas.filter((q) => q.QuotaAmountTooLarge).map((q) => [q.QuotaOwnerId, q.QuotaAmount]), [[org.userId(1), null]]);
    const items = ok((extracts.get("forecast") as ForecastData).items);
    assert.equal(items.filter((i) => i.AmountTooLarge && i.AmountWithoutAdjustments === null && i.ForecastAmount !== null).length, 1);
    const quotes = ok((extracts.get("cpq-quotes") as CpqQuotes).quotes);
    assert.deepEqual(quotes.filter((q) => q.AmountTooLarge).map((q) => [q.SBQQ__Opportunity2__c, q.SBQQ__ListAmount__c]), [[lastWon.Id, null]]);
    const campaigns = ok((extracts.get("leads") as LeadExtract).campaigns);
    assert.deepEqual(campaigns.filter((c) => c.ActualCostTooLarge).map((c) => [c.Type, c.ActualCost]), [["Webinar", null]]);
  });

  test("each figure that reads one says so, and the pages print no 'not measured'", () => {
    assert.ok(finding(input.findings, "cur.coverage").summary.endsWith(QUOTA_NOTE), finding(input.findings, "cur.coverage").summary);
    assert.ok(finding(input.findings, "fct.quota-gaps").summary.endsWith(QUOTA_NOTE));
    assert.ok(metric(input.metrics, "forecast.commit_against_quota").assumptions.includes(QUOTA_NOTE));
    assert.ok(finding(input.findings, "fct.manager-adjustments").summary.endsWith(FORECAST_NOTE));
    for (const id of ["cpq.discount-leakage", "cpq.discount-approvals", "cpq.quote-to-order"]) assert.ok(finding(input.findings, id).summary.endsWith(QUOTE_NOTE), id);
    const campaign = finding(input.findings, "lead.campaign-return");
    assert.ok(campaign.summary.endsWith(CAMPAIGN_NOTE));
    assert.deepEqual(campaign.evidence[0]!.exclusions, ["1 campaign with no actual cost recorded", "1 campaign with an actual cost too large to be a real figure"]);
    // Said only where the amount is read: not on a check that reads the step for something else.
    for (const id of ["fct.forecasting-in-use", "cpq.renewals-not-started", "lead.conversion-by-source"]) {
      const f = finding(input.findings, id);
      assert.ok(f, id);
      assert.ok(![QUOTA_NOTE, FORECAST_NOTE, QUOTE_NOTE, CAMPAIGN_NOTE].some((n) => f.summary.includes(n)), id);
    }
    const report = buildReport(input);
    for (const html of [fullReportHtml(report, pseudonyms), executiveHtml(report, pseudonyms)]) assert.doesNotMatch(pageText(html), /not measured/i);
  });

  test("the notes' figures trace", () => {
    const named = JSON.parse(readFileSync(join(res.dir, "named-values.json"), "utf8")) as Record<string, Record<string, number>>;
    const checked = checkedDigest({ input, pseudonyms, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", named });
    assert.equal(checked.unmatched, 0);
    assert.ok(checked.strictShadow?.ok);
  });
});

describe("every one a check reads planted past the limit", () => {
  const { input } = loadRun(every.dir);

  test("where 'none' would be untrue, the reason has its own words", () => {
    const reason = (id: string) => finding(input.findings, id).notMeasurableReason;
    assert.equal(finding(input.findings, "cur.coverage").status, "not_measurable");
    assert.match(reason("cur.coverage")!, /^No deal owner has a revenue quota we can use for the quarter starting 2026-10-01\. \d+ quotas have an amount too large to be a real figure, so we count them as not set\.$/);
    assert.equal(reason("fct.manager-adjustments"), "There are no Commit forecast rows with amounts we can compare. 4 forecast rows have an amount too large to be a real figure, so we count them as having no amount.");
    assert.match(reason("lead.campaign-return")!, /^No campaign has an actual cost we can use, so a return can't be worked out\. \d+ campaigns have an actual cost too large to be a real figure, so we count them as having no cost recorded\.$/);
    assert.match(reason("cpq.discount-leakage")!, /we need \d+ to compare discounts fairly\. \d+ quotes have an amount too large to be a real figure, so we count them as having no amount\.$/);
    const quota = metric(input.metrics, "forecast.commit_against_quota");
    assert.match(quota.status === "not_measurable" ? quota.reason : "", /^No deal owner has a revenue quota we can use/);
  });
});

describe("a run in flight with these steps done at their earlier versions", async () => {
  // As a run in flight before this change left it: the four steps done at their old versions, each
  // checkpoint holding its amount past the limit as read. Resumed, each is read again, so nothing is summed.
  const org_ = planted("one");
  const fresh = await run(org_);
  const first = await run(org_);
  const OLD: Record<string, number> = { "forecast-quotas": 1, forecast: 4, "cpq-quotes": 1, leads: 3 };
  const path = join(first.dir, "run.json");
  const state = JSON.parse(readFileSync(path, "utf8")) as { status: string; steps: Array<{ id: string; version: number }> };
  state.status = "stopped_budget";
  for (const step of state.steps) if (step.id in OLD) step.version = OLD[step.id]!;
  writeFileSync(path, JSON.stringify(state));
  const checkpoint = <T>(id: string): T => loadExtracts(first.dir).get(id) as T;
  const asRead = <T extends object>(rows: T[], marker: string, put: (row: T) => T): T[] => rows.map((r) => (marker in r ? (({ [marker]: _m, ...rest }) => put(rest as T))(r as Record<string, unknown>) : r));
  const quotas = checkpoint<QuotaData>("forecast-quotas");
  writeCheckpoint(join(first.dir, "checkpoints", "forecast-quotas.json"), { ...quotas, quotas: { ...quotas.quotas, data: asRead(ok(quotas.quotas), "QuotaAmountTooLarge", (q) => ({ ...q, QuotaAmount: 2e15 })) } });
  const forecast = checkpoint<ForecastData>("forecast");
  writeCheckpoint(join(first.dir, "checkpoints", "forecast.json"), { ...forecast, items: { ...forecast.items, data: asRead(ok(forecast.items), "AmountTooLarge", (i) => ({ ...i, AmountWithoutAdjustments: 3e15 })) } });
  const cpq = checkpoint<CpqQuotes>("cpq-quotes");
  writeCheckpoint(join(first.dir, "checkpoints", "cpq-quotes.json"), { ...cpq, quotes: { ...cpq.quotes, data: asRead(ok(cpq.quotes), "AmountTooLarge", (q) => ({ ...q, SBQQ__ListAmount__c: 5e15 })) } });
  const leads = checkpoint<LeadExtract>("leads");
  writeCheckpoint(join(first.dir, "checkpoints", "leads.json"), { ...leads, campaigns: { ...leads.campaigns, data: asRead(ok(leads.campaigns), "ActualCostTooLarge", (c) => ({ ...c, ActualCost: 2e15 })) } });
  const resumed = await run(org_, dirname(first.dir), first.run.id);

  test("reads each again at its new version, and every figure is a straight run's", () => {
    assert.deepEqual(Object.keys(OLD).map((id) => resumed.run.steps.find((s) => s.id === id)?.version), [2, 5, 2, 4]);
    for (const id of Object.keys(OLD)) assert.deepEqual(loadExtracts(resumed.dir).get(id), loadExtracts(fresh.dir).get(id), id);
    assert.deepEqual(resumed.output!.findings.map((f) => [f.ruleId, f.status, f.summary, f.notMeasurableReason]), fresh.output!.findings.map((f) => [f.ruleId, f.status, f.summary, f.notMeasurableReason]));
    assert.deepEqual(resumed.output!.metrics, fresh.output!.metrics);
  });
});
