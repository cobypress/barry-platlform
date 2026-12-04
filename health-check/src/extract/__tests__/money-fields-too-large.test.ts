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
import { forecastItemRead, forecastRowDropped, quotaRead, type ForecastData, type QuotaData } from "../forecast.ts";
import { quoteDropped, quoteRead, type CpqQuotes } from "../cpq.ts";

// DECISIONS.md 919: a quota, forecast, quote or campaign-cost amount that is not finite or is past 1e15 is
// read as none, as a blank one is (decision 916 did this for a deal's Amount), counted, and said by each
// figure that reads it. Where the sentence for a blank one would then be untrue, the case has its own words.

const QUOTA_NOTE = "1 quota has an amount that can't be a real figure, so we count it as not set.";
const FORECAST_NOTE = "1 forecast row has an amount that can't be a real figure, so we count it as having no amount.";
const QUOTE_NOTE = "1 quote has an amount that can't be a real figure, so we count it as having no amount.";
const CAMPAIGN_NOTE = "1 campaign has an actual cost that can't be a real figure, so we count it as having no cost recorded.";

type Quota = (typeof org.QUOTAS)[number];
type Campaign = (typeof org.CAMPAIGNS)[number];
const REVENUE = org.FORECAST_TYPES.find((t) => t.IsAmount)!.Id;
const T = Date.parse(org.AS_OF);

/** The won deal closed latest by the org's date: its quote is in every quote check's window. */
const lastWon = org.pipeline.opportunities.filter((o) => o.IsWon && Date.parse(`${o.CloseDate}T00:00:00Z`) <= T).sort((a, b) => b.CloseDate.localeCompare(a.CloseDate))[0]!;

/** The lost deal closed latest by the org's date: its quote feeds the discount comparison, never the won-only checks. */
const lastLost = org.pipeline.opportunities.filter((o) => o.IsClosed && !o.IsWon && o.StageName === "Closed Lost" && Date.parse(`${o.CloseDate}T00:00:00Z`) <= T).sort((a, b) => b.CloseDate.localeCompare(a.CloseDate))[0]!;

/**
 * The synthetic org with amounts planted past the limit:
 * - `one`: one of each, each on a row its check reads;
 * - `all`: every one each check reads;
 * - `edges`: what is left once one is dropped reads as zero or none: Commit rows and revenue quotas all 0 but
 *   one too large, no quote ordered or discounted, and one won deal's quote too large;
 * - `sparse`: one dropped where the figure doesn't change: a second quota for a rep who has one, a quota of a
 *   manager who owns no deals, and the quote of a lost deal only.
 */
function planted(how: "one" | "all" | "edges" | "sparse"): { records: OrgRecords; quotas: Quota[]; campaigns: Campaign[] } {
  const quotas = clone(org.QUOTAS);
  const campaigns = clone(org.CAMPAIGNS);
  const forecastItems = clone(org.FORECAST_ITEMS);
  const cpqQuotes = clone(org.CPQ_QUOTES);
  const revenueQuota = (n: number) => quotas.find((q) => q.QuotaOwnerId === org.userId(n) && q.ForecastingTypeId === REVENUE)!;
  if (how === "one") {
    revenueQuota(1).QuotaAmount = 2e15;
    forecastItems.find((i) => i.ForecastCategoryName === "Commit" && i.ForecastingTypeId === REVENUE)!.AmountWithoutAdjustments = 3e15;
    cpqQuotes.find((q) => q.SBQQ__Opportunity2__c === lastWon.Id)!.SBQQ__ListAmount__c = 5e15;
    campaigns.find((c) => c.Type === "Webinar")!.ActualCost = 2e15;
  } else if (how === "all") {
    for (const q of quotas) if (q.ForecastingTypeId === REVENUE) q.QuotaAmount = 2e15;
    for (const i of forecastItems) if (i.ForecastCategoryName === "Commit") i.ForecastAmount = -4e15;
    for (const q of cpqQuotes) q.SBQQ__NetAmount__c = 6e15;
    for (const c of campaigns) if (c.ActualCost !== null) c.ActualCost = 7e15;
  } else if (how === "edges") {
    for (const i of forecastItems) if (i.ForecastCategoryName === "Commit") Object.assign(i, { AmountWithoutAdjustments: 0, ForecastAmount: 0, HasAdjustment: false });
    forecastItems.find((i) => i.ForecastCategoryName === "Commit")!.AmountWithoutAdjustments = 3e15;
    for (const q of quotas) if (q.ForecastingTypeId === REVENUE) q.QuotaAmount = 0;
    revenueQuota(1).QuotaAmount = 2e15;
    for (const q of cpqQuotes) Object.assign(q, { SBQQ__ListAmount__c: q.SBQQ__NetAmount__c, SBQQ__Ordered__c: false });
    cpqQuotes.find((q) => q.SBQQ__Opportunity2__c === lastWon.Id)!.SBQQ__ListAmount__c = 5e15;
  } else {
    quotas.push({ ...revenueQuota(1), QuotaAmount: 2e15 });
    revenueQuota(12).QuotaAmount = 2e15;
    cpqQuotes.find((q) => q.SBQQ__Opportunity2__c === lastLost.Id)!.SBQQ__ListAmount__c = 5e15;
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
    assert.deepEqual(forecastItemRead(row), { ...row, AmountWithoutAdjustments: null, AmountsTooLarge: ["AmountWithoutAdjustments"] });
    assert.deepEqual(forecastItemRead({ ...row, ForecastAmount: -3e15, AmountWithoutAdjustments: 10 }), { ...row, ForecastAmount: null, AmountWithoutAdjustments: 10, AmountsTooLarge: ["ForecastAmount"] });
    // Used but for the drop only where the other amount is there: one blank beside it had nothing to compare.
    assert.equal(forecastRowDropped(forecastItemRead(row)), true);
    assert.equal(forecastRowDropped(forecastItemRead({ ...row, ForecastAmount: null })), false);
    assert.equal(forecastRowDropped(forecastItemRead({ ...row, ForecastAmount: 2e15 })), true);
    // A row without the optional field keeps it absent.
    const { AmountWithoutAdjustments: _a, HasAdjustment: _h, ...bare } = row;
    assert.equal(forecastItemRead(bare), bare);
    assert.ok(!("AmountWithoutAdjustments" in forecastItemRead({ ...bare, ForecastAmount: 2e15 })));
  });

  test("a quote: only the amount past it", () => {
    const quote = { Id: "a1Q", Name: "Q-1", OwnerId: "005", SBQQ__Opportunity2__c: "006", SBQQ__ListAmount__c: 100, SBQQ__NetAmount__c: 90, CreatedDate: "2026-10-01T00:00:00.000+0000" };
    assert.deepEqual(quoteRead({ ...quote, SBQQ__NetAmount__c: Infinity }), { ...quote, SBQQ__NetAmount__c: null, AmountsTooLarge: ["SBQQ__NetAmount__c"] });
    assert.deepEqual(quoteRead({ ...quote, SBQQ__ListAmount__c: 5e15 }), { ...quote, SBQQ__ListAmount__c: null, AmountsTooLarge: ["SBQQ__ListAmount__c"] });
    assert.equal(quoteDropped(quoteRead({ ...quote, SBQQ__ListAmount__c: 5e15 })), true);
    assert.equal(quoteDropped(quoteRead({ ...quote, SBQQ__ListAmount__c: 5e15, SBQQ__NetAmount__c: null })), false);
    assert.equal(quoteRead(quote), quote);
  });

  test("a campaign's cost", () => {
    assert.deepEqual(campaignRead({ Id: "701", Type: "Webinar", ActualCost: -Infinity }), { Id: "701", Type: "Webinar", ActualCost: null, ActualCostTooLarge: true });
    const blank = { Id: "701", Type: "Webinar", ActualCost: null };
    assert.equal(campaignRead(blank), blank);
    assert.equal(campaignsTooLargeNote(2), "2 campaigns have an actual cost that can't be a real figure, so we count them as having no cost recorded.");
  });
});

// The runs one after another, as each puts the org's quotas and campaigns in place for itself.
const res = await run(planted("one"));
const every = await run(planted("all"));
const edges = await run(planted("edges"));
const sparse = await run(planted("sparse"));
const clean = await run(null);

const namedIn = (dir: string): Record<string, Record<string, number>> => JSON.parse(readFileSync(join(dir, "named-values.json"), "utf8"));
const said = (f: Finding | undefined): string => (f ? (f.status === "not_measurable" ? f.notMeasurableReason! : f.summary) : "");
const NOTES = [QUOTA_NOTE, FORECAST_NOTE, QUOTE_NOTE, CAMPAIGN_NOTE];

describe("one of each planted past the limit", () => {
  const { input, pseudonyms } = loadRun(res.dir);

  test("the steps read each as none, marked", () => {
    const extracts = loadExtracts(res.dir);
    const quotas = ok((extracts.get("forecast-quotas") as QuotaData).quotas);
    assert.deepEqual(quotas.filter((q) => q.QuotaAmountTooLarge).map((q) => [q.QuotaOwnerId, q.QuotaAmount]), [[org.userId(1), null]]);
    const items = ok((extracts.get("forecast") as ForecastData).items);
    assert.equal(items.filter((i) => i.AmountsTooLarge?.join() === "AmountWithoutAdjustments" && i.AmountWithoutAdjustments === null && i.ForecastAmount !== null).length, 1);
    const quotes = ok((extracts.get("cpq-quotes") as CpqQuotes).quotes);
    assert.deepEqual(quotes.filter((q) => q.AmountsTooLarge).map((q) => [q.SBQQ__Opportunity2__c, q.SBQQ__ListAmount__c]), [[lastWon.Id, null]]);
    const campaigns = ok((extracts.get("leads") as LeadExtract).campaigns);
    assert.deepEqual(campaigns.filter((c) => c.ActualCostTooLarge).map((c) => [c.Type, c.ActualCost]), [["Webinar", null]]);
  });

  test("each figure that reads one says so, and the pages print no 'not measured'", () => {
    for (const [id, note] of [["cur.coverage", QUOTA_NOTE], ["fct.quota-gaps", QUOTA_NOTE], ["fct.manager-adjustments", FORECAST_NOTE], ["cpq.discount-leakage", QUOTE_NOTE], ["cpq.discount-approvals", QUOTE_NOTE], ["cpq.quote-to-order", QUOTE_NOTE], ["lead.campaign-return", CAMPAIGN_NOTE]] as const) {
      const f = finding(input.findings, id);
      assert.notEqual(f.status, "not_measurable", id);
      assert.ok(f.summary.endsWith(` ${note}`), `${id}: ${f.summary}`);
      assert.equal(NOTES.filter((n) => f.summary.includes(n)).length, 1, id);
    }
    assert.ok(metric(input.metrics, "forecast.commit_against_quota").assumptions.includes(QUOTA_NOTE));
    assert.deepEqual(finding(input.findings, "lead.campaign-return").evidence[0]!.exclusions, ["1 campaign with no actual cost recorded", "1 campaign with an actual cost that can't be a real figure"]);
    // Said only where the amount is read: not on a check that reads the step for something else.
    for (const id of ["fct.forecasting-in-use", "cpq.renewals-not-started", "lead.conversion-by-source"]) {
      const f = finding(input.findings, id);
      assert.ok(f, id);
      assert.ok(!NOTES.some((n) => f.summary.includes(n)), id);
    }
    const report = buildReport(input);
    for (const html of [fullReportHtml(report, pseudonyms), executiveHtml(report, pseudonyms)]) assert.doesNotMatch(pageText(html), /not measured/i);
  });

  test("each note's 1 is named for the finding or metric that says it, so it traces", () => {
    const named = namedIn(res.dir);
    for (const [id, key] of [["cur.coverage", "quotasTooLarge"], ["fct.quota-gaps", "quotasTooLarge"], ["fct.manager-adjustments", "rowsTooLarge"], ["cpq.discount-leakage", "quotesTooLarge"], ["cpq.quote-to-order", "quotesTooLarge"], ["lead.campaign-return", "campaignsTooLarge"]] as const) {
      assert.equal(named[finding(input.findings, id).id]?.[key], 1, `${id} ${key}`);
    }
    assert.equal(named["forecast.commit_against_quota"]?.quotasTooLarge, 1);
    const checked = checkedDigest({ input, pseudonyms, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", named });
    assert.equal(checked.unmatched, 0);
    assert.ok(checked.strictShadow?.ok);
  });
});

describe("every one a check reads planted past the limit", () => {
  const { input } = loadRun(every.dir);

  test("where 'none' would be untrue, the reason has its own words, with the exact count", () => {
    for (const id of ["cur.coverage", "fct.manager-adjustments", "lead.campaign-return", "cpq.discount-leakage", "cpq.quote-to-order"]) assert.equal(finding(input.findings, id).status, "not_measurable", id);
    assert.equal(said(finding(input.findings, "cur.coverage")), "No deal owner has a revenue quota we can use for the quarter starting 2026-10-01. 3 quotas have an amount that can't be a real figure, so we count them as not set.");
    assert.equal(said(finding(input.findings, "fct.manager-adjustments")), "There are no Commit forecast rows with amounts we can compare. 4 forecast rows have an amount that can't be a real figure, so we count them as having no amount.");
    assert.equal(said(finding(input.findings, "lead.campaign-return")), "No campaign has an actual cost we can use, so a return can't be worked out. 2 campaigns have an actual cost that can't be a real figure, so we count them as having no cost recorded.");
    assert.equal(said(finding(input.findings, "cpq.discount-leakage")), "No won deals in the window have a primary quote with a list price, and we need 20 to compare discounts fairly. 339 quotes have an amount that can't be a real figure, so we count them as having no amount.");
    assert.equal(said(finding(input.findings, "cpq.quote-to-order")), "No won deal in the window has a primary quote with amounts we can use. 160 quotes have an amount that can't be a real figure, so we count them as having no amount.");
    const quota = metric(input.metrics, "forecast.commit_against_quota");
    assert.equal(quota.status === "not_measurable" ? quota.reason : "", said(finding(input.findings, "cur.coverage")));
  });
});

describe("what is left once one is dropped reads as zero or none", () => {
  const { input } = loadRun(edges.dir);

  test("it is not measurable, or a pass that names what it read, never 'zero' or 'covered'", () => {
    assert.equal(said(finding(input.findings, "fct.manager-adjustments")), "The Commit forecast rows we can compare are all zero before adjustment. 1 forecast row has an amount that can't be a real figure, so we count it as having no amount.");
    assert.equal(finding(input.findings, "cur.coverage").status, "not_measurable");
    assert.equal(said(finding(input.findings, "cur.coverage")), `The revenue quotas we can use for the quarter starting 2026-10-01 set no target to measure against. ${QUOTA_NOTE}`);
    const quota = metric(input.metrics, "forecast.commit_against_quota");
    assert.equal(quota.status === "not_measurable" ? quota.reason : "", said(finding(input.findings, "cur.coverage")));
    assert.equal(said(finding(input.findings, "cpq.quote-to-order")), "None of the 159 won deals with a primary quote was ordered in Salesforce, so orders don't look to be part of how you close, and we can't judge the handover. 1 quote has an amount that can't be a real figure, so we count it as having no amount.");
    assert.equal(said(finding(input.findings, "cpq.discount-approvals")), `No primary quote on a won deal in the window with amounts we can use was discounted 20% or more off list price. ${QUOTE_NOTE}`);
  });
});

describe("one dropped where the figure doesn't change", () => {
  const { input } = loadRun(sparse.dir);

  test("only the checks that would have used it say so", () => {
    // Coverage sums every quota of a deal owner, so the rep's second one is said; the manager's, who owns no deals, isn't.
    assert.ok(finding(input.findings, "cur.coverage").summary.endsWith(` ${QUOTA_NOTE}`), finding(input.findings, "cur.coverage").summary);
    // The rep has another quota this period, so whether they have one is the same either way.
    for (const id of ["fct.quota-gaps", "cpq.quote-to-order", "cpq.discount-approvals"]) assert.ok(!NOTES.some((n) => said(finding(input.findings, id)).includes(n)), id);
    // A lost deal's quote feeds the comparison of won and lost.
    assert.ok(finding(input.findings, "cpq.discount-leakage").summary.endsWith(` ${QUOTE_NOTE}`));
  });
});

describe("the strict trace finds every figure and date the notes and reasons print (DECISIONS.md 919)", () => {
  const OWNERS = new Set(["cur.coverage", "fct.quota-gaps", "fct.manager-adjustments", "cpq.discount-leakage", "cpq.discount-approvals", "cpq.quote-to-order", "lead.campaign-return", "forecast.commit_against_quota"]);
  const untracedIn = (dir: string) => {
    const { input, pseudonyms } = loadRun(dir);
    const checked = checkedDigest({ input, pseudonyms, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", named: namedIn(dir) });
    assert.equal(checked.unmatched, 0);
    assert.ok(checked.strictShadow?.ok);
    return checked.strictShadow.shadow.figures.filter((f) => OWNERS.has(f.ruleId));
  };
  // What the strict trace already leaves untraced on the clean org in these checks, none of it from these amounts.
  const before = (f: { ruleId: string; kind: string; figure: string }) => `${f.ruleId} ${f.kind} ${f.figure}`;
  test("on the clean org: only the coverage recommendation's word, as released", () => assert.deepEqual(untracedIn(clean.dir).map(before), ["cur.coverage recommendation a quarter", "cur.coverage fixPrompt a quarter"]));
  for (const [name, run_] of [["one of each", () => res], ["every one", () => every], ["zero or none left", () => edges], ["one where the figure doesn't change", () => sparse]] as const) {
    test(`${name}: nothing untraced in the checks that read these amounts beyond the clean org's`, () => {
      const known = new Set(untracedIn(clean.dir).map(before));
      assert.deepEqual(untracedIn(run_().dir).map(before).filter((f) => !known.has(f)), []);
    });
  }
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
  writeCheckpoint(join(first.dir, "checkpoints", "forecast.json"), { ...forecast, items: { ...forecast.items, data: asRead(ok(forecast.items), "AmountsTooLarge", (i) => ({ ...i, AmountWithoutAdjustments: 3e15 })) } });
  const cpq = checkpoint<CpqQuotes>("cpq-quotes");
  writeCheckpoint(join(first.dir, "checkpoints", "cpq-quotes.json"), { ...cpq, quotes: { ...cpq.quotes, data: asRead(ok(cpq.quotes), "AmountsTooLarge", (q) => ({ ...q, SBQQ__ListAmount__c: 5e15 })) } });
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
