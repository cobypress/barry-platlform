import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { RUN_DATES, strictDataset, strictUntraced } from "../strict.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import type { BuiltReport } from "../../narrative/sections.ts";
import type { NamedValues } from "../../engine/named.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { journeyRecords, richSpecs, withJourney } from "../../testing/lead-journey-org.ts";
import { quotaRead, quotasExtractor } from "../../extract/forecast.ts";
import { ALL_MODULES, SERVICE_CLOUD_MODULES } from "../../domains/index.ts";
import { caseRecords, withCases } from "../../testing/case-paths-org.ts";

// Dates the engine works out and prints, filed with their sentence as named
// dates (DECISIONS.md 921, under 772): a date that is not the run's own as-of
// day or window has no other source, so the strict trace would hold a run for a
// sentence that is true. Each test builds the state on the synthetic org and
// traces the text as the strict trace traces it on an automatic run.

const extracts = loadExtracts((await runFromRecording()).dir);
const EMPTY = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };

/** A finding's or metric's text, traced against its own computed values and names and the run's dates alone. */
function untraced(owner: Finding | Metric, text: string, spans: Array<{ start: number; end: number }>, named: NamedValues, runDates: string[]): string[] {
  const finding = "ruleId" in owner ? [owner] : [];
  const metric = "ruleId" in owner ? [] : [owner];
  const report = { teamFindings: finding, metrics: metric, input: { findings: finding, metrics: metric, manualSteps: [], calibration: { currency: "GBP" } } } as unknown as BuiltReport;
  const set = { ...EMPTY, dates: runDates.map((d) => ({ source: "run", y: Number(d.slice(0, 4)), m: Number(d.slice(5, 7)), d: Number(d.slice(8, 10)) })) };
  return strictUntraced(text, spans, scopeDataset(strictDataset(report, set, named), [owner.id, RUN_DATES])).unmatched;
}
const reasonOf = (m: Metric): string => (m as Extract<Metric, { status: "not_measurable" }>).reason;
/** The synthetic run's own dates: its as-of day and window. */
const SYNTHETIC_DAYS = ["2026-10-31", "2024-10-31", "2026-10-31"];

// As on our own org's run: the as-of day, and so the window's end, is not a month end (the synthetic run's is).
const WINDOW = { from: "2024-10-20", to: "2026-10-20" };
const NOW = new Date("2026-10-20T12:00:00.000Z");
const RUN_DAYS = ["2026-10-20", WINDOW.from, WINDOW.to];

type History = { history: { data: Array<{ OpportunityId: string; Amount: number | null; CreatedDate: string }> } };

describe("historic.pipeline_point_in_time_value: too many open deals had no amount at the latest month end", () => {
  test("the month end traces to the metric's own named date, beside the two counts", () => {
    const changed = clone(extracts);
    const opps = changed.get("opportunities") as History;
    for (const h of opps.history.data) h.Amount = null;
    const out = analyseExtracts(changed, { window: WINDOW, now: NOW });
    const metric = out.metrics.find((x) => x.id === "historic.pipeline_point_in_time_value")!;
    assert.equal(metric.status, "not_measurable");
    const reason = (metric as Extract<Metric, { status: "not_measurable" }>).reason;
    const m = /^At (\d{4}-\d{2}-\d{2}): (\d+) of (\d+) open deals had no amount\.$/.exec(reason);
    assert.ok(m, reason);
    // The latest month end is none of the run's own dates (its as-of day and window), so nothing else could back it.
    assert.ok(!RUN_DAYS.includes(m[1]!), `${m[1]} is a run date`);
    // Before 921's mend the date was untraced ("2026-11-30" on our own org); the counts were named already.
    assert.deepEqual(untraced(metric, reason, metric.orgWords?.reason?.spans ?? [], out.named ?? {}, RUN_DAYS), []);
    assert.equal(out.named![metric.id]!["latestMonthEnd@date"], Number(m[1]!.replaceAll("-", "")));
  });

  test("a month end with too little stage history never reaches the reason: the reason is the latest measured month end's", () => {
    // :475's reason stays on its series point: that month end isn't measured, so the reason the metric gives is the
    // latest month end that was (here one with too many blank amounts), and its date is the one filed (921).
    const changed = clone(extracts);
    const opps = changed.get("opportunities") as History & { opportunities: { data: Array<{ Id: string; CreatedDate: string }> } };
    const late = new Set(opps.opportunities.data.filter((o) => o.CreatedDate.slice(0, 10) >= "2026-03-01").map((o) => o.Id));
    opps.history.data = opps.history.data.filter((h) => !late.has(h.OpportunityId));
    for (const h of opps.history.data) h.Amount = null;
    const out = analyseExtracts(changed, { window: WINDOW, now: NOW });
    const count = out.metrics.find((x) => x.id === "historic.pipeline_point_in_time_count") as Extract<Metric, { status: "measured" }>;
    const gapped = count.series.filter((p) => /no stage history yet/.test(p.notMeasurableReason ?? ""));
    assert.ok(gapped.length > 0 && gapped.at(-1)!.date === count.series.at(-1)!.date, "the latest month end has too little stage history");
    const metric = out.metrics.find((x) => x.id === "historic.pipeline_point_in_time_value")!;
    const reason = reasonOf(metric);
    const m = /^At (\d{4}-\d{2}-\d{2}): (\d+) of (\d+) open deals had no amount\.$/.exec(reason);
    assert.ok(m, reason);
    assert.equal(m[1], count.dateRange!.to);
    assert.ok(m[1]! < gapped[0]!.date);
    assert.deepEqual(untraced(metric, reason, metric.orgWords?.reason?.spans ?? [], out.named ?? {}, RUN_DAYS), []);
  });

  test("a planted date nobody filed is still untraced", () => {
    const changed = clone(extracts);
    const opps = changed.get("opportunities") as History;
    for (const h of opps.history.data) h.Amount = null;
    const out = analyseExtracts(changed, { window: WINDOW, now: NOW });
    const metric = out.metrics.find((x) => x.id === "historic.pipeline_point_in_time_value")!;
    const reason = reasonOf(metric);
    const planted = `${reason} Checked again on 2019-03-31.`;
    assert.deepEqual(untraced(metric, planted, metric.orgWords?.reason?.spans ?? [], out.named ?? {}, RUN_DAYS), ["2019-03-31"]);
  });
});

describe("cur.coverage and forecast.commit_against_quota: no deal owner has a quota this quarter", () => {
  test("the quarter's first day traces to each one's own named date", () => {
    const changed = clone(extracts);
    const q = changed.get(quotasExtractor.id) as { quotas: { data: unknown[] } };
    q.quotas.data = [];
    const out = analyseExtracts(changed);
    const SAID = /^No deal owner has a revenue quota for the quarter starting (\d{4}-\d{2}-\d{2})\.$/;
    const f = out.findings.find((x) => x.ruleId === "cur.coverage")!;
    assert.equal(f.status, "not_measurable");
    const day = SAID.exec(f.notMeasurableReason ?? "")?.[1];
    assert.ok(day, f.notMeasurableReason ?? "");
    // The fiscal quarter's first day is worked out from the as-of day and the fiscal year: none of the run's dates.
    assert.ok(!SYNTHETIC_DAYS.includes(day));
    for (const text of [f.notMeasurableReason!, f.summary]) assert.deepEqual(untraced(f, text, [], out.named ?? {}, SYNTHETIC_DAYS), [], text);
    assert.equal(out.named![f.id]!["quarterStart@date"], Number(day.replaceAll("-", "")));
    const metric = out.metrics.find((x) => x.id === "forecast.commit_against_quota")!;
    assert.equal(SAID.exec(reasonOf(metric))?.[1], day);
    assert.deepEqual(untraced(metric, reasonOf(metric), metric.orgWords?.reason?.spans ?? [], out.named ?? {}, SYNTHETIC_DAYS), []);
  });
});

describe("cur.coverage and forecast.commit_against_quota: the quotas left can't be used, once one that can't be a real figure is dropped (DECISIONS.md 919)", () => {
  /** The synthetic quotas, each revenue quota set by `set`, then read as the step reads them. */
  function quotasOut(set: (q: { QuotaOwnerId: string; QuotaAmount: number | null; ForecastingTypeId: string | null }, i: number) => void) {
    const changed = clone(extracts);
    const q = changed.get(quotasExtractor.id) as { quotas: { data: Array<{ QuotaOwnerId: string; QuotaAmount: number | null; ForecastingTypeId: string | null }> } };
    const revenue = q.quotas.data.filter((r) => r.QuotaAmount !== null && r.QuotaAmount > 100);
    revenue.forEach(set);
    q.quotas.data = q.quotas.data.map((r) => quotaRead(r as Parameters<typeof quotaRead>[0]));
    return analyseExtracts(changed);
  }
  const cases = [
    { name: "every quota of a deal owner can't be a real figure", set: (q: { QuotaAmount: number | null }) => void (q.QuotaAmount = 2e15), said: /^No deal owner has a revenue quota we can use for the quarter starting (\d{4}-\d{2}-\d{2})\. \d+ quotas have an amount that can't be a real figure, so we count them as not set\.$/ },
    { name: "the others are 0", set: (q: { QuotaAmount: number | null }, i: number) => void (q.QuotaAmount = i === 0 ? 2e15 : 0), said: /^The revenue quotas we can use for the quarter starting (\d{4}-\d{2}-\d{2}) set no target to measure against\. 1 quota has an amount that can't be a real figure, so we count it as not set\.$/ },
  ];
  for (const c of cases) {
    test(`${c.name}: the quarter's first day traces to each one's own named date, and a date not filed doesn't`, () => {
      const out = quotasOut(c.set);
      const f = out.findings.find((x) => x.ruleId === "cur.coverage")!;
      assert.equal(f.status, "not_measurable");
      const day = c.said.exec(f.notMeasurableReason ?? "")?.[1];
      assert.ok(day, f.notMeasurableReason ?? "");
      assert.ok(!SYNTHETIC_DAYS.includes(day));
      for (const text of [f.notMeasurableReason!, f.summary]) assert.deepEqual(untraced(f, text, [], out.named ?? {}, SYNTHETIC_DAYS), [], text);
      assert.equal(out.named![f.id]!["quarterStart@date"], Number(day.replaceAll("-", "")));
      const metric = out.metrics.find((x) => x.id === "forecast.commit_against_quota")!;
      assert.equal(reasonOf(metric), f.notMeasurableReason);
      assert.deepEqual(untraced(metric, reasonOf(metric), metric.orgWords?.reason?.spans ?? [], out.named ?? {}, SYNTHETIC_DAYS), []);
      const other = f.notMeasurableReason!.replace(day, "2026-07-01");
      assert.deepEqual(untraced(f, other, [], out.named ?? {}, SYNTHETIC_DAYS), ["2026-07-01"]);
    });
  }
});

describe("the lead funnel: changes to Lead Status found only from a late day, and too few leads after it", () => {
  test("the earliest change's day traces to each finding's and metric's own named date", () => {
    const records = journeyRecords(richSpecs(), (leads) => [{ Id: "017000000000999001", LeadId: leads[0]!.Id, CreatedDate: "2026-10-20T10:00:00.000+0000" }]);
    const out = analyseExtracts(withJourney(extracts, records));
    const SAID = /The earliest lead status change we found is on 20 October 2026, so leads made before then are left out\.$/;
    const texts: Array<[Finding | Metric, string]> = [];
    for (const ruleId of ["lead.no-first-response", "lead.response-time"]) {
      const f = [...out.findings, ...out.insights].find((x) => x.ruleId === ruleId)!;
      assert.match(f.notMeasurableReason ?? "", SAID, ruleId);
      texts.push([f, f.notMeasurableReason!], [f, f.summary]);
    }
    const metric = out.metrics.find((x) => x.id === "lead.median_response_hours")!;
    assert.match(reasonOf(metric), SAID);
    texts.push([metric, reasonOf(metric)]);
    for (const [owner, text] of texts) {
      assert.deepEqual(untraced(owner, text, [], out.named ?? {}, SYNTHETIC_DAYS), [], `${owner.id}: ${text}`);
      assert.equal(out.named![owner.id]!["statusHistoryStart@date"], 20261020, owner.id);
    }
  });
});

describe("the case status paths: history that began days ago, so no case made since has had the least time to close", () => {
  test("the day after the first change, filed already (DECISIONS.md 909), traces on each finding that says it", async () => {
    const all = loadExtracts((await runFromRecording({ modules: ALL_MODULES })).dir);
    // The first Status change 6 days before the run, then 25 cases made 3 days before it, each closed the next day:
    // the time to close floors at its least, longer than the history, so the period has no day in it.
    const specs = [{ made: 6, steps: [["Working", 0.5]] as Array<[string, number]> }, ...Array.from({ length: 25 }, () => ({ made: 3, steps: [["Working", 0.2], ["Closed", 1]] as Array<[string, number]> }))];
    const out = analyseExtracts(withCases(all, caseRecords(specs)), { modules: SERVICE_CLOUD_MODULES });
    const SAID = /^Cases here can take (\d+) days to close, so none made since (\d+ \w+ \d{4}) has had the time yet\.$/;
    const said = [...out.findings, ...out.insights].filter((f) => SAID.test(f.notMeasurableReason ?? ""));
    assert.ok(said.length > 0, "a finding says it");
    for (const f of said) {
      assert.equal(SAID.exec(f.notMeasurableReason!)![2], "27 October 2026");
      for (const text of [f.notMeasurableReason!, f.summary]) assert.deepEqual(untraced(f, text, [], out.named ?? {}, SYNTHETIC_DAYS), [], `${f.ruleId}: ${text}`);
    }
  });
});
