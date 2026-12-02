import { after, before, describe, test } from "node:test";
import assert from "node:assert/strict";
import type { Browser } from "playwright";
import { opportunitiesExtractor, stagesExtractor, type OpportunityRow } from "../../extract/opportunities.ts";
import { orgExtractor } from "../../extract/configuration.ts";
import { usersExtractor } from "../../extract/users.ts";
import { analyse } from "../../engine/evaluate.ts";
import { Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import { Calibration, type Metric } from "../../schemas/index.ts";
import { historicPipelineModule } from "../historic-pipeline/index.ts";
import { averageBeside, partAverage, partBracket, PART_MEDIANS } from "../average.ts";
import { metricSource } from "../../narrative/prompt.ts";
import { buildReport } from "../../narrative/sections.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { stageVelocityChart } from "../../render/charts.ts";
import { loadRun } from "../../render/render-run.ts";
import { pageDataset } from "../../render/page-dataset.ts";
import { launchBrowser, renderPdf } from "../../render/pdf.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";

// The average beside the durations that showed only a median (DECISIONS.md 844):
// open deals' age by stage, the time in each stage, and the sales cycle by
// quarter, each part's from exactly the values its median is, shown by 709's
// rule in the cell and the label that already carry the median.

type Measured = Extract<Metric, { status: "measured" }>;
const measured = (m: Metric | undefined): Measured => {
  assert.equal(m?.status, "measured", m?.status === "not_measurable" ? m.reason : "missing");
  return m as Measured;
};

describe("a part's average, by 709's rule", () => {
  test("from five values, not four", () => {
    assert.equal(partAverage({ value: 50, n: 4, mean: 80 }), null);
    assert.equal(partAverage({ value: 50, n: 5, mean: 80 }), 80);
  });
  test("only when more than 10% from the median", () => {
    assert.equal(partAverage({ value: 50, n: 20, mean: 55 }), null, "exactly 10% is one figure");
    assert.equal(partAverage({ value: 50, n: 20, mean: 55.1 }), 55.1);
    assert.equal(partAverage({ value: 50, n: 20, mean: 44.9 }), 44.9, "below as well as above");
  });
  test("never on a part that isn't measured, has no average kept, or has a median of 0", () => {
    assert.equal(partAverage({ value: null, n: 3 }), null);
    assert.equal(partAverage({ value: null, n: 30, mean: 80 }), null);
    assert.equal(partAverage({ value: 50, n: 30 }), null);
    assert.equal(partAverage({ value: 0, n: 30, mean: 3 }), null);
    assert.equal(partAverage(undefined), null);
  });
  test("is written as 709 writes it, a thousand and over with a comma", () => {
    assert.equal(partBracket({ value: 50, n: 5, mean: 1204.5 }), " (average 1,204.5)");
    assert.equal(partBracket({ value: 50, n: 4, mean: 1204.5 }), "");
  });
  test("a lead's first response, in hours, takes the whole metric's rule like any duration", () => {
    const hours = (n: number, mean: number): Metric => ({ id: "lead.median_response_hours", status: "measured", value: 50, n, unit: "count", stats: { mean } }) as unknown as Metric;
    assert.equal(averageBeside(hours(4, 80)), null);
    assert.equal(averageBeside(hours(5, 80)), 80);
    assert.equal(averageBeside(hours(5, 55)), null, "exactly 10%");
    assert.equal(averageBeside(hours(5, 55.1)), 55.1);
  });
});

// The won deals' cycles in one quarter, by hand, as in the 709 test: each created
// on a day and closed whole days later at the start of its close day, so every
// cycle is that many days less 9 hours.
const NOW = new Date("2026-06-30T12:00:00.000Z");
const WINDOW = { from: "2024-06-30", to: "2026-06-30" };
const calibration = Calibration.parse({
  version: 1,
  confirmedBy: "Test",
  confirmedAt: "2026-06-01T00:00:00.000Z",
  stages: [
    { name: "A", category: "open", order: 1 },
    { name: "Won", category: "won" },
    { name: "Lost", category: "lost" },
  ],
  scope: { recordTypes: "all" },
  targets: { source: "none" },
  minSample: 2,
});
const won = (i: number, cycle: number, month = 0): OpportunityRow => {
  const created = new Date(Date.UTC(2025, month, 1 + i));
  const closed = new Date(created.getTime() + cycle * 86_400_000);
  return {
    Id: `W${String(month * 100 + i).padStart(4, "0")}`,
    OwnerId: "005000000000001AAA",
    StageName: "Won",
    Amount: 100,
    CloseDate: closed.toISOString().slice(0, 10),
    CreatedDate: `${created.toISOString().slice(0, 10)}T09:00:00.000+0000`,
    IsClosed: true,
    IsWon: true,
    LastActivityDate: null,
    Type: "New",
    LeadSource: "Web",
    RecordType: "Standard",
    CurrencyIsoCode: null,
    LossReason: null,
  };
};
function quarterOf(cycles: number[], april: number[] = [10, 20, 30, 40, 50]): Measured["series"][number] {
  return quartersOf(cycles, april)[0]!;
}
/** The first quarter of 2025 from `cycles`, and the second from `april`'s, created in April and closed within it. */
function quartersOf(cycles: number[], april: number[]): Measured["series"] {
  const source = { kind: "soql", api: "rest", query: "SELECT Id FROM Opportunity" } as const;
  const extracts = new Map<string, unknown>([
    [orgExtractor.id, { status: "ok", source, truncated: false, data: [{ FiscalYearStartMonth: 1 }] }],
    [opportunitiesExtractor.id, { opportunities: { status: "ok", data: [...cycles.map((c, i) => won(i, c)), ...april.map((c, i) => won(i, c, 3))], source, truncated: false }, history: { status: "ok", data: [], source, truncated: false }, multiCurrency: false, lossReasonField: null, windowFrom: WINDOW.from }],
    [usersExtractor.id, { status: "ok", source, truncated: false, data: [{ Id: "005000000000001AAA", Name: "Test Rep", Username: "t@example.com", Email: "t@example.com", IsActive: true, UserRole: { Name: "UK" } }] }],
    [stagesExtractor.id, { status: "ok", source, truncated: false, data: [] }],
  ]);
  const out = analyse({ modules: [{ ...historicPipelineModule, rules: [] }], extracts, calibration, now: NOW, window: WINDOW, answers: [], pseudonyms: new Pseudonymiser(), userDirectory: new Map() });
  const m = measured(out.metrics.find((x) => x.id === "historic.quarterly_median_cycle"));
  return ["2025-01-01", "2025-04-01"].map((date) => m.series.find((p) => p.date === date)!);
}
const less = (d: number): number => Math.round((d - 0.375) * 10) / 10;

describe("a quarter's sales cycle, from the deals", () => {
  test("five deals keep their average beside the median, from the same deals", () => {
    const q = quarterOf([10, 20, 30, 40, 50]);
    assert.deepEqual([q.value, q.mean, q.n], [less(30), less(30), 5]);
    assert.equal(partAverage(q), null, "the same figure twice is one figure");
    const far = quarterOf([10, 20, 30, 40, 70]);
    assert.deepEqual([far.value, far.mean], [less(30), less(34)]);
    assert.equal(partAverage(far), less(34));
  });
  test("four deals, measured at a calibrated minimum of two, keep no average", () => {
    const q = quarterOf([10, 20, 30, 70]);
    assert.equal(q.value, less(25));
    assert.equal("mean" in q, false);
  });
  test("a quarter below the minimum is not measured, and keeps no average", () => {
    const [first, second] = quartersOf([10, 20, 30, 40, 70], [10]);
    assert.deepEqual([first!.value, first!.mean], [less(30), less(34)]);
    assert.deepEqual([second!.value, second!.n, "mean" in second!], [null, 1, false]);
  });
});

// The synthetic org, end to end.
const { dir } = await runFromRecording({ answers: loadAnswers() });
const loaded = loadRun(dir);
const report = buildReport(loaded.input);
const byId = new Map(report.metrics.map((m) => [m.id, m]));
const html = fullReportHtml(report, loaded.pseudonyms);
const set = pageDataset(report.dataset, loaded.pseudonyms);
const stageCell = (doc: string, stage: string): string => doc.match(new RegExp(`<tr><td>${stage}</td>(?:<td class="num">[^<]*</td>){3}<td class="num">([^<]*)</td>`))?.[1] ?? "missing";

let browser: Browser;
before(async () => {
  browser = await launchBrowser();
});
after(async () => {
  await browser.close();
});

describe("the synthetic org: what is kept", () => {
  test("open deals' age, time in each stage and the cycle by quarter keep an average on every measured part from five values", () => {
    const parts = (id: string): Array<[string, number | null, number | undefined]> => {
      const m = measured(byId.get(id));
      return m.series.length ? m.series.map((p) => [p.date, p.value, p.mean]) : m.segments.filter((s) => s.dimension === "stage").map((s) => [s.key, s.value, s.mean]);
    };
    assert.deepEqual(parts("current.open_median_age"), [["Discovery", 64.5, 74.4], ["Negotiation", 101, 101.9], ["Proposal", 85, 88.1], ["Prospecting", 109, 102.3], ["Qualified", null, undefined]]);
    assert.deepEqual(parts("historic.stage_velocity_won"), [["Prospecting", 18, 20.6], ["Qualified", null, undefined], ["Discovery", 17, 20.6], ["Proposal", 17.1, 18.4], ["Negotiation", 18, 19.7], ["Legal Review", null, undefined]]);
    assert.deepEqual(parts("historic.stage_velocity_lost"), [["Prospecting", 21, 35.1], ["Qualified", null, undefined], ["Discovery", 13, 13.4], ["Proposal", 12.8, 13.1], ["Negotiation", 10, 12], ["Legal Review", null, undefined]]);
    assert.deepEqual(parts("historic.quarterly_median_cycle"), [["2025-01-01", 69.5, 71.9], ["2025-04-01", 66, 73.6], ["2025-07-01", 76, 88.1], ["2025-10-01", 69, 80.5], ["2026-01-01", 64.5, 69], ["2026-04-01", 73.5, 90.9], ["2026-07-01", 66, 86.1], ["2026-10-01", null, undefined]]);
    assert.deepEqual([...PART_MEDIANS].sort(), ["current.open_median_age", "historic.quarterly_median_cycle", "historic.stage_velocity_lost", "historic.stage_velocity_won"]);
    // No other metric's parts carry one.
    for (const m of report.metrics) if (m.status === "measured" && !PART_MEDIANS.has(m.id)) assert.ok([...m.segments, ...m.series].every((p) => p.mean === undefined), m.id);
  });
});

describe("the synthetic org: what is shown", () => {
  test("the open pipeline table: the average in the median's cell, only where 709's rule shows it; the columns unchanged", () => {
    assert.equal(stageCell(html, "Discovery"), "64.5 (average 74.4)");
    assert.equal(stageCell(html, "Negotiation"), "101", "101.9 is within 10%");
    assert.equal(stageCell(html, "Prospecting"), "109", "102.3 is within 10%");
    assert.equal(stageCell(html, "Qualified \\(retired\\)"), "Too few", "a stage too thin to measure prints what it did");
    assert.match(html, /<tr class="total"><td>All open deals<\/td>(?:<td class="num">[^<]*<\/td>){3}<td class="num">101\.5 \(average 131\.5\)<\/td>/);
    assert.match(html, /<th class="num">Median age, days<\/th><th class="num">Past close date<\/th>/);
  });
  test("quarter by quarter: the cycle's cell carries its average where 709's rule shows it, and no other column does", () => {
    const rows = [...html.matchAll(/<tr><td>([A-Z][a-z]+ \d{4}(?:, to date)?)<\/td>((?:<td class="num">[^<]*<\/td>){6})<\/tr>/g)].map((m) => [m[1], [...m[2]!.matchAll(/<td class="num">([^<]*)<\/td>/g)].map((c) => c[1])]);
    const cycle = Object.fromEntries(rows.map(([label, cells]) => [label, (cells as string[])[5]]));
    assert.deepEqual(cycle, {
      "Jan 2025": "69.5",
      "Apr 2025": "66 (average 73.6)",
      "Jul 2025": "76 (average 88.1)",
      "Oct 2025": "69 (average 80.5)",
      "Jan 2026": "64.5",
      "Apr 2026": "73.5 (average 90.9)",
      "Jul 2026": "66 (average 86.1)",
      "Oct 2026, to date": "Too few",
    });
    for (const [, cells] of rows) assert.ok((cells as string[]).slice(0, 5).every((c) => !c.includes("average")));
  });
  test("the stage velocity chart: its labels carry the median as text, so the average follows it there", () => {
    const chart = stageVelocityChart(byId.get("historic.stage_velocity_won"), byId.get("historic.stage_velocity_lost"), ["Prospecting", "Qualified", "Discovery", "Proposal", "Negotiation"]);
    const svg = "svg" in chart ? String(chart.svg) : JSON.stringify(chart);
    assert.match(svg, /Won: 18 days \(average 20\.6\)/);
    assert.match(svg, /Lost or no decision: 21 days \(average 35\.1\)/);
    assert.match(svg, /Won: 17\.1 days</, "18.4 is within 10%");
    assert.match(svg, /Lost or no decision: too few to measure \(7\)/);
    assert.ok(html.includes("Won: 18 days (average 20.6)"), "the deck draws it");
  });
  test("each new figure reads plainly and traces to the run's data", () => {
    for (const line of ["64.5 (average 74.4)", "101.5 (average 131.5)", "66 (average 73.6)", "73.5 (average 90.9)", "Won: 18 days (average 20.6)", "Lost or no decision: 10 days (average 12)"]) {
      assert.deepEqual(checkNumbers(line, set).unmatched.map((u) => u.raw), [], line);
    }
  });
  test("a wrong average printed in its place is held by the number check", () => {
    for (const line of ["64.5 (average 74.9)", "66 (average 73.1)", "Won: 18 days (average 20.9)"]) {
      assert.notDeepEqual(checkNumbers(line, set).unmatched.map((u) => u.raw), [], line);
    }
  });
  test("the deck as printed passes the layout and number checks, and a wrong average in it is held", async () => {
    const range = { minPages: 1, maxPages: 999, dataset: set };
    const good = await renderPdf(browser, html, range);
    assert.deepEqual(good.layout.problems, []);
    const wrong = html.replace("64.5 (average 74.4)", "64.5 (average 74.9)");
    assert.notEqual(wrong, html);
    const held = await renderPdf(browser, wrong, range);
    assert.ok(held.layout.problems.some((p) => p.check === "number check" && p.detail.startsWith("74.9")), JSON.stringify(held.layout.problems));
  });
});

describe("planted on the open pipeline table, each side of both edges", () => {
  test("four values and five; 10% apart and just over; a stage not measured", () => {
    const age = measured(byId.get("current.open_median_age"));
    const plant: Record<string, { n: number; value: number | null; mean?: number }> = {
      Discovery: { n: 4, value: 50, mean: 80 },
      Negotiation: { n: 5, value: 50, mean: 80 },
      Proposal: { n: 20, value: 50, mean: 55 },
      Prospecting: { n: 20, value: 50, mean: 55.1 },
    };
    const planted = { ...age, segments: age.segments.map((s) => (s.dimension === "stage" && plant[s.key] ? { ...s, ...plant[s.key]! } : s)) };
    const metrics = report.input.metrics.map((m) => (m.id === age.id ? planted : m));
    const plantedReport = buildReport({ ...report.input, metrics });
    const doc = fullReportHtml(plantedReport, loaded.pseudonyms);
    assert.deepEqual(["Discovery", "Negotiation", "Proposal", "Prospecting", "Qualified \\(retired\\)"].map((s) => stageCell(doc, s)), ["50", "50 (average 80)", "50", "50 (average 55.1)", "Too few"]);
    const plantedSet = pageDataset(plantedReport.dataset, loaded.pseudonyms);
    assert.deepEqual(checkNumbers("50 (average 55.1)", plantedSet).unmatched, []);
  });
});

describe("what a draft is sent", () => {
  test("a segment's average only where the documents show it", () => {
    const sent = metricSource(byId.get("current.open_median_age")!) as unknown as { segments: Array<{ dimension: string; key: string; mean?: number }> };
    const stage = (key: string) => sent.segments.find((s) => s.dimension === "stage" && s.key === key)!;
    assert.equal(stage("Discovery").mean, 74.4);
    assert.equal("mean" in stage("Negotiation"), false, "101.9 is within 10% of 101");
    assert.equal("mean" in stage("Qualified"), false);
  });
});
