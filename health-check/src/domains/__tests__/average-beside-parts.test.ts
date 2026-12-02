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
import { averageBeside, DURATION_MEDIANS, partAverage, partBracket, partMean, PART_MEDIANS } from "../average.ts";
import { segment } from "../historic-pipeline/metrics.ts";
import type { Deal } from "../historic-pipeline/cohort.ts";
import { metricSource } from "../../narrative/prompt.ts";
import { buildReport } from "../../narrative/sections.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { HALF_WIDTH, MIN_TRACK, pairedBarChart, stageVelocityChart } from "../../render/charts.ts";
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
  test("a lead's first response has its average beside its median now its unit is hours (DECISIONS.md 853; 847 left it out while it was a count)", () => {
    assert.equal(DURATION_MEDIANS.has("lead.median_response_hours"), true);
    const hours: Metric = { id: "lead.median_response_hours", status: "measured", value: 50, n: 30, unit: "hours", stats: { mean: 80 } } as unknown as Metric;
    assert.equal(averageBeside(hours), 80);
    assert.equal(averageBeside({ ...hours, stats: { mean: 54 } } as Metric), null, "within 10%");
    assert.equal(averageBeside({ ...hours, n: 4 } as Metric), null, "under five values");
  });
});

describe("a part's average is kept only where a document prints it (DECISIONS.md 847)", () => {
  test("each measure names the one part a document prints", () => {
    assert.deepEqual([...PART_MEDIANS.entries()].sort(), [["current.open_median_age", "stage"], ["historic.quarterly_median_cycle", "series"], ["historic.stage_velocity_lost", "stage"], ["historic.stage_velocity_won", "stage"]]);
  });
  test("on that part, from five values not four, and only more than 10% from the median", () => {
    const five = [10, 20, 30, 40, 150];
    assert.deepEqual(partMean("current.open_median_age", "stage", 30, five), { mean: 50 });
    assert.deepEqual(partMean("current.open_median_age", "stage", 25, [10, 20, 30, 150]), {}, "four values");
    assert.deepEqual(partMean("current.open_median_age", "stage", 30, [10, 20, 30, 40, 50]), {}, "the average is the median");
    assert.deepEqual(partMean("current.open_median_age", "stage", 50, [50, 50, 50, 50, 75]), {}, "exactly 10% apart (55)");
    assert.deepEqual(partMean("current.open_median_age", "stage", 50, [50, 50, 50, 50, 75.5]), { mean: 55.1 }, "just over");
    assert.deepEqual(partMean("current.open_median_age", "stage", null, five), {}, "a part not measured");
  });
  test("never on another dimension, another measure, or a series where a measure prints stages", () => {
    const five = [10, 20, 30, 40, 150];
    for (const dimension of ["team", "record type", "owner", "type"]) assert.deepEqual(partMean("current.open_median_age", dimension, 30, five), {}, dimension);
    assert.deepEqual(partMean("current.open_median_age", "series", 30, five), {});
    assert.deepEqual(partMean("historic.quarterly_median_cycle", "stage", 30, five), {});
    assert.deepEqual(partMean("historic.sales_cycle_won", "stage", 30, five), {});
  });
  test("segment() keeps it on the stage cut alone, from the cut's own values", () => {
    const deals = [10, 20, 30, 40, 150].map((age, i) => ({ Id: `D${i}`, StageName: "A", team: "UK", age })) as unknown as Array<Deal & { team: string; age: number }>;
    const ages = (group: Deal[]): number[] => group.map((d) => (d as unknown as { age: number }).age);
    const median = (group: Deal[]): number => [...ages(group)].sort((a, b) => a - b)[Math.floor(group.length / 2)]!;
    const dims = { stage: (d: Deal) => d.StageName, team: (d: Deal) => (d as unknown as { team: string }).team };
    const out = segment(deals, dims, 1, median, { id: "current.open_median_age", values: ages });
    assert.deepEqual(out.map((s) => [s.dimension, s.key, s.value, s.mean]), [["stage", "A", 30, 50], ["team", "UK", 30, undefined]]);
    assert.equal("mean" in out[1]!, false);
    const four = segment(deals.slice(0, 4), dims, 1, median, { id: "current.open_median_age", values: ages });
    assert.ok(four.every((s) => !("mean" in s)), "four values");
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
  test("five deals keep their average beside the median, from the same deals, where it is shown", () => {
    const q = quarterOf([10, 20, 30, 40, 50]);
    assert.deepEqual([q.value, q.n, "mean" in q], [less(30), 5, false], "the same figure twice is one figure, so none is kept");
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
  test("open deals' age, time in each stage and the cycle by quarter keep an average on a printed part only where 709's rule shows it", () => {
    const parts = (id: string): Array<[string, number | null, number | undefined]> => {
      const m = measured(byId.get(id));
      return m.series.length ? m.series.map((p) => [p.date, p.value, p.mean]) : m.segments.filter((s) => s.dimension === "stage").map((s) => [s.key, s.value, s.mean]);
    };
    // Before 847 every part from five values kept one: Negotiation's 101.9, Proposal's 88.1 and Prospecting's 102.3
    // here, 18.4, 19.7, 13.4 and 13.1 in the stages, 71.9 and 69 in the quarters, all within 10% and not printed.
    assert.deepEqual(parts("current.open_median_age"), [["Discovery", 64.5, 74.4], ["Negotiation", 101, undefined], ["Proposal", 85, undefined], ["Prospecting", 109, undefined], ["Qualified", null, undefined]]);
    assert.deepEqual(parts("historic.stage_velocity_won"), [["Prospecting", 18, 20.6], ["Qualified", null, undefined], ["Discovery", 17, 20.6], ["Proposal", 17.1, undefined], ["Negotiation", 18, undefined], ["Legal Review", null, undefined]]);
    assert.deepEqual(parts("historic.stage_velocity_lost"), [["Prospecting", 21, 35.1], ["Qualified", null, undefined], ["Discovery", 13, undefined], ["Proposal", 12.8, undefined], ["Negotiation", 10, 12], ["Legal Review", null, undefined]]);
    assert.deepEqual(parts("historic.quarterly_median_cycle"), [["2025-01-01", 69.5, undefined], ["2025-04-01", 66, 73.6], ["2025-07-01", 76, 88.1], ["2025-10-01", 69, 80.5], ["2026-01-01", 64.5, undefined], ["2026-04-01", 73.5, 90.9], ["2026-07-01", 66, 86.1], ["2026-10-01", null, undefined]]);
    // No other metric's parts carry one, and no other dimension of these: open deals' age by record type and team among them.
    for (const m of report.metrics) {
      if (m.status !== "measured") continue;
      const printed = PART_MEDIANS.get(m.id);
      for (const s of m.segments) assert.ok(s.mean === undefined || (s.dimension === printed && partAverage(s) === s.mean), `${m.id} ${s.dimension} ${s.key}`);
      for (const p of m.series) assert.ok(p.mean === undefined || (printed === "series" && partAverage(p) === p.mean), `${m.id} ${p.date}`);
    }
    const age = measured(byId.get("current.open_median_age"));
    const others = age.segments.filter((s) => s.dimension !== "stage");
    assert.ok(others.some((s) => s.dimension === "record type") && others.some((s) => s.dimension === "team"), JSON.stringify([...new Set(others.map((s) => s.dimension))]));
    assert.ok(others.every((s) => !("mean" in s)));
  });
  test("every part average the number check registers is printed in the full report, and every one printed is registered", () => {
    const kept: number[] = [];
    for (const m of report.metrics) if (m.status === "measured") for (const p of [...m.segments, ...m.series]) if (p.mean !== undefined) kept.push(p.mean);
    assert.equal(kept.length, 10);
    const text = html.replace(/<[^>]+>/g, " ");
    for (const mean of kept) assert.ok(text.includes(`(average ${mean})`), String(mean));
    // Every average the full report prints in brackets is one of these or one of 709's whole-measure averages, each
    // registered (709's as the stat mean); not every one of 709's is on a page of the full report.
    const printed = [...text.matchAll(/\(average ([\d,.]+)\)/g)].map((x) => Number(x[1]!.replace(/,/g, "")));
    const whole = report.metrics.map((m) => averageBeside(m)).filter((a): a is number => a !== null);
    assert.equal(printed.length, 14);
    for (const average of printed) assert.ok(kept.includes(average) || whole.includes(average), String(average));
    for (const mean of kept) assert.deepEqual(checkNumbers(`an average of ${mean} days`, set).unmatched, [], String(mean));
  });
  test("an average no page shows is refused: the review's team average, and a stage's within 10%", () => {
    // 169.1 and 138.1 were open deals' age by team and record type under 844 (the reviewer's probe); the others are
    // stages and quarters whose average is within 10% of the median, kept and registered under 844 and printed nowhere.
    for (const mean of [169.1, 138.1, 101.9, 88.1, 102.3, 18.4, 19.7, 13.4, 13.1, 71.9]) {
      if (mean === 88.1) continue; // 88.1 is also Jul 2025's printed quarter.
      assert.deepEqual(checkNumbers(`an average of ${mean} days`, set).unmatched.map((u) => u.raw), [`${mean} days`], String(mean));
    }
    // The figures a page does show still pass.
    for (const line of ["an average of 35.1 days", "an average of 20.6 days", "an average of 90.9 days"]) assert.deepEqual(checkNumbers(line, set).unmatched, [], line);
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
  test("the velocity chart's bar track has a floor: a 60-character label can't shrink it to nothing or below (DECISIONS.md 847)", () => {
    const won = measured(byId.get("historic.stage_velocity_won"));
    const lost = measured(byId.get("historic.stage_velocity_lost"));
    // The reviewer's worst case: a long median and a much longer average on the longest bar.
    const long = { ...lost, segments: lost.segments.map((s) => (s.key === "Prospecting" ? { ...s, value: 123456.7, mean: 1234567.8, n: 300 } : s)) };
    const svg = String((stageVelocityChart(won, long, ["Prospecting", "Discovery"]) as { svg: string }).svg);
    const label = svg.match(/<text x="([\d.-]+)"[^>]*>(Lost or no decision: 123456\.7 days \(average 1,234,567\.8\))<\/text>/);
    assert.ok(label, svg);
    assert.ok(label[2]!.length >= 55, String(label[2]!.length));
    // The longest bar ends MIN_TRACK past the bars' left edge (24 + 130), and its label 6 after that.
    assert.equal(Number(label[1]), 24 + 130 + MIN_TRACK + 6);
    const xs = [...svg.matchAll(/<text x="([\d.-]+)"[^>]*>(?:Won|Lost or no decision): /g)].map((m) => Number(m[1]));
    assert.ok(xs.length === 4 && xs.every((x) => x >= 24 + 130), JSON.stringify(xs));
    const widths = [...svg.matchAll(/<path d="M[\d.]+ [\d.]+h([\d.-]+)a/g)].map((m) => Number(m[1]));
    assert.ok(widths.every((w) => w >= 0), JSON.stringify(widths));
    // Sixty characters by hand, through the chart itself.
    const sixty = pairedBarChart("t", "T", [{ label: "A", a: { value: 10, text: "x".repeat(60) }, b: { value: 5, text: "y" } }], ["Won", "Lost"], { alt: "t", width: HALF_WIDTH, textWidth: Math.ceil(64 * 11 * 0.58) + 6 });
    assert.match(String((sixty as { svg: string }).svg), new RegExp(`<text x="${24 + 130 + MIN_TRACK + 6}"[^>]*>Won: x{60}<`));
  });
  test("a velocity chart with no average shown is drawn exactly as a chart with the usual room for text", () => {
    const strip = (m: Measured): Measured => ({ ...m, segments: m.segments.map(({ mean: _m, ...s }) => s) });
    const [won, lost] = [strip(measured(byId.get("historic.stage_velocity_won"))), strip(measured(byId.get("historic.stage_velocity_lost")))];
    const order = ["Prospecting", "Qualified", "Discovery", "Proposal", "Negotiation"];
    const chart = stageVelocityChart(won, lost, order);
    assert.doesNotMatch(String((chart as { svg: string }).svg), /average/);
    assert.match(String((chart as { svg: string }).svg), /<text x="[\d.]+"[^>]*>Lost or no decision: 21 days</);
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
  test("a segment's average only where the documents show it, on every dimension of every measure", () => {
    const sent = metricSource(byId.get("current.open_median_age")!) as unknown as { segments: Array<{ dimension: string; key: string; mean?: number }> };
    const stage = (key: string) => sent.segments.find((s) => s.dimension === "stage" && s.key === key)!;
    assert.equal(stage("Discovery").mean, 74.4);
    assert.equal("mean" in stage("Negotiation"), false, "101.9 is within 10% of 101");
    assert.equal("mean" in stage("Qualified"), false);
    assert.ok(sent.segments.filter((s) => s.dimension !== "stage").every((s) => !("mean" in s)), "record type and team");
    const means: string[] = [];
    for (const m of report.metrics) {
      if (m.status !== "measured") continue;
      const source = metricSource(m) as unknown as { segments: Array<{ dimension: string; key: string; value: number | null; n: number; mean?: number }> };
      for (const s of source.segments) {
        if (!("mean" in s)) continue;
        assert.equal(s.dimension, PART_MEDIANS.get(m.id), `${m.id} ${s.dimension} ${s.key}`);
        assert.equal(partAverage(s), s.mean);
        means.push(`${m.id} ${s.key} ${s.mean}`);
      }
    }
    assert.deepEqual(means, ["historic.stage_velocity_won Prospecting 20.6", "historic.stage_velocity_won Discovery 20.6", "historic.stage_velocity_lost Prospecting 35.1", "historic.stage_velocity_lost Negotiation 12", "current.open_median_age Discovery 74.4"]);
  });
  test("a lead's first response is sent its average, which its raw notes and digest show (DECISIONS.md 853), and no part's", () => {
    const lead = byId.get("lead.median_response_hours") as Measured;
    assert.equal(lead?.status, "measured");
    assert.equal(lead.unit, "hours");
    assert.equal((metricSource(lead) as unknown as { stats: Record<string, number> }).stats.mean, lead.stats.mean);
    assert.equal(averageBeside(lead), lead.stats.mean);
    assert.ok(lead.segments.every((s) => !("mean" in s)));
  });
});
