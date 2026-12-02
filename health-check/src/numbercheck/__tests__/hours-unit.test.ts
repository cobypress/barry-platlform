import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { strFromU8, unzipSync } from "fflate";
import { buildDataset, checkNumbers } from "../index.ts";
import { Metric, MetricUnit } from "../../schemas/index.ts";
import { DigestMetric } from "../../schemas/digest.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { loadRun } from "../../render/render-run.ts";
import { buildReport } from "../../narrative/sections.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { renderRawNotesDocx } from "../../render/raw-notes-docx.ts";
import { renderRawNotes } from "../../notes/raw-notes.ts";

// A measure can be in hours (DECISIONS.md 853, step 1). No measure is given the
// unit yet, so every metric here is made by hand for the test.

const NOW = "2026-10-31T12:00:00.000Z";
const evidence = { kind: "soql", api: "rest", query: "SELECT Id FROM Lead LIMIT 2000", count: 70, dateRange: { from: "2024-10-31", to: "2026-10-31" }, exclusions: [], capturedAt: NOW } as Metric["evidence"][number];

const hours = Metric.parse({
  id: "lead.hand_built_hours",
  status: "measured",
  domain: "historic_pipeline",
  label: "Hand-built hours",
  definition: "A measure in hours, made by hand for a test.",
  unit: "hours",
  evidence: [evidence],
  exclusions: [],
  assumptions: [],
  value: 36.4,
  n: 120,
  dateRange: { from: "2024-10-31", to: "2026-10-31" },
  segments: [{ dimension: "source", key: "Web", n: 60, value: 22.5, mean: 31.7, notMeasurableReason: null }],
  segmentExemptReason: null,
  series: [{ date: "2026-09-30", value: 18.5, mean: 27.3, n: 40, notMeasurableReason: null }],
  stats: { mean: 1204.5, p75: 58.1 },
});

const data = buildDataset({ findings: [], metrics: [hours], currency: "GBP" });
const unmatched = (text: string): string[] => checkNumbers(text, data).unmatched.map((u) => u.raw);
const passes = (text: string): void => assert.deepEqual(unmatched(text), [], `should pass: ${text}`);
const blocks = (text: string): void => assert.equal(checkNumbers(text, data).passed, false, `should block: ${text}`);

describe("the schemas take hours", () => {
  test("a metric and both kinds of digest measure accept the unit", () => {
    assert.equal(MetricUnit.parse("hours"), "hours");
    const shared = { id: "lead.hand_built_hours", domain: "historic_pipeline", label: "Hand-built hours", definition: "A measure in hours.", unit: "hours" };
    assert.equal(DigestMetric.parse({ ...shared, status: "measured", value: 36.4, average: 41.2, n: 120, dateRange: null, assumptions: [], exclusions: [] }).unit, "hours");
    assert.equal(DigestMetric.parse({ ...shared, status: "not_measurable", reason: "Too few leads." }).unit, "hours");
  });
});

describe("the number check reads an hours measure as hours, and as a plain number", () => {
  test("its value traces in hours, with or without words around it", () => {
    passes("The median first response is 36.4 hours.");
    passes("Leads wait an average of 36.4 hours.");
    passes("Leads wait about 36 hours.");
  });
  test("its value alone traces as a plain number, as a days figure's does in a table", () => {
    passes("36.4");
  });
  test("its value in another unit is refused", () => {
    blocks("The median first response is 36.4 days.");
    blocks("The median first response is 36.4 minutes.");
    blocks("The median first response is 36.4%.");
  });
  test("a value with thousands separators traces in hours", () => {
    passes("The average is 1,204.5 hours.");
    passes("1,204.5");
    blocks("The average is 1,204.5 days.");
  });
  test("its stats, segments and part means register as its value does", () => {
    for (const v of ["58.1", "22.5", "31.7", "18.5", "27.3"]) {
      passes(`It is ${v} hours.`);
      passes(v);
      blocks(`It is ${v} days.`);
    }
  });
});

// The synthetic org's sales cycle, retyped as hours in memory, shows each writer's line for an hours measure.
const { dir } = await runFromRecording({ answers: loadAnswers() });
const loaded = loadRun(dir);
const retyped = loaded.input.metrics.map((m) => (m.id === "historic.sales_cycle_won" ? { ...m, unit: "hours" as const } : m));
const report = buildReport({ ...loaded.input, metrics: retyped });

describe("the documents print an hours measure with its word", () => {
  test("the full report's measure row gives hours, and the average beside the median as days has it", () => {
    const html = fullReportHtml(report, loaded.pseudonyms);
    assert.match(html, /<td class="num">70 hours \(average 79\.9\)<\/td>/);
    assert.doesNotMatch(html, /<td class="num">70 days/);
  });
  test("the raw notes (markdown) give hours", () => {
    const notes = renderRawNotes({ run: loaded.input.run, calibration: loadCalibration(), findings: loaded.input.findings, metrics: retyped, manualSteps: loaded.input.manualSteps, pseudonyms: loaded.pseudonyms });
    assert.match(notes, /: 70 hours\n/);
    assert.doesNotMatch(notes, /: 70 days\n/);
  });
  test("the raw notes (Word) give hours", async () => {
    const xml = strFromU8(unzipSync(new Uint8Array(await renderRawNotesDocx(report, loaded.pseudonyms)))["word/document.xml"]!);
    assert.match(xml, /: 70 hours</);
    assert.doesNotMatch(xml, /: 70 days</);
  });
  test("nothing changes for the measure as days", () => {
    const html = fullReportHtml(buildReport(loaded.input), loaded.pseudonyms);
    assert.match(html, /<td class="num">70 days \(average 79\.9\)<\/td>/);
  });
});
