import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { strFromU8, unzipSync } from "fflate";
import { averageBeside, DURATION_MEDIANS } from "../average.ts";
import { buildDataset, checkNumbers } from "../../numbercheck/index.ts";
import { Metric } from "../../schemas/index.ts";
import { DigestMetric } from "../../schemas/digest.ts";
import { buildDigest } from "../../digest/build.ts";
import { checkedDigest } from "../../digest/checked.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { metricSource } from "../../narrative/prompt.ts";
import { renderRawNotes } from "../../notes/raw-notes.ts";
import { renderRawNotesDocx } from "../../render/raw-notes-docx.ts";
import { compareWithBaseline, type ProgressSide } from "../../progress/compare.ts";
import { overallScore, scoreDomains } from "../scoring.ts";
import { surveyMetrics, SURVEY } from "../../survey/summary.ts";
import { syntheticSurvey } from "../../testing/survey.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";

// A lead's first response and the team survey's three hours a week are typed
// hours (DECISIONS.md 853, step 2): their raw notes say "hours", the number
// check reads them as hours. The lead's keeps its average beside its median by
// 709's rule; the survey's keep none, as 709 left them (DECISIONS.md 855). A run
// stored before keeps "count" and reads as it did.

type Measured = Extract<Metric, { status: "measured" }>;
const LEAD = "lead.median_response_hours";
const SURVEY_HOURS = [SURVEY.admin, SURVEY.rekeying, SURVEY.lost];
const HOURS = [LEAD, ...SURVEY_HOURS];
const MADE_AT = "2026-11-25T09:00:00.000Z";

const { dir } = await runFromRecording({ answers: loadAnswers() });
const loaded = loadWithStrict(dir);
const input: ReportInput = { ...loaded.input, survey: syntheticSurvey(12) };
const report = buildReport(input);
const byId = new Map(report.metrics.map((m) => [m.id, m]));
const lead = byId.get(LEAD) as Measured;
const finding = report.input.findings.find((f) => f.ruleId === "lead.response-time" && f.status === "issue")!;

/** A metric as a run stored before 853 holds it: a count, with no average kept. */
const asStoredBefore = (m: Metric): Metric => {
  if (!HOURS.includes(m.id)) return m;
  if (m.status !== "measured") return { ...m, unit: "count" };
  const { mean: _mean, ...stats } = m.stats;
  return { ...m, unit: "count", stats };
};
const oldMetrics = loaded.input.metrics.map(asStoredBefore);
const oldReport = buildReport({ ...input, metrics: oldMetrics, survey: undefined });
const oldSurvey = (metrics: Metric[]): Metric[] => metrics.map(asStoredBefore);

const decode = (v: string): string => v.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&apos;/g, "'").replace(/&quot;/g, '"').replace(/&amp;/g, "&");
const docxText = async (r: typeof report): Promise<string> => {
  const xml = strFromU8(unzipSync(new Uint8Array(await renderRawNotesDocx(r, loaded.pseudonyms)))["word/document.xml"]!);
  return xml.split("</w:p>").map((p) => decode([...p.matchAll(/<w:t(?: [^>]*)?>([^<]*)<\/w:t>/g)].map((x) => x[1]).join(""))).join("\n");
};
const notesOf = (metrics: Metric[]): string => renderRawNotes({ run: loaded.input.run, calibration: loadCalibration(), findings: loaded.input.findings, metrics, manualSteps: loaded.input.manualSteps, pseudonyms: loaded.pseudonyms });

describe("the four measures are in hours", () => {
  test("each is typed hours; the lead's is a duration's median with its average kept", () => {
    for (const id of HOURS) {
      const m = byId.get(id) as Measured;
      assert.equal(m?.status, "measured", id);
      assert.equal(m.unit, "hours", id);
    }
    assert.ok(DURATION_MEDIANS.has(LEAD));
    assert.equal(typeof lead.stats.mean, "number");
  });
  test("the synthetic org's first response: median 13 hours, average 36.4, shown as more than 10% apart", () => {
    assert.equal(lead.value, 13);
    assert.equal(lead.stats.mean, 36.4);
    assert.equal(averageBeside(lead), 36.4);
  });
  test("the survey's three keep no average, however skewed the answers (DECISIONS.md 709, 855)", () => {
    for (const id of SURVEY_HOURS) {
      const m = byId.get(id) as Measured;
      assert.equal(DURATION_MEDIANS.has(id), false, id);
      assert.equal("mean" in m.stats, false, id);
      assert.equal(averageBeside(m), null, id);
    }
    const skewed = surveyMetrics(syntheticSurvey(6, (_, i) => ({ admin_hours: i === 5 ? 20 : 2, rekeying_hours: 0 })), MADE_AT);
    for (const id of SURVEY_HOURS) {
      const m = skewed.find((x) => x.id === id) as Measured;
      assert.equal(m.unit, "hours", id);
      assert.equal("mean" in m.stats, false, id);
      assert.equal(averageBeside(m), null, id);
    }
  });
  test("no part keeps an average: no page prints one (DECISIONS.md 847)", () => {
    for (const id of HOURS) assert.ok((byId.get(id) as Measured).segments.every((s) => !("mean" in s)), id);
  });
});

describe("every place their values print, with the unit once", () => {
  test("the raw notes (markdown) give hours on the heading and the average in the detail", () => {
    const notes = notesOf(report.metrics);
    assert.match(notes, /### First response time: 13 hours\n/);
    assert.match(notes, /\*\*Detail:\*\* mean 36\.4\n/);
    assert.match(notes, /### Hours a week lost, all told: 3\.3 hours\n/);
    assert.match(notes, /### Hours a week typing data in again: 1 hour\n/, "one hour, not one hours");
    assert.match(notes, /### Hours a week lost, all told: 3\.3 hours\n\n[^#]*\*\*Detail:\*\* p75 4\.6\n/, "the survey's detail has its upper quartile and no mean");
    assert.doesNotMatch(notes, /hours hours|hour hours/);
  });
  test("the raw notes (Word) likewise", async () => {
    const text = await docxText(report);
    assert.match(text, /First response time: 13 hours\n/);
    assert.match(text, /Detail: mean 36\.4\n/);
    assert.match(text, /Hours a week lost, all told: 3\.3 hours\n/);
    assert.match(text, /Hours a week typing data in again: 1 hour\n/);
    assert.doesNotMatch(text, /hours hours|hour hours/);
  });
  test("the digest gives the unit and the average beside the median, and the strict check releases the automatic run", async () => {
    const digest = buildDigest({ report, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: MADE_AT });
    const entry = digest.metrics.find((m) => m.id === LEAD)!;
    assert.equal(entry.unit, "hours");
    assert.equal(entry.status === "measured" && entry.average, 36.4);
    for (const id of [SURVEY.admin, SURVEY.rekeying, SURVEY.lost]) {
      const m = digest.metrics.find((x) => x.id === id)!;
      assert.equal(m.unit, "hours", id);
      assert.equal("average" in m, false, `${id}: the survey keeps no average (DECISIONS.md 855)`);
    }
    const auto = await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() });
    const autoRun = loadWithStrict(auto.dir);
    const checked = checkedDigest({ input: autoRun.input, pseudonyms: autoRun.pseudonyms, inventory: null, madeAt: MADE_AT, ...autoRun.strict });
    assert.equal(checked.held, null);
    assert.equal(checked.unmatched, 0);
    const autoLead = checked.digest!.metrics.find((m) => m.id === LEAD)!;
    assert.equal(autoLead.unit, "hours");
    assert.equal(autoLead.status === "measured" && autoLead.average, 36.4);
  });
  test("a draft is sent the lead's average, which the raw notes and digest show", () => {
    assert.equal((metricSource(lead) as unknown as { stats: Record<string, number> }).stats.mean, 36.4);
  });
});

describe("the number check reads the first response as hours", () => {
  const withFinding = buildDataset({ findings: [finding], metrics: report.metrics, currency: "GBP" });
  const measureOnly = buildDataset({ findings: [], metrics: report.metrics, currency: "GBP" });
  const findingOnly = buildDataset({ findings: [finding], metrics: [], currency: "GBP" });
  const passes = (text: string, set = withFinding): void => assert.deepEqual(checkNumbers(text, set).unmatched.map((u) => u.raw), [], text);
  const blocks = (text: string, set = withFinding): void => assert.equal(checkNumbers(text, set).passed, false, text);
  test("the rule's sentence traces through the finding's own facts, as before, and now through the measure too", () => {
    assert.match(finding.summary, /^The median first response is 13 hours\./);
    passes("The median first response is 13 hours.", findingOnly);
    passes("The median first response is 13 hours.", measureOnly);
    passes("The median first response is 13 hours.");
  });
  test("an average of 36.4 hours traces where the average is shown, and not where none is kept", () => {
    passes("Leads wait an average of 36.4 hours.", measureOnly);
    passes("13 hours (average 36.4)", measureOnly);
    const before = buildDataset({ findings: [finding], metrics: oldMetrics, currency: "GBP" });
    blocks("Leads wait an average of 36.4 hours.", before);
    assert.equal(averageBeside(oldMetrics.find((m) => m.id === LEAD)), null);
  });
  test("a survey figure traces as hours through its measure, and has no average to trace", () => {
    const lost = byId.get(SURVEY.lost) as Measured;
    const alone = buildDataset({ findings: [], metrics: [lost], currency: "GBP" });
    passes("Hours lost a week, median: 3.3 hours", alone);
    blocks("Hours lost a week, median: 3.3 days", alone);
    assert.equal("mean" in lost.stats, false);
  });
  test("the same figures in days are refused", () => {
    // The measure alone with its finding: the synthetic org has other measures of 13 days.
    const alone = buildDataset({ findings: [finding], metrics: [lead], currency: "GBP" });
    passes("The median first response is 13 hours, an average of 36.4 hours.", alone);
    blocks("The median first response is 13 days.", alone);
    blocks("Leads wait an average of 36.4 days.", alone);
  });
  test("a stored run's count still traces as a plain number, as it did", () => {
    const before = buildDataset({ findings: [], metrics: oldMetrics, currency: "GBP" });
    passes("13", before);
    blocks("The median first response is 13 hours.", before);
  });
});

describe("a run stored before, with count", () => {
  test("its metric and digest entries still parse", () => {
    const old = oldMetrics.find((m) => m.id === LEAD)!;
    assert.equal(Metric.parse(JSON.parse(JSON.stringify(old))).unit, "count");
    const digest = buildDigest({ report: oldReport, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: MADE_AT });
    const entry = digest.metrics.find((m) => m.id === LEAD)!;
    assert.equal(DigestMetric.parse(JSON.parse(JSON.stringify(entry))).unit, "count");
    assert.equal("average" in entry, false, "no average kept, none shown");
  });
  test("its raw notes print as before: no unit, no average", async () => {
    const notes = notesOf(oldReport.metrics);
    assert.match(notes, /### First response time: 13\n/);
    assert.doesNotMatch(notes, /mean 36\.4/);
    const survey = notesOf(oldSurvey(report.metrics));
    assert.match(survey, /### Hours a week lost, all told: 3\.3\n/);
    assert.match(survey, /\*\*Detail:\*\* p75 4\.6\n/);
    assert.match(await docxText(oldReport), /First response time: 13\n/);
  });
  test("a re-check against it reports nothing that is only the unit", () => {
    const side = (runId: string, metrics: Metric[]): ProgressSide => {
      const scores = scoreDomains(loaded.input.run.modules, loaded.input.findings);
      return { runId, asOf: loaded.input.run.asOf, findings: loaded.input.findings, scores, overall: overallScore(scores, loaded.input.findings), value: report.value, limitsReadAt: null, metrics };
    };
    const across = compareWithBaseline(side("before", oldMetrics), side("now", loaded.input.metrics));
    const same = compareWithBaseline(side("before", loaded.input.metrics), side("now", loaded.input.metrics));
    assert.deepEqual({ ...across, baselineRunId: "" }, { ...same, baselineRunId: "" });
    assert.deepEqual([across.added.length, across.fixed.length], [0, 0]);
  });
});
