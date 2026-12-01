import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { strFromU8, unzipSync } from "fflate";
import { buildTickets, buildWorkbook, FOR_REVIEW_NOTE, FOR_REVIEW_SHEET, loadActionLists, recordCounts } from "../../actions/index.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { buildPlan, issuesOf } from "../../narrative/select.ts";
import { loadRun } from "../../render/render-run.ts";
import { renderRawNotesDocx } from "../../render/raw-notes-docx.ts";
import { noLongerScored, progressPage, SCORE_MOVED_UNSCORED } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { buildDigest } from "../../digest/build.ts";
import { buildPulseResult } from "../../pulse/result.ts";
import { scoreDomains } from "../scoring.ts";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import type { Finding } from "../../schemas/index.ts";
import { currentPipelineModule } from "../current-pipeline/index.ts";
import type { Rule } from "../../engine/rule.ts";

// The owner's approved words, 27 November 2026 (DECISIONS.md 780): the "For review" sheet for stuck-in-stage version
// 4's deals, the note on a score that moved because a check is no longer scored, and "Not checked this time" for the
// open issues a re-check didn't look at.

const RULE = "cur.stuck-in-stage";
const LINE = /^In .+ for \d+(?:\.\d)? (?:day|days|hour|hours), where about three quarters of won deals' stays there ended within \d+(?:\.\d)? (?:day|days|hour|hours)$/;
const sheetsOf = (bytes: Uint8Array): Record<string, string> => {
  const files = unzipSync(bytes);
  const names = [...strFromU8(files["xl/workbook.xml"]!).matchAll(/<sheet name="([^"]+)" sheetId="(\d+)"/g)].map((m) => [m[1]!, m[2]!] as const);
  return Object.fromEntries(names.map(([name, id]) => [name, strFromU8(files[`xl/worksheets/sheet${id}.xml`]!)]));
};
const docText = async (report: ReturnType<typeof buildReport>, pseudonyms: Parameters<typeof renderRawNotesDocx>[1]) => strFromU8(unzipSync(new Uint8Array(await renderRawNotesDocx(report, pseudonyms)))["word/document.xml"]!).replace(/<[^>]+>/g, "");

const on = await runFromRecording({ answers: loadAnswers() });
const off = on;

describe("the For review sheet (decision 780)", () => {
  const lists = loadActionLists(on.dir)!;
  const loaded = loadRun(on.dir);
  const report = buildReport(loaded.input);
  const v4 = report.input.findings.find((f) => f.ruleId === RULE)!;

  test("version 4 hands its deals past the line on for review, each in the approved words, and is still a pass in no count", () => {
    assert.deepEqual([v4.ruleVersion, v4.status], [4, "passed"]);
    const review = lists.reviews!;
    assert.equal(review.length, 1);
    assert.equal(review[0]!.findingId, v4.id);
    assert.ok(review[0]!.rows.length > 0 && review[0]!.rows.length <= v4.facts.hits!);
    for (const r of review[0]!.rows) assert.match(r.line, LINE);
    assert.ok(!lists.lists.some((l) => l.ruleId === RULE), "never an issue's list");
    assert.equal(recordCounts(lists)[v4.id], undefined, "no record count, so no 'Records to fix'");
    assert.ok(!issuesOf(report.teamFindings).some((f) => f.ruleId === RULE));
    assert.ok(!buildPlan(report.teamFindings).phases.some((p) => p.findings.some((f) => f.ruleId === RULE)), "not in the plan");
  });

  test("the workbook: a sheet named exactly 'For review', with exactly the approved note, outside Issues; no ticket", () => {
    const sheets = sheetsOf(buildWorkbook(report, loaded.pseudonyms, lists).bytes);
    assert.equal(FOR_REVIEW_SHEET, "For review");
    assert.equal(FOR_REVIEW_NOTE, "Lists to look at in your pipeline reviews. Nothing on these sheets is counted as an issue.");
    assert.ok(sheets["For review"], Object.keys(sheets).join(", "));
    assert.equal(Object.keys(sheets).at(-1), "For review", "after the issues' sheets");
    assert.ok(sheets["For review"]!.includes(`<t xml:space="preserve">${FOR_REVIEW_NOTE}</t>`) || sheets["For review"]!.includes(`<t>${FOR_REVIEW_NOTE}</t>`), sheets["For review"]!.slice(0, 400));
    assert.ok(!sheets["Issues"]!.includes("waited longest"), "not on the Issues sheet");
    assert.doesNotMatch(sheets["For review"]!, /What&apos;s wrong|What's wrong|>Fix</);
    assert.doesNotMatch(buildTickets(report, loaded.pseudonyms, lists), /waited longest/, "no ticket");
  });

  test("the raw notes give the sheet's name and note, never 'Records to fix', for it", async () => {
    const text = await docText(report, loaded.pseudonyms);
    const at = text.indexOf("Open deals that have waited longest in their stage");
    assert.ok(at >= 0);
    const entry = text.slice(at, at + 2000);
    assert.ok(entry.includes(`For review${FOR_REVIEW_NOTE}`) || entry.includes(`For review: ${FOR_REVIEW_NOTE}`), entry.slice(0, 900));
  });

  test("the digest carries no deal of it, and no list means no sheet", () => {
    const digest = JSON.stringify(buildDigest({ report, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: report.input.run.asOf }));
    for (const r of lists.reviews![0]!.rows) assert.ok(!digest.includes(r.id));
    assert.ok(!digest.includes(FOR_REVIEW_NOTE) && !digest.includes("stays there ended within"));
    const { reviews: _r, ...none } = lists;
    assert.equal(sheetsOf(buildWorkbook(report, loaded.pseudonyms, none).bytes)["For review"], undefined);
  });

  test("only a finding that ends as a pass keeps its list: a pass the engine can't trust (no segments) keeps none", () => {
    const review = { object: "Opportunity" as const, rows: [{ id: "006000000000001AAA", line: "In Stage for 9 days, where about three quarters of won deals' stays there ended within 3 days" }] };
    const rule = (segmented: boolean): Rule => ({ id: RULE, version: 4, domain: "current_pipeline", title: "T", evaluate: () => ({ outcome: "pass", summary: "S", evidence: on.output!.findings.find((f) => f.ruleId === RULE)!.evidence, ...(segmented ? { segmentExemptReason: "None to segment." } : {}), review }) });
    const run = (segmented: boolean) => analyseExtracts(loadExtracts(on.dir), { modules: [{ ...currentPipelineModule, rules: [rule(segmented)] }] });
    assert.equal(run(true).reviews?.length, 1);
    const untrusted = run(false);
    assert.equal(untrusted.findings.find((f) => f.ruleId === RULE)!.status, "not_measurable");
    assert.equal(untrusted.reviews, undefined);
  });

  test("version 4's summary and title, word for word as approved", () => {
    assert.equal(v4.title, "Open deals that have waited longest in their stage");
    assert.match(v4.summary, /^Open deals that have been in their stage longer than about three quarters of won deals stayed there: \d+ of \d+ \(\d+(?:\.\d)?%\)\.(?: .+?)? Some open deals are usually past this point, because the deals still open at any moment tend to be the slower ones\. Whether this share is a problem depends on what is normal for these stages, which we can't tell from it\.$/);
  });
});

describe("the score-moved note (decision 780)", () => {
  const extracts = loadExtracts(off.dir);
  const run = JSON.parse(readFileSync(join(off.dir, "run.json"), "utf8"));
  const out = analyseExtracts(extracts);
  const inputOf = (findings: Finding[]): ReportInput => ({ run, calibration: loadCalibration(), findings, metrics: out.metrics, manualSteps: out.manualSteps, scores: scoreDomains(run.modules, findings) });
  // As an engine before 781 stored them: stuck-in-stage scored at version 2 (an issue on the synthetic org), the lead
  // journey's two checks at their earlier versions, and its own check not run.
  const olderStuck = (fs: Finding[]): Finding[] => fs.map((f) => (f.ruleId === RULE ? { ...f, ruleVersion: 2, status: "issue" as const, severity: "high" as const } : f));
  const olderLeads = (fs: Finding[]): Finding[] => fs.filter((f) => f.ruleId !== "lead.source-win-rate").map((f) => (f.ruleId === "lead.response-time" ? { ...f, ruleVersion: 1 } : f.ruleId === "lead.no-first-response" ? { ...f, ruleVersion: 2 } : f));
  const recheck = (then: ReportInput, now: ReportInput) => buildReport({ ...now, run: { ...run, id: `${run.id}-recheck`, baselineRunId: run.id }, baseline: then });
  const page = (r: ReturnType<typeof buildReport>) => progressPage(renderContext(loadRun(off.dir).pseudonyms, "GBP", false), r).replace(/&#39;/g, "'");
  const v4 = inputOf(out.findings);
  const v2 = inputOf(olderStuck(out.findings));

  test("printed, word for word, after the area it is true of, listed last: scored then, shown and not scored now", () => {
    assert.equal(SCORE_MOVED_UNSCORED, "This area's score moved partly because we no longer score one of its checks.");
    const r = recheck(v2, v4);
    assert.ok(noLongerScored(r, "current_pipeline"));
    const line = /<p class="note">(Biggest moves: [^<]*)<\/p>/.exec(page(r))![1]!;
    assert.match(line, /Current pipeline \d+ to \d+\. This area's score moved partly because we no longer score one of its checks\.$/);
    assert.equal(line.split(SCORE_MOVED_UNSCORED).length, 2, "once");
  });

  test("never elsewhere: the check scored again, the lead journey's changed checks, a check counted for the first time, no change", () => {
    for (const [name, then, now] of [
      ["scored again", v4, v2],
      ["version 4 both times", v4, v4],
      ["version 2 both times", v2, v2],
      ["the lead journey's checks changed, and one added", inputOf(olderLeads(out.findings)), v4],
      ["the lead journey's checks back to their earlier versions", v4, inputOf(olderLeads(out.findings))],
    ] as const) {
      const r = recheck(then, now);
      assert.ok(!page(r).includes(SCORE_MOVED_UNSCORED), name);
      assert.ok(!r.progress!.areas.some((a) => noLongerScored(r, a.domain)), name);
    }
  });
});

describe("open issues a re-check didn't check: 'Not checked this time' (decision 780)", () => {
  const loaded = loadRun(off.dir);
  const first = loaded.input;
  // The later run didn't run the lead funnel at all.
  const dropped = first.findings.filter((f) => f.domain === "lead_funnel" && f.status === "issue");
  const now: Finding[] = first.findings.filter((f) => f.domain !== "lead_funnel");
  const report = buildReport({ ...first, run: { ...first.run, id: `${first.run.id}-recheck`, baselineRunId: first.run.id }, findings: now, scores: scoreDomains(first.run.modules, now), baseline: first });
  const p = report.progress!;
  const titles = [...new Set(dropped.map((f) => f.title))];

  test("listed apart, in no count of fixed, new, still open or can't tell", () => {
    assert.ok(dropped.length > 0);
    const rules = new Set(dropped.map((f) => f.ruleId));
    assert.deepEqual(new Set(p.notRunNow!.map((c) => c.ruleId)), rules);
    for (const l of [p.fixed, p.added, p.remaining, p.unknown]) assert.ok(!l.some((c) => rules.has(c.ruleId)));
  });

  test("the deck and the raw notes use the portal's approved heading, with the issues' titles", () => {
    const html = page();
    assert.match(html, new RegExp(`<h3>Not checked this time \\(${p.notRunNow!.length}\\)</h3>`));
    for (const c of p.notRunNow!.slice(0, 4)) assert.ok(html.includes(c.title.replace(/'/g, "&#39;")), c.title);
    const raw = report.outputs.raw_notes.versions.map((v) => v.body).join("\n");
    assert.match(raw, new RegExp(`Not checked this time \\(${p.notRunNow!.length}\\):\\n`));
    for (const t of titles) assert.ok(raw.includes(t), t);
    function page() {
      return progressPage(renderContext(loaded.pseudonyms, "GBP", false), report);
    }
  });

  test("the pulse counts them apart: open now is what this run found", () => {
    const c = buildPulseResult(report).counts;
    assert.equal(c.notChecked, new Set(dropped.map((f) => f.ruleId)).size);
    assert.equal(c.openNow, c.stillOpen! + c.new! + (c.firstChecked ?? 0) + (c.changed ?? 0) + (c.stricter ?? 0), "the not-checked ones aren't in open now");
    const same = buildReport({ ...first, run: { ...first.run, id: `${first.run.id}-recheck`, baselineRunId: first.run.id }, baseline: first });
    assert.equal(buildPulseResult(same).counts.notChecked, undefined, "only when there are some");
  });
});
