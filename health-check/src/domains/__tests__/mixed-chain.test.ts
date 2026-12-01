import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { progressPage, SCORE_MOVED_UNSCORED } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { INSIGHT_RULES, scoreDomains } from "../scoring.ts";
import { ALL_MODULES } from "../index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import type { Finding } from "../../schemas/index.ts";
import { CHECKS_CHANGED, progressFigures, progressListed } from "../../progress/compare.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { micrositePages, pageText } from "../../microsite/pages.ts";

// A mixed chain (DECISIONS.md 781): a health check made before 781 with every switch off (rule set 2026.11-m3,
// stuck-in-stage scored at version 2, the lead journey's two checks at their earlier versions, and neither the lead
// journey's nor the case status paths' own checks run), then a re-check by the engine as it is now. What the
// between-runs pages say: stuck-in-stage passes since we changed the check, never fixed, with the approved
// score-moved note on its area (780); the checks run for the first time are checked for the first time, never new (779).

const RULE = "cur.stuck-in-stage";
/** The checks 781 made part of every run, which a run before it with the switches off never ran. */
const FIRST_RUN = ["lead.source-win-rate", "lead.fast-conversion", "svc.stuck-in-status", "svc.reopened-time", "svc.closed-straight", "svc.sent-back-cases"];

const now = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES, log: () => {} });
const loaded = loadRun(now.dir);
const read = <T>(file: string): T => JSON.parse(readFileSync(join(now.dir, file), "utf8")) as T;
// As the documents read them: the stored insights (lead.fast-conversion, svc.stuck-in-status, svc.sent-back-cases) left out.
// The synthetic org can't measure the lead journey's served check, so it is read here as raising an issue: the
// first-time path is then read, on the check 781 made part of every run.
const findings = loaded.input.findings.map((f) => (f.ruleId === "lead.source-win-rate" ? { ...f, status: "issue" as const, severity: "medium" as const, notMeasurableReason: null } : f));
const stored = read<Finding[]>("findings.json");
const run = loaded.input.run;

/** As the engine at e6d29e64 stored the run, switches off. */
const before = (): ReportInput => {
  const older = findings
    .filter((f) => !FIRST_RUN.includes(f.ruleId))
    .map((f) => (f.ruleId === RULE ? { ...f, ruleVersion: 2, status: "issue" as const, severity: "high" as const } : f.ruleId === "lead.response-time" ? { ...f, ruleVersion: 1 } : f.ruleId === "lead.no-first-response" ? { ...f, ruleVersion: 2 } : f));
  const rules = loaded.input.rules ? { ...loaded.input.rules, rulesRun: loaded.input.rules.rulesRun.filter((r) => !FIRST_RUN.includes(r)) } : null;
  const earlierRun = { ...run, id: "hc-2026-09-30-earlier", ruleSetVersion: "2026.11-m3", areaReasons: undefined };
  return { ...loaded.input, run: earlierRun, findings: older, rules, scores: scoreDomains(run.modules, older, "2026.11-m3") };
};

describe("a run made before 781, switches off, then a re-check now (decision 781)", () => {
  const report = buildReport({ ...loaded.input, findings, run: { ...run, baselineRunId: "hc-2026-09-30-earlier" }, baseline: before() });
  const p = report.progress!;
  const where = (ruleId: string) => (["fixed", "remaining", "added", "unknown", "newlyMeasured", "ruleChanged", "stricter", "changedBack", "notRunNow"] as const).filter((k) => (p[k] ?? []).some((c) => c.ruleId === ruleId));

  test("the earlier run is as 781 describes it, and this one runs version 4 under m4", () => {
    assert.equal(findings.find((f) => f.ruleId === RULE)!.ruleVersion, 4);
    assert.ok(FIRST_RUN.every((r) => stored.some((f) => f.ruleId === r)), "every check 781 made default ran now, the stored insights included");
    assert.equal(run.ruleSetVersion, "2026.11-m4");
    for (const r of ["lead.source-win-rate", "svc.reopened-time", "svc.closed-straight"]) assert.ok(loaded.input.rules!.rulesRun.includes(r), `${r}, a served check, in the run's list`);
    assert.ok(FIRST_RUN.some((r) => !INSIGHT_RULES.has(r) && findings.some((f) => f.ruleId === r && f.status === "issue")), "and at least one served check raised an issue, so the first-time path is read");
  });

  test("stuck-in-stage: passing since we changed the check, never fixed; its area carries the approved score-moved note", () => {
    assert.deepEqual(where(RULE), ["ruleChanged"]);
    const page = progressPage(renderContext(loaded.pseudonyms, "GBP", false), report).replace(/&#39;/g, "'");
    const notes = [...page.matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
    assert.ok(notes.some((n) => new RegExp(`^Current pipeline \\d+ to \\d+\\. ${SCORE_MOVED_UNSCORED.replace(/[.']/g, (c) => `\\${c}`)}$`).test(n)), notes.join("\n"));
  });

  test("the lead journey's and case paths' checks: an issue is checked for the first time, never new; the rest in no list", () => {
    for (const ruleId of FIRST_RUN) {
      // A stored insight is never compared (703); a served check that raised an issue is checked for the first time.
      const raised = !INSIGHT_RULES.has(ruleId) && findings.some((f) => f.ruleId === ruleId && f.status === "issue");
      assert.deepEqual(where(ruleId), raised ? ["newlyMeasured"] : [], ruleId);
    }
    assert.equal(p.added.filter((c) => FIRST_RUN.includes(c.ruleId)).length, 0, "never new");
    const notes = JSON.stringify(report.outputs);
    assert.match(notes, /Checked for the first time \(\d+\), so not counted as new/);
    // Stuck-in-stage is read now at version 4, shown and not scored: under its own heading, never "passing" (DECISIONS.md 806).
    assert.match(notes, /No longer scored since we changed the check \(1\), so not counted as fixed or as open/);
    assert.doesNotMatch(notes, /Passing since we changed the check/);
  });

  // With 782's slide: the score-moved note on this chain is decided once, and the slide shows the titles the number
  // check's overflow figures leave out (DECISIONS.md 782, 785).
  test("the score-moved note's area is the one progressListed makes room for, and the slide shows the titles it counts", () => {
    assert.deepEqual(p.unscoredMoves, ["current_pipeline"]);
    const listed = progressListed(p);
    assert.ok(p.remaining.length > listed, `a list longer than it shows: ${p.remaining.length} still open, ${listed} shown`);
    const html = progressPage(renderContext(loaded.pseudonyms, "GBP", false), report);
    for (const [title, items] of [["Fixed", p.fixed], ["Still open", p.remaining], ["New since then", p.added]] as const) {
      if (!items.length) continue;
      const ul = new RegExp(`<h3>${title} \\(${items.length}\\)</h3><ul>(.*?)</ul>`).exec(html)![1]!;
      const shown = ul.split("<li>").length - 1 - (items.length > listed ? 1 : 0);
      assert.equal(shown, Math.min(listed, items.length), title);
      if (items.length > listed) {
        assert.ok(ul.includes(`And ${items.length - listed} more in the raw notes.`), title);
        assert.ok(progressFigures(p).includes(items.length - listed), title);
      }
    }
  });

  test("the lead journey's changed checks are open as before, never fixed or new", () => {
    for (const ruleId of ["lead.response-time", "lead.no-first-response"]) {
      const kinds = where(ruleId);
      assert.ok(!kinds.includes("added") && !kinds.includes("fixed"), `${ruleId}: ${kinds.join(", ")}`);
    }
  });
});

// Decision 786, on the chain 785 admitted: the earlier run made under 2026.11-m3 by an automatic run that couldn't read
// which closed stages are lost (so its three checks that need them weren't measured, as the deployed engine's stored
// run shows), then a re-check now, which reads them from the stages' names. Both pairs are shown and only the money moved, so
// the money form prints (788); the score-moved note names Current pipeline in a paragraph of its own, after a "Biggest moves"
// line that names Activity alone.
const CLOSED_STAGES = ["act.deals-without-activity", "act.won-vs-lost-activity", "rev.win-backs"];
const UNSPLIT = "Salesforce's setting can't tell lost from no decision for: Closed Lost, Closed No Decision. If you tell us which each is, your next health check can measure this.";
const beforeStages = (): ReportInput => {
  const earlier = before();
  const older = earlier.findings.map((f): Finding => {
    if (!CLOSED_STAGES.includes(f.ruleId)) return f;
    const { orgWords: _, ...rest } = f;
    return { ...rest, status: "not_measurable", severity: "info", summary: UNSPLIT, notMeasurableReason: UNSPLIT, notMeasurableKind: "needs_input", value: { kind: "not_sized", reason: "No finding to size." } };
  });
  return { ...earlier, findings: older, scores: scoreDomains(run.modules, older, "2026.11-m3") };
};

describe("decision 786: a re-check across the rule set change says our checks changed, and the score-moved note names its area", () => {
  const report = buildReport({ ...loaded.input, findings, run: { ...run, baselineRunId: "hc-2026-09-30-earlier" }, baseline: beforeStages() });
  const p = report.progress!;
  const html = progressPage(renderContext(loaded.pseudonyms, "GBP", false), report);
  const notes = [...html.replace(/&#39;/g, "'").matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);

  test("the money form, directly above the line on money, on the slide, in the raw notes and on the microsite", () => {
    assert.equal(report.input.baseline!.run.ruleSetVersion, "2026.11-m3");
    // Both pairs shown; only the money moved (the score reads 67 to 67), so the money form (DECISIONS.md 788).
    assert.ok(p.score.before !== null && p.score.before === p.score.after, "the score pair shown, not moved");
    assert.ok(p.worth && p.worth.before !== p.worth.after, "the money moved");
    assert.equal(p.checksChanged, "money");
    assert.equal(notes.at(-2), CHECKS_CHANGED.money);
    assert.match(notes.at(-1)!, /^Some of the change in money/);
    const section = report.outputs.raw_notes.sections.find((s) => s.key === "progress")!;
    const body = report.outputs.raw_notes.versions.find((v) => v.id === section.currentVersionId)!;
    assert.equal(body.body.split(CHECKS_CHANGED.money).length - 1, 1, "in the raw notes");
    assert.deepEqual(body.numberCheck.unmatched, []);
    assert.ok(micrositePages(report, loaded.pseudonyms).find((pg) => pg.slug === "progress")!.html.replace(/&#39;/g, "'").includes(CHECKS_CHANGED.money), "on the microsite");
  });

  test("Current pipeline's note is its own paragraph, directly after a 'Biggest moves' line naming Activity alone", () => {
    assert.deepEqual(p.unscoredMoves, ["current_pipeline"]);
    const at = notes.findIndex((n) => n.startsWith("Biggest moves:"));
    const activity = p.areas.find((a) => a.domain === "activity")!;
    assert.equal(notes[at], `Biggest moves: Activity ${activity.before} to ${activity.after}.`);
    const area = p.areas.find((a) => a.domain === "current_pipeline")!;
    assert.equal(notes[at + 1], `Current pipeline ${area.before} to ${area.after}. ${SCORE_MOVED_UNSCORED}`);
    assert.equal(notes.filter((n) => n.includes(SCORE_MOVED_UNSCORED)).length, 1);
  });

  test("the number check passes on the slide", () => {
    assert.deepEqual(checkNumbers(pageText(html), report.dataset).unmatched, []);
  });
});

