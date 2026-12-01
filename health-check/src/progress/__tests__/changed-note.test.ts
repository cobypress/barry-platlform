import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildReport, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { changedNote, progressPage } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { scoreDomains } from "../../domains/scoring.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import type { Finding } from "../../schemas/index.ts";
import { changedKinds, changedPassNow, compareWithBaseline, progressFigures, type Progress, type ProgressSide } from "../compare.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { micrositePages, pageText } from "../../microsite/pages.ts";

// Decision 806: the "we changed how we check" note says an issue passes now only where every one of them passes at a
// version we score. Where any is read at a version we show and don't score (cur.stuck-in-stage version 4, 778), the
// owner's plainer sentence for the whole group, and the raw notes list that kind under a heading of its own. Through
// the real comparison and the real render, on the synthetic org's recording.

const STUCK = "cur.stuck-in-stage";
const USAGE = "int.api-usage";
const LEAD = "lead.response-time";

const SINGULAR_PLAIN = "We've changed how we check one of the earlier issues. We can't tell from this whether it was fixed, so we don't count it as fixed or as open. The raw notes name it.";
const SINGULAR_PASS = "We've changed how we check one of the earlier issues, and it passes now. We can't tell from this whether it was fixed, so we don't count it as fixed or as open. The raw notes name it.";
const plural = (n: number) => `We've changed how we check ${n} of the earlier issues. We can't tell from this whether they were fixed, so we don't count them as fixed or as open. The raw notes name them.`;
const pluralPass = (n: number) => `We've changed how we check ${n} of the earlier issues, and they pass now. We can't tell from this whether they were fixed, so we don't count them as fixed or as open. The raw notes name them.`;
const UNSCORED_HEADING = (n: number) => `No longer scored since we changed the check (${n}), so not counted as fixed or as open:`;
const PASSING_HEADING = (n: number) => `Passing since we changed the check (${n}), so not counted as fixed:`;

const now = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES, log: () => {} });
const loaded = loadRun(now.dir);
const run = loaded.input.run;
const recorded = loaded.input.findings;
const titleOf = (ruleId: string) => recorded.find((f) => f.ruleId === ruleId)!.title;

type Edit = (f: Finding) => Finding;
const usageFacts = (share: number) => ({ DailyApiRequestsShare: 1, DailyApiRequestsUsed: 1000, DailyApiRequestsMax: 100_000, DailyAsyncApexExecutionsShare: share });
/** As read: stuck-in-stage at version 4, a pass shown and never scored. */
const stuckAt = (version: number, status: "issue" | "passed"): Edit => (f) => (f.ruleId === STUCK ? { ...f, ruleVersion: version, status, ...(status === "issue" ? { severity: "high" as const } : {}) } : f);
/** int.api-usage at 88%: an issue under version 2, a pass under version 3 only because we loosened it (732). */
const usageAt = (version: number, status: "issue" | "passed"): Edit => (f) => (f.ruleId === USAGE ? { ...f, ruleVersion: version, status, notMeasurableReason: null, facts: usageFacts(88), ...(status === "issue" ? { severity: "medium" as const } : {}) } : f);
/** The lead journey's first response check, declared as changed from version 1 to 2 (778). */
const leadAt = (version: number, status: "issue" | "passed"): Edit => (f) => (f.ruleId === LEAD ? { ...f, ruleVersion: version, status, notMeasurableReason: null, ...(status === "issue" ? { severity: "medium" as const } : {}) } : f);
const apply = (edits: Edit[]): Finding[] => recorded.map((f) => edits.reduce((x, e) => e(x), f));

const inputOf = (id: string, findings: Finding[], baseline: ReportInput | null): ReportInput => ({
  ...loaded.input,
  run: { ...run, id, ...(baseline ? { baselineRunId: baseline.run.id } : {}) },
  findings,
  scores: scoreDomains(run.modules, findings),
  baseline,
});

/** A chain of runs, each re-checking the one before, by the edits each makes to the recording; the last one's report. */
function chain(...runs: Edit[][]): BuiltReport {
  let input: ReportInput | null = null;
  runs.forEach((edits, i) => {
    input = inputOf(`hc-2026-1${i}-01-run${i}`, apply(edits), input);
  });
  return buildReport(input!);
}

const notesOf = (report: BuiltReport): string[] =>
  [...progressPage(renderContext(loaded.pseudonyms, "GBP", false), report).replace(/&#39;/g, "'").matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
const rawNotes = (report: BuiltReport) => {
  const section = report.outputs.raw_notes.sections.find((s) => s.key === "progress")!;
  return report.outputs.raw_notes.versions.find((v) => v.id === section.currentVersionId)!;
};
const changedOf = (notes: string[]) => notes.filter((n) => n.startsWith("We've changed how we check"));
/** The titles under a raw-notes heading, up to the next blank line or heading. */
const under = (body: string, heading: string): string[] | null => {
  const at = body.indexOf(heading);
  if (at === -1) return null;
  const rest = body.slice(at + heading.length + 1).split("\n");
  const out: string[] = [];
  for (const line of rest) {
    if (!line || /\(\d+\)/.test(line) || line.endsWith(":")) break;
    out.push(line);
  }
  return out;
};
const numbersPass = (report: BuiltReport) => {
  assert.deepEqual(rawNotes(report).numberCheck.unmatched, [], "the raw notes' number check");
  const html = progressPage(renderContext(loaded.pseudonyms, "GBP", false), report);
  assert.deepEqual(checkNumbers(pageText(html), report.dataset).unmatched, [], "the slide's number check");
};

describe("the changed-check note by the later reading's kind (decision 806)", () => {
  test("(i) one issue at version 2, then version 4: the owner's singular, word for word, under the new raw-notes heading alone", () => {
    const report = chain([stuckAt(2, "issue")], []);
    const p = report.progress!;
    assert.deepEqual(p.ruleChanged!.map((c) => c.ruleId), [STUCK]);
    assert.deepEqual(p.changedUnscored, [STUCK]);
    assert.deepEqual(changedOf(notesOf(report)), [SINGULAR_PLAIN]);
    const body = rawNotes(report).body;
    assert.deepEqual(under(body, UNSCORED_HEADING(1)), [titleOf(STUCK)]);
    assert.ok(!body.includes("Passing since we changed the check"), "no heading for an empty kind");
    assert.ok(!body.includes("passes now") && !notesOf(report).some((n) => n.includes("passes now")));
    numbersPass(report);
  });

  test("(iii) one loosened-rule pass only: today's singular, today's heading (1), no new heading", () => {
    const report = chain([usageAt(2, "issue")], [usageAt(3, "passed")]);
    const p = report.progress!;
    assert.deepEqual(p.ruleChanged!.map((c) => c.ruleId), [USAGE]);
    assert.deepEqual(p.changedUnscored, []);
    assert.deepEqual(changedOf(notesOf(report)), [SINGULAR_PASS]);
    const body = rawNotes(report).body;
    assert.deepEqual(under(body, PASSING_HEADING(1)), [titleOf(USAGE)]);
    assert.ok(!body.includes("No longer scored since we changed the check"), "no heading for an empty kind");
    numbersPass(report);
  });

  test("(iv) one of each: the plural plainer note for 2, both headings each (1)", () => {
    const report = chain([stuckAt(2, "issue"), usageAt(2, "issue")], [usageAt(3, "passed")]);
    const p = report.progress!;
    assert.deepEqual(p.ruleChanged!.map((c) => c.ruleId).sort(), [USAGE, STUCK].sort());
    assert.deepEqual(changedOf(notesOf(report)), [plural(2)]);
    const body = rawNotes(report).body;
    assert.deepEqual(under(body, PASSING_HEADING(1)), [titleOf(USAGE)]);
    assert.deepEqual(under(body, UNSCORED_HEADING(1)), [titleOf(STUCK)]);
    assert.ok(progressFigures(p).includes(1) && progressFigures(p).includes(2));
    numbersPass(report);
  });

  test("(ii) two of the unscored kind: the plural plainer note, heading (2)", () => {
    // Only one rule has a version we show and don't score, so the second is the first's entry under a second rule
    // id, both read now at version 4, rendered through the real page and the real number check.
    const report = chain([stuckAt(2, "issue")], []);
    const p = report.progress!;
    const twin = { ...p.ruleChanged![0]!, ruleId: `${STUCK}.twin` };
    const two: Progress = { ...p, ruleChanged: [...p.ruleChanged!, twin], changedUnscored: [STUCK, twin.ruleId] };
    const built = { ...report, progress: two };
    assert.deepEqual(changedOf(notesOf(built)), [plural(2)]);
    assert.deepEqual(changedKinds(two).map((k) => k.length), [0, 2]);
    assert.ok(progressFigures(two).includes(2));
    const html = progressPage(renderContext(loaded.pseudonyms, "GBP", false), built);
    assert.deepEqual(checkNumbers(pageText(html), built.dataset).unmatched.filter((u) => u.raw === "2"), []);
  });

  test("(v) the chains: I2 P4 and I3 P4 say it once, plainer; the run after says nothing; I2 P4 I2 is a version going back, nothing said", () => {
    for (const v of [2, 3]) {
      const first = chain([stuckAt(v, "issue")], []);
      assert.deepEqual(changedOf(notesOf(first)), [SINGULAR_PLAIN], `I${v} P4`);
    }
    const third = chain([stuckAt(3, "issue")], [], []);
    assert.equal(third.progress!.ruleChanged, undefined, "I3 P4 P4: nothing");
    assert.deepEqual(changedOf(notesOf(third)), []);
    assert.ok(!rawNotes(third).body.includes("since we changed the check"));
    const back = chain([stuckAt(2, "issue")], [], [stuckAt(2, "issue")]);
    assert.ok(back.progress!.changedBack!.some((c) => c.ruleId === STUCK), "I2 P4 I2: open, never new");
    assert.deepEqual(changedOf(notesOf(back)), []);
  });

  test("(v) a lead journey version change: an issue at 1, a pass at 2, scored: passes now, under the passing heading", () => {
    const report = chain([leadAt(1, "issue")], [leadAt(2, "passed")]);
    const p = report.progress!;
    assert.deepEqual(p.ruleChanged!.map((c) => c.ruleId), [LEAD]);
    assert.deepEqual(changedOf(notesOf(report)), [SINGULAR_PASS]);
    assert.deepEqual(under(rawNotes(report).body, PASSING_HEADING(1)), [titleOf(LEAD)]);
    // With stuck-in-stage's version change beside it, the whole group takes the plainer form.
    const both = chain([leadAt(1, "issue"), stuckAt(2, "issue")], [leadAt(2, "passed")]);
    assert.deepEqual(changedOf(notesOf(both)), [plural(2)]);
    numbersPass(both);
  });

  test("the microsite's pages say nothing of it, as 778 left them", () => {
    const report = chain([stuckAt(2, "issue"), usageAt(2, "issue")], [usageAt(3, "passed")]);
    const html = micrositePages(report, loaded.pseudonyms).map((pg) => pg.html).join("\n");
    assert.ok(!html.includes("since we changed the check") && !html.includes("changed how we check"));
  });
});

describe("what tells the kinds apart, and a comparison made before 806 (decision 806)", () => {
  const f = (ruleId: string, status: "issue" | "passed", ruleVersion: number, title = "T") => ({ id: `f-${ruleId}-${status}-${ruleVersion}`, ruleId, domain: "x", status, ruleVersion, title, facts: {} }) as unknown as Finding;
  const side = (runId: string, findings: Finding[]): ProgressSide =>
    ({ runId, asOf: "2026-10-31T12:00:00.000Z", findings, scores: [], overall: { status: "not_measurable" }, value: { currency: "GBP", total: { expected: 0 } }, limitsReadAt: null }) as unknown as ProgressSide;

  test("by the later reading's rule and version, never its words", () => {
    // Version 4 under another title is still unscored; a scored version under version 4's own title is still scored.
    const renamed = compareWithBaseline(side("a", [f(STUCK, "issue", 2)]), side("b", [f(STUCK, "passed", 4, "Something else")]));
    assert.deepEqual(renamed.changedUnscored, [STUCK]);
    const lead = compareWithBaseline(side("a", [f(LEAD, "issue", 1)]), side("b", [f(LEAD, "passed", 2, titleOf(STUCK))]));
    assert.deepEqual(lead.changedUnscored, []);
    assert.equal(changedPassNow(lead), true);
    assert.equal(changedPassNow(renamed), false);
  });

  test("any one unscored makes the whole group plainer, not only all", () => {
    const p = compareWithBaseline(side("a", [f(STUCK, "issue", 2), f(LEAD, "issue", 1)]), side("b", [f(STUCK, "passed", 4), f(LEAD, "passed", 2)]));
    assert.deepEqual(p.ruleChanged!.map((c) => c.ruleId).sort(), [LEAD, STUCK].sort());
    assert.equal(changedPassNow(p), false);
    assert.equal(changedNote(2, changedPassNow(p)), plural(2));
  });

  test("the plainer forms never say anything passes; the others are today's words", () => {
    assert.equal(changedNote(1, false), SINGULAR_PLAIN);
    assert.equal(changedNote(7, false), plural(7));
    assert.equal(changedNote(1, true), SINGULAR_PASS);
    assert.equal(changedNote(7, true), pluralPass(7));
    for (const n of [1, 2, 99]) assert.doesNotMatch(changedNote(n, false), /pass/);
  });

  test("planted: a comparison stored before 806, without the kinds, prints the plainer note and doesn't throw", () => {
    for (const edits of [[[stuckAt(2, "issue")], []], [[usageAt(2, "issue")], [usageAt(3, "passed")]]] as Edit[][][]) {
      const report = chain(...edits);
      const { changedUnscored: _, ...stored } = report.progress!;
      const built = { ...report, progress: stored as Progress };
      assert.deepEqual(changedOf(notesOf(built)), [SINGULAR_PLAIN]);
      assert.deepEqual(changedKinds(stored).map((k) => k.length), [1, 0], "listed as before, under the one heading it had");
      assert.deepEqual(progressFigures(stored).filter((n) => n === 1).length > 0, true);
    }
  });
});
