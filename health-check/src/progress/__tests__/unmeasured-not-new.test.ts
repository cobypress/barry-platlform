import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { buildReport, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { progressPage } from "../../render/progress.ts";
import { onePagerHtml } from "../../render/one-pager.ts";
import { renderContext } from "../../render/html.ts";
import { scoreDomains, UNSCORED_RULES } from "../../domains/scoring.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { buildPulseResult } from "../../pulse/result.ts";
import type { Finding, Run } from "../../schemas/index.ts";
import { CHANGED, hasLoosened, hasTightened } from "../../engine/loosened.ts";
import { compareWithBaseline, firstKinds, firstTimeNote, progressFigures, type Progress, type ProgressSide } from "../compare.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { micrositePages, pageText } from "../../microsite/pages.ts";

// Decision 809: where the later run has an issue for a rule and every finding the earlier run holds for it is not
// measurable, the issue is found for the first time, never new, on every kind of run; only what would otherwise be new
// moves. The note says we "could check" them where any in the group is of that kind, and the raw notes list the two
// kinds of first check under their own headings. Through the real comparison and the real render, on the synthetic
// org's recording.

const NOTE = (n: number) => `We checked ${n} more for the first time, so they aren't counted as new. The raw notes list them.`;
const COULD = (n: number) => `We could check ${n} more for the first time, so they aren't counted as new. The raw notes list them.`;
const CHECKED_HEADING = (n: number) => `Checked for the first time (${n}), so not counted as new:`;
const MEASURED_HEADING = (n: number) => `Measured for the first time (${n}), so not counted as new:`;

const now = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES, log: () => {} });
const loaded = loadRun(now.dir);
const run = loaded.input.run;
const recorded = loaded.input.findings;
// Rules with one finding, an issue, under no declared change of any kind: an ordinary comparison, so a pass then is new.
const plainIssues = [...new Set(recorded.map((f) => f.ruleId))].filter((id) => {
  const fs = recorded.filter((f) => f.ruleId === id);
  return fs.length === 1 && fs[0]!.status === "issue" && !UNSCORED_RULES.has(id) && !hasLoosened(id) && !hasTightened(id) && !Object.hasOwn(CHANGED, id);
});
const [A, B, C] = plainIssues as [string, string, string];
const titleOf = (ruleId: string) => recorded.find((f) => f.ruleId === ruleId)!.title;

type Edit = (f: Finding) => Finding | null;
const unmeasured = (ruleId: string, dv = 0): Edit => (f) => (f.ruleId === ruleId ? { ...f, status: "not_measurable", notMeasurableReason: "Not readable then.", ruleVersion: f.ruleVersion + dv } as Finding : f);
const passed = (ruleId: string): Edit => (f) => (f.ruleId === ruleId ? { ...f, status: "passed", notMeasurableReason: null } as Finding : f);
const absent = (ruleId: string): Edit => (f) => (f.ruleId === ruleId ? null : f);
const apply = (edits: Edit[]): Finding[] => recorded.flatMap((f) => edits.reduce<Finding | null>((x, e) => (x ? e(x) : null), f) ?? []);
const notRun = (edits: Edit[]): string[] => plainIssues.filter((id) => edits.some((e) => e(recorded.find((f) => f.ruleId === id)!) === null));

type Kind = "consultant-led" | "automatic" | "pulse" | "gated pulse";
const KINDS: Kind[] = ["consultant-led", "automatic", "pulse", "gated pulse"];
const runOf = (kind: Kind): Partial<Run> =>
  kind === "automatic" ? { reviewMode: "automatic" } : kind === "pulse" ? { product: "pulse" } : kind === "gated pulse" ? { product: "pulse", gated: true } : {};

/** A baseline made from the recording by `then`, re-checked by the recording itself, as `kind`. */
function pair(then: Edit[], kind: Kind = "consultant-led"): BuiltReport {
  const findings = apply(then);
  const skipped = notRun(then);
  const rules = loaded.input.rules ? { ...loaded.input.rules, rulesRun: loaded.input.rules.rulesRun.filter((id) => !skipped.includes(id)) } : loaded.input.rules;
  const baseline: ReportInput = { ...loaded.input, run: { ...run, id: "hc-2026-10-01-then" }, findings, scores: scoreDomains(run.modules, findings), rules, baseline: null };
  return buildReport({ ...loaded.input, run: { ...run, ...runOf(kind), id: "hc-2026-11-01-now", baselineRunId: baseline.run.id }, scores: scoreDomains(run.modules, recorded), baseline });
}

const notesOf = (report: BuiltReport): string[] =>
  [...progressPage(renderContext(loaded.pseudonyms, "GBP", false), report).replace(/&#39;/g, "'").matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
const firstOf = (notes: string[]) => notes.filter((n) => n.includes("for the first time"));
const rawNotes = (report: BuiltReport) => {
  const section = report.outputs.raw_notes.sections.find((s) => s.key === "progress")!;
  return report.outputs.raw_notes.versions.find((v) => v.id === section.currentVersionId)!;
};
/** The titles under a raw-notes heading, up to the next blank line or heading. */
const under = (body: string, heading: string): string[] | null => {
  const at = body.indexOf(heading);
  if (at === -1) return null;
  const out: string[] = [];
  for (const line of body.slice(at + heading.length + 1).split("\n")) {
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
const LISTS = ["fixed", "remaining", "added", "unknown", "newlyMeasured", "ruleChanged", "stricter", "changedBack", "notRunNow"] as const;
const where = (p: Progress, ruleId: string): string[] => LISTS.filter((k) => (p[k] ?? []).some((c) => c.ruleId === ruleId));

describe("an issue under a check the earlier run couldn't measure (decision 809)", () => {
  test("the recording has three ordinary issue rules to plant on, and a pass then is new on each, as today", () => {
    assert.ok(plainIssues.length >= 3, plainIssues.join());
    for (const id of [A, B, C]) assert.deepEqual(where(pair([passed(id)]).progress!, id), ["added"], id);
  });

  for (const kind of KINDS)
    test(`${kind}: not measurable then, an issue now, at the same version and at another: found for the first time, never new, marked as the unmeasured kind`, () => {
      const report = pair([unmeasured(A), unmeasured(B, -1), passed(C)], kind);
      const p = report.progress!;
      for (const id of [A, B]) {
        assert.deepEqual(where(p, id), ["newlyMeasured"], id);
        assert.ok(p.unmeasuredBefore!.includes(id), id);
      }
      assert.deepEqual(where(p, C), ["added"], "a pass then is new, as today");
      assert.deepEqual(firstOf(notesOf(report)), [COULD(2)]);
      const body = rawNotes(report).body;
      assert.deepEqual(under(body, MEASURED_HEADING(2))?.sort(), [titleOf(A), titleOf(B)].sort());
      assert.equal(under(body, CHECKED_HEADING(2)), null, "no heading for an empty kind");
      assert.ok(!body.includes("Checked for the first time"));
      assert.deepEqual(under(body, "New since then (1):"), [titleOf(C)]);
      numbersPass(report);
    });

  test("never run then: the approved sentence and heading word for word, and nothing marked", () => {
    for (const n of [1, 2]) {
      const report = pair([absent(A), ...(n === 2 ? [absent(B)] : [])]);
      const p = report.progress!;
      assert.deepEqual(p.unmeasuredBefore, []);
      assert.deepEqual(firstOf(notesOf(report)), [NOTE(n)]);
      assert.equal(under(rawNotes(report).body, CHECKED_HEADING(n))?.length, n);
      assert.ok(!rawNotes(report).body.includes("Measured for the first time"));
      numbersPass(report);
    }
  });

  test("one of each kind: the could-check form for the whole group, once; each heading with its own count; every issue under exactly one", () => {
    const report = pair([absent(A), unmeasured(B)]);
    assert.deepEqual(firstOf(notesOf(report)), [COULD(2)]);
    const body = rawNotes(report).body;
    assert.deepEqual(under(body, CHECKED_HEADING(1)), [titleOf(A)]);
    assert.deepEqual(under(body, MEASURED_HEADING(1)), [titleOf(B)]);
    assert.equal(body.split(titleOf(A)).length - 1, 1);
    assert.equal(body.split(titleOf(B)).length - 1, 1);
    numbersPass(report);
    // One alone of the unmeasured kind: the same form, there being no singular of the approved sentence.
    assert.deepEqual(firstOf(notesOf(pair([unmeasured(B)]))), [COULD(1)]);
  });

  test("the monthly result: new falls by exactly the moved issues, first checked rises by as many, open now is unchanged, and it parses", () => {
    for (const kind of ["pulse", "gated pulse", "consultant-led", "automatic"] as const) {
      const before = buildPulseResult(pair([passed(A), passed(B)], kind));
      const after = buildPulseResult(pair([unmeasured(A), unmeasured(B, -1)], kind));
      assert.equal(after.counts.new, before.counts.new! - 2, kind);
      assert.equal(after.counts.firstChecked ?? 0, (before.counts.firstChecked ?? 0) + 2, kind);
      assert.equal(after.counts.openNow, before.counts.openNow, kind);
      const c = after.counts;
      assert.equal(c.openNow, c.stillOpen! + c.new! + (c.firstChecked ?? 0) + (c.changed ?? 0) + (c.stricter ?? 0), kind);
      for (const id of [A, B]) assert.ok(!after.newIssues.some((n) => n.title === titleOf(id)), `${kind} ${id}`);
      // No schema holds the result in the engine (src/pulse/result.ts's type, firstChecked already optional in it): no key is added.
      assert.deepEqual(Object.keys(after.counts).filter((k) => !["openNow", "fixed", "stillOpen", "new", "cantTell", "cantTellByKind", "firstChecked", "changed", "stricter", "notChecked"].includes(k)), [], kind);
    }
  });

  test("the microsite's pages and the one-pager call none of them new", () => {
    const report = pair([unmeasured(A), unmeasured(B, -1)]);
    const site = micrositePages(report, loaded.pseudonyms).map((pg) => pageText(pg.html)).join("\n");
    const newList = site.split("New since then")[1] ?? "";
    for (const id of [A, B]) assert.ok(!newList.includes(titleOf(id)), id);
    const one = pageText(onePagerHtml(report, loaded.pseudonyms));
    assert.ok(!/\bnew\b/i.test(one), "the one-pager says nothing of new");
  });
});

describe("what moves and what doesn't, at the comparison (decision 809)", () => {
  const RULE = "x.plain";
  const f = (status: "issue" | "passed" | "not_measurable", ruleVersion = 1, n = 0): Finding => ({ id: `f-${status}-${ruleVersion}-${n}`, ruleId: RULE, domain: "x", status, ruleVersion, title: "T", facts: {} }) as unknown as Finding;
  const side = (runId: string, findings: Finding[], more: Partial<ProgressSide> = {}): ProgressSide =>
    ({ runId, asOf: "2026-10-31T12:00:00.000Z", findings, scores: [], overall: { status: "not_measurable" }, value: { currency: "GBP", total: { expected: 0 } }, limitsReadAt: null, ...more }) as unknown as ProgressSide;
  const cmp = (then: Finding[], now: Finding[], checkedByCode = false) => compareWithBaseline(side("a", then), side("b", now, { checkedByCode }));

  test("every earlier reading unmeasured, at any version going up, code checking or not: found for the first time", () => {
    for (const code of [false, true])
      for (const [a, b] of [[1, 1], [1, 2], [2, 5]]) {
        const p = cmp([f("not_measurable", a)], [f("issue", b)], code);
        assert.deepEqual(where(p, RULE), ["newlyMeasured"], `${a} ${b} ${code}`);
        assert.deepEqual(p.unmeasuredBefore, [RULE]);
      }
  });

  test("segments: all unmeasured moves; one unmeasured beside a pass compares as today, new", () => {
    assert.deepEqual(where(cmp([f("not_measurable", 1, 1), f("not_measurable", 1, 2)], [f("issue")]), RULE), ["newlyMeasured"]);
    for (const code of [false, true]) {
      const p = cmp([f("not_measurable", 1, 1), f("passed", 1, 2)], [f("issue")], code);
      assert.deepEqual(where(p, RULE), ["added"]);
      assert.equal(p.unmeasuredBefore, undefined);
    }
  });

  test("a reading that went back (unmeasured under a newer version) stays the check changing back, not marked", () => {
    const p = cmp([f("not_measurable", 3)], [f("issue", 2)]);
    assert.deepEqual(where(p, RULE), ["changedBack"]);
    assert.equal(p.unmeasuredBefore, undefined);
  });

  test("unmeasured then a pass, a pass then unmeasured: nothing, as today", () => {
    assert.deepEqual(where(cmp([f("passed")], [f("not_measurable")]), RULE), []);
    assert.deepEqual(where(cmp([f("not_measurable")], [f("passed")]), RULE), []);
  });

  test("the note's two forms and the figures it adds", () => {
    const base = cmp([], [f("issue")]);
    assert.equal(firstTimeNote(base), NOTE(1));
    assert.equal(firstTimeNote({ newlyMeasured: base.newlyMeasured }), NOTE(1), "a comparison made before 809");
    const um = cmp([f("not_measurable")], [f("issue")]);
    assert.equal(firstTimeNote(um), COULD(1));
    assert.deepEqual(firstKinds(um).map((k) => k.length), [0, 1]);
    assert.equal(firstTimeNote(cmp([], [])), null);
    const mixed: Progress = { ...um, newlyMeasured: [...um.newlyMeasured!, { ruleId: "x.other", title: "U", findingIds: ["u"] }, { ruleId: "x.third", title: "V", findingIds: ["v"] }] };
    assert.equal(firstTimeNote(mixed), COULD(3));
    assert.deepEqual(firstKinds(mixed).map((k) => k.length), [2, 1]);
    assert.ok(progressFigures(mixed).includes(3) && progressFigures(mixed).includes(2) && progressFigures(mixed).includes(1));
  });
});
