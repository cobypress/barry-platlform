import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { buildReport, PROGRESS, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { progressPage } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { micrositePages, micrositeMisses, pageText } from "../../microsite/pages.ts";
import { checkNumbers, scopeDataset, type FigureSet } from "../../numbercheck/index.ts";
import { CRITICAL_CAP, overallScore, scoreDomain, scoreDomains } from "../../domains/scoring.ts";
import { domainLabel } from "../../narrative/select.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { plantRecheck } from "../../testing/recheck.ts";
import type { Finding, NumberOverride, Score } from "../../schemas/index.ts";
import type { ValueModel } from "../../value/model.ts";
import { ATTRIBUTION_WEIGHT, compareWithBaseline, progressFigures, progressNoteWeight, progressPoints, type Progress, type ProgressSide } from "../compare.ts";
import { ATTRIBUTION_WITHHELD_SENTENCE, attributionAreaLines, attributionFigures, attributionNote, attributionOf, attributionSentences, isParts, type Attribution, type AttributionParts } from "../attribution.ts";

// Decision 865: what moved the score between two checks, as a walk through the real scorer (S0 the earlier score as
// stored, S1 with the fixed rules replaced by this run's findings, S2 with the new issues' rules replaced too, S3
// this run's score). Each planted pair here is two runs of the synthetic org's recording, the earlier one edited, so
// every score is the real scorer's.

const runDir = (await runFromRecording({ answers: loadAnswers() })).dir;
const loaded = loadRun(runDir);
const run = loaded.input.run;
const recorded = loaded.input.findings;

type Edit = (f: Finding) => Finding;
const apply = (findings: Finding[], ...edits: Edit[]): Finding[] => findings.map((f) => edits.reduce((x, e) => e(x), f));
const fix = (ruleId: string): Edit => (f) => (f.ruleId === ruleId && f.status === "issue" ? { ...f, status: "passed", value: { kind: "not_sized", reason: "Passed." } } : f);
const raise = (ruleId: string, severity: Finding["severity"] = "medium", confidence: Finding["confidence"] = "high"): Edit => (f) => (f.ruleId === ruleId ? { ...f, status: "issue", severity, confidence, notMeasurableReason: null } : f);
const unmeasured = (pick: (f: Finding) => boolean): Edit => (f) => (pick(f) ? { ...f, status: "not_measurable", notMeasurableReason: "Not readable this time.", value: { kind: "not_sized", reason: "Not measured." } } : f);

const EARLIER_ID = "hc-2026-07-01-00000001";
const inputOf = (id: string, findings: Finding[], baseline: ReportInput | null, extra: Partial<ReportInput> = {}): ReportInput => ({
  ...loaded.input,
  run: { ...run, id, baselineRunId: baseline ? baseline.run.id : null },
  findings,
  scores: scoreDomains(run.modules, findings),
  baseline,
  ...extra,
});
const earlierOf = (findings: Finding[], extra: Partial<ReportInput> = {}): ReportInput => inputOf(EARLIER_ID, findings, null, extra);
/** The re-check of `then` by `now`, both scored by the real scorer. */
const pair = (then: Finding[] | ReportInput, now: Finding[], extra: Partial<ReportInput> = {}): BuiltReport =>
  buildReport(inputOf(`${run.id}-recheck`, now, Array.isArray(then) ? earlierOf(then) : then, extra));

const attributionOfReport = (r: BuiltReport): Attribution => r.progress!.attribution!;
const parts = (x: Attribution["overall"] | Attribution["areas"][number]): AttributionParts => {
  assert.ok(isParts(x), `withheld: ${JSON.stringify(x)}`);
  return x as AttributionParts;
};
const areaOf = (a: Attribution, domain: string) => a.areas.find((x) => x.domain === domain)!;

/** Every part given sums to its move, matches the comparison's own pair, fixes never take away and new issues never add. */
function assertSums(r: BuiltReport, what: string): void {
  const p = r.progress!;
  const a = p.attribution!;
  const hold = (x: AttributionParts, before: number | null, after: number | null, where: string) => {
    assert.equal(x.before + x.fixedPts + x.newPts + x.restPts, x.after, `${what}: ${where} sums`);
    assert.deepEqual([x.before, x.after], [before, after], `${what}: ${where} is the printed pair`);
    assert.ok(x.fixedPts >= 0 && x.newPts <= 0, `${what}: ${where} signs`);
  };
  if (isParts(a.overall)) hold(a.overall, p.score.before, p.score.after, "overall");
  assert.deepEqual(a.areas.map((x) => x.domain), p.areas.map((x) => x.domain), `${what}: one entry an area`);
  for (const x of a.areas) if (isParts(x)) hold(x, p.areas.find((y) => y.domain === x.domain)!.before, p.areas.find((y) => y.domain === x.domain)!.after, x.domain);
}

const pseudonyms = loaded.pseudonyms;
const slide = (r: BuiltReport): string => progressPage(renderContext(pseudonyms, "GBP", false), r).replace(/&#39;/g, "'");
const notesOf = (html: string) => [...html.matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
const rawProgress = (r: BuiltReport) => {
  const section = r.outputs.raw_notes.sections.find((s) => s.key === "progress")!;
  const version = r.outputs.raw_notes.versions.find((v) => v.id === section.currentVersionId)!;
  return { section, body: version.body, scope: scopeDataset(r.dataset, r.scopes.get(section.id)!) };
};
const micrositeProgress = (r: BuiltReport): string => micrositePages(r, pseudonyms).find((p) => p.slug === "progress")!.html.replace(/&#39;/g, "'");

/** The sentences print the same on the slide, in the raw notes and on the microsite, and every figure on each traces. */
function assertPrinted(r: BuiltReport, overall: string | null, lines: string[], what: string): void {
  assert.equal(attributionNote(r.progress!.attribution), overall, `${what}: the overall's note`);
  assert.deepEqual(attributionAreaLines(r.progress!.attribution).map((l) => l.text), lines, `${what}: the area lines`);
  const notes = notesOf(slide(r));
  assert.equal(notes.filter((n) => n === overall).length, overall ? 1 : 0, `${what}: the slide's one note`);
  for (const l of lines) assert.ok(!slide(r).includes(l), `${what}: no area line on the slide`);
  const raw = rawProgress(r);
  if (overall) assert.ok(raw.body.includes(overall), `${what}: in the raw notes`);
  for (const l of lines) assert.ok(raw.body.includes(l), `${what}: ${l} in the raw notes`);
  assert.deepEqual(checkNumbers(raw.body, raw.scope).unmatched, [], `${what}: the raw notes' check`);
  assert.equal(raw.section.status, "draft", `${what}: the raw notes' section is a draft`);
  const site = micrositeProgress(r);
  if (overall) assert.ok(site.includes(overall), `${what}: on the microsite`);
  for (const l of lines) assert.ok(site.includes(l), `${what}: ${l} on the microsite`);
  assert.deepEqual(micrositeMisses(micrositePages(r, pseudonyms), r, pseudonyms), [], `${what}: the microsite's check`);
  assert.deepEqual(checkNumbers(pageText(slide(r)), raw.scope).unmatched, [], `${what}: the slide's check`);
}

// ─── The re-check fixtures ──────────────────────────────────────────────────

describe("the sum holds for every area and the overall on the re-check fixtures (DECISIONS.md 865)", () => {
  test("two rules fixed and one new, as progress.test.ts plants them: overall 66, 67, 66, 66", () => {
    const issueRules = [...new Set(recorded.filter((f) => f.status === "issue").map((f) => f.ruleId))];
    const passedRule = recorded.find((f) => f.status === "passed" && !issueRules.includes(f.ruleId))!.ruleId;
    const r = pair(recorded, apply(recorded, fix(issueRules[0]!), fix(issueRules[1]!), raise(passedRule)));
    assertSums(r, "progress.test");
    const a = attributionOfReport(r);
    assert.deepEqual(parts(a.overall), { before: 66, after: 66, fixedPts: 1, newPts: -1, restPts: 0, fixedRules: 2, newRules: 1 });
    assert.deepEqual(parts(areaOf(a, "configuration")), { domain: "configuration", before: 79, after: 85, fixedPts: 6, newPts: 0, restPts: 0, fixedRules: 2, newRules: 0, fixedFindingIds: r.progress!.fixed.flatMap((c) => c.findingIds), newFindingIds: [] } as AttributionParts);
    assert.deepEqual([parts(areaOf(a, "technical_health")).fixedPts, parts(areaOf(a, "technical_health")).newPts], [0, -5]);
    assertPrinted(
      r,
      // A score that did not move stays at its figure (DECISIONS.md 866), never "went from 66 to 66".
      "Your score stayed at 66. The 2 issues you fixed added 1 point, and 1 new issue took off 1.",
      [`${domainLabel("configuration")} 79 to 85: fixes +6, new issues 0, other changes 0.`, `${domainLabel("technical_health")} 73 to 68: fixes 0, new issues −5, other changes 0.`],
      "progress.test",
    );
  });

  test("plantRecheck's folders, the earlier one scored again: every part given, every area summed", () => {
    const base = mkdtempSync(join(tmpdir(), "hc-attribution-"));
    const dir = join(base, "hc-2026-11-09-00000002");
    const { earlier } = plantRecheck(runDir, dir);
    const later = loadRun(dir);
    const r = buildReport(later.input);
    assertSums(r, "plantRecheck");
    const a = attributionOfReport(r);
    // The earlier folder's planted issue is fixed now: historic pipeline's earlier score is the one its findings give.
    const h = parts(areaOf(a, "historic_pipeline"));
    assert.equal(h.before, scoreDomain("historic_pipeline", loadRun(earlier).input.findings).status === "measured" ? (scoreDomain("historic_pipeline", loadRun(earlier).input.findings) as { score: number }).score : -1);
    assert.ok(h.fixedPts > 0 && h.fixedRules === 1, JSON.stringify(h));
    assert.ok(a.areas.every(isParts), JSON.stringify(a.areas.filter((x) => !isParts(x))));
    assert.ok(isParts(a.overall));
  });
});
// ─── Property: random finding sets ──────────────────────────────────────────

/** A small seeded generator, so a failure names its seed and repeats. */
const rng = (seed: number) => () => {
  seed = (seed + 0x6d2b79f5) | 0;
  let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
  t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
  return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
};
// Critical only now and then: one open critical issue caps both runs at 49, and the overall would seldom move.
const SEVERITIES = ["high", "medium", "low", "info", "high", "medium", "low", "info", "high", "medium", "low", "info", "high", "medium", "low", "info", "critical"] as const;
const CONFIDENCES = ["high", "medium", "low"] as const;
const value = { currency: "GBP", total: { expected: 0 } } as unknown as ValueModel;
const side = (runId: string, findings: Finding[]): ProgressSide => {
  const scores = scoreDomains(run.modules, findings);
  return { runId, asOf: run.asOf, findings, scores, overall: overallScore(scores, findings), value, limitsReadAt: null };
};

function mutate(findings: Finding[], next: () => number): Finding[] {
  const rules = [...new Set(findings.map((f) => f.ruleId))];
  const edits = new Map<string, (fs: Finding[]) => Finding[]>();
  for (const ruleId of rules) {
    const roll = next();
    const pick = <T>(xs: readonly T[]): T => xs[Math.floor(next() * xs.length)]!;
    if (roll < 0.12) edits.set(ruleId, (fs) => fs.map((f) => (f.status === "issue" ? { ...f, status: "passed" } : f)));
    else if (roll < 0.22) edits.set(ruleId, (fs) => fs.map((f) => ({ ...f, status: "issue", severity: pick(SEVERITIES), confidence: pick(CONFIDENCES) })));
    else if (roll < 0.3) edits.set(ruleId, (fs) => fs.map((f) => (f.status === "issue" ? { ...f, severity: pick(SEVERITIES), confidence: pick(CONFIDENCES) } : f)));
    else if (roll < 0.34) edits.set(ruleId, (fs) => fs.map((f) => ({ ...f, status: "not_measurable", notMeasurableReason: "Not readable this time." })));
    else if (roll < 0.36) edits.set(ruleId, () => []);
  }
  return rules.flatMap((ruleId) => {
    const fs = findings.filter((f) => f.ruleId === ruleId);
    return edits.get(ruleId)?.(fs) ?? fs;
  });
}

/**
 * The figures the progress section's scope holds from the comparison alone, as buildReport registers them: a subset
 * of the section's scope, so a sentence that passes here passes there.
 */
const progressScope = (p: Progress): FigureSet => ({
  figures: [...progressFigures(p).map((value) => ({ source: PROGRESS, kind: "number" as const, value })), ...progressPoints(p).map((value) => ({ source: PROGRESS, kind: "points" as const, value }))],
  dates: [],
  identifiers: [],
  tokens: [],
  labels: [],
});

describe("the sum holds as a property over random finding sets (DECISIONS.md 865)", () => {
  test("5,000 random pairs: every part given sums to its move, with the right signs, and most are given; no sentence takes off or adds 0, and every one passes the number check (867)", () => {
    let given = 0;
    let total = 0;
    let overallGiven = 0;
    let moved = 0;
    let printed = 0;
    let zeroAfter = 0;
    let built = 0;
    for (let seed = 1; seed <= 5000; seed++) {
      const next = rng(seed);
      const then = mutate(recorded, next);
      const now = mutate(then, next);
      const [a, b] = [side("hc-then", then), side("hc-now", now)];
      const p = compareWithBaseline(a, b);
      const at = attributionOf(p, { findings: then, scores: a.scores }, { findings: now, overall: b.overall });
      const what = `seed ${seed}`;
      // Decision 867: every sentence printed, overall and area lines, never "took off 0" or "added 0", and each passes
      // the number check on the figures the comparison registers.
      const said = [...attributionSentences(at), ...attributionAreaLines(at)];
      const scope = progressScope({ ...p, attribution: at });
      for (const s of said) {
        printed++;
        assert.ok(!s.text.includes("took off 0") && !s.text.includes("added 0"), `${what}: ${s.text}`);
        assert.deepEqual(checkNumbers(s.text, scope).unmatched, [], `${what}: ${s.text}`);
      }
      const overall = attributionSentences(at);
      if (overall.length > 1 && / new issues? did not move the score by a whole point\.$/.test(overall[1]!.text)) zeroAfter++;
      // One pair in 50 through buildReport too, each sentence checked on the progress section's own scope.
      if (seed % 50 === 0) {
        const r = pair(then, now);
        const reported = [...attributionSentences(r.progress!.attribution), ...attributionAreaLines(r.progress!.attribution)];
        // The report's comparison can list a rule apart from compareWithBaseline's here, so its own sentences are checked.
        const { scope: real } = rawProgress(r);
        for (const s of reported) {
          assert.ok(!s.text.includes("took off 0") && !s.text.includes("added 0"), `${what}: ${s.text} in the report`);
          assert.deepEqual(checkNumbers(s.text, real).unmatched, [], `${what}: ${s.text} on the section's scope`);
        }
        built++;
      }
      if (isParts(at.overall)) {
        overallGiven++;
        const o = at.overall;
        assert.equal(o.before + o.fixedPts + o.newPts + o.restPts, o.after, what);
        assert.deepEqual([o.before, o.after], [p.score.before, p.score.after], what);
        assert.ok(o.fixedPts >= 0 && o.newPts <= 0, what);
        if (o.before !== o.after) moved++;
      }
      for (const x of at.areas) {
        total++;
        if (!isParts(x)) {
          const pairOf = p.areas.find((y) => y.domain === x.domain)!;
          if (x.withheld === "not_scored_then") assert.equal(pairOf.before, null, what);
          if (x.withheld === "not_scored_now") assert.equal(pairOf.after, null, what);
          continue;
        }
        given++;
        assert.equal(x.before + x.fixedPts + x.newPts + x.restPts, x.after, `${what} ${x.domain}`);
        assert.ok(x.fixedPts >= 0 && x.newPts <= 0, `${what} ${x.domain}`);
        // Every id is the comparison's own: no id is made up.
        const fixedIds = new Set(p.fixed.flatMap((c) => c.findingIds));
        const newIds = new Set(p.added.flatMap((c) => c.findingIds));
        assert.ok(x.fixedFindingIds.every((id) => fixedIds.has(id)) && x.newFindingIds.every((id) => newIds.has(id)), `${what} ${x.domain}`);
        // The rule set is the same in both runs, so nothing here may be withheld for a change of scoring.
      }
      assert.ok(!at.areas.some((x) => !isParts(x) && x.withheld === "scoring_changed"), what);
    }
    assert.ok(given > total / 2, `${given} of ${total} areas given`);
    assert.ok(overallGiven > 200 && moved > 100, `${overallGiven} overall given, ${moved} moved`);
    // The zero form after a first sentence is reached, so the sweep tests what 867 changed.
    assert.ok(zeroAfter > 0 && printed > 5000 && built === 100, `${zeroAfter} zero forms after a first sentence, ${printed} sentences, ${built} built`);
    console.log(`867 sweep: 5000 pairs, ${printed} sentences printed, ${zeroAfter} with the zero form after a first sentence, ${built} through buildReport`);
  });
});

// ─── One planted pair per template ──────────────────────────────────────────

const FIX_HIGH = "aut.legacy-workflow-rules";
const PASS_ACTIVITY = "act.won-vs-lost-activity";
const T2_TAIL = "not from fixes or new issues: they come from checks we changed, checks measured for the first time or not measured this time, and open issues that read differently.";

describe("each approved sentence, word for word, from a planted pair (DECISIONS.md 865)", () => {
  test("T1, with new issues, and T6 for each area that moved", () => {
    const r = pair(recorded, apply(recorded, fix(FIX_HIGH), fix("aut.legacy-process-builder"), raise(PASS_ACTIVITY, "high")));
    assertSums(r, "T1");
    const o = parts(attributionOfReport(r).overall);
    assert.ok(o.after >= o.before && o.fixedPts > 0 && o.newPts < 0 && o.restPts === 0, JSON.stringify(o));
    const auto = parts(areaOf(attributionOfReport(r), "automation"));
    const act = parts(areaOf(attributionOfReport(r), "activity"));
    assertPrinted(
      r,
      `Your score went from ${o.before} to ${o.after}. The 2 issues you fixed added ${o.fixedPts === 1 ? "1 point" : `${o.fixedPts} points`}, and 1 new issue took off ${-o.newPts}.`,
      [`Automation ${auto.before} to ${auto.after}: fixes +${auto.fixedPts}, new issues 0, other changes 0.`, `Activity ${act.before} to ${act.after}: fixes 0, new issues −${-act.newPts}, other changes 0.`],
      "T1",
    );
  });

  test("T1 with no new issues drops its clause on them; 1 issue and 1 point are singular", () => {
    const r = pair(recorded, apply(recorded, fix("act.unlinked-tasks")));
    const o = parts(attributionOfReport(r).overall);
    const a = parts(areaOf(attributionOfReport(r), "activity"));
    assert.equal(a.fixedPts, 2);
    assert.equal(o.fixedPts, 0, "a low issue in one area moves the overall by no whole point");
    // So the overall says T4, and the area its T6 line.
    assertPrinted(r, "The 1 issue you fixed did not move the score by a whole point.", [`Activity 72 to 74: fixes +2, new issues 0, other changes 0.`], "T1 singular");
    const big = pair(recorded, apply(recorded, fix("sec.modify-all-data")));
    const ob = parts(attributionOfReport(big).overall);
    assert.equal(ob.newRules, 0);
    assert.equal(attributionNote(big.progress!.attribution), `Your score went from ${ob.before} to ${ob.after}. The 1 issue you fixed added ${ob.fixedPts === 1 ? "1 point" : `${ob.fixedPts} points`}.`);
  });

  test("T2 after T1: an open issue that reads differently is in the rest, never in fixes", () => {
    const r = pair(recorded, apply(recorded, fix(FIX_HIGH), (f) => (["cur.coverage", "cur.stale-deals", "sec.modify-all-data"].includes(f.ruleId) ? { ...f, severity: "low" } : f)));
    assertSums(r, "T2");
    const o = parts(attributionOfReport(r).overall);
    assert.ok(o.restPts > 0, JSON.stringify(o));
    const rest = `The other ${o.restPts === 1 ? "1 point up is" : `${o.restPts} points up are`} ${T2_TAIL}`;
    assert.equal(attributionNote(r.progress!.attribution), `Your score went from ${o.before} to ${o.after}. The 1 issue you fixed added ${o.fixedPts === 1 ? "1 point" : `${o.fixedPts} points`}. ${rest}`);
    assertPrinted(r, attributionNote(r.progress!.attribution), attributionAreaLines(r.progress!.attribution).map((l) => l.text), "T2");
  });

  test("T3: the score fell though issues were fixed (a critical issue now caps it), with T2 for the rest down", () => {
    const r = pair(recorded, apply(recorded, fix(FIX_HIGH), (f) => (f.ruleId === "cur.coverage" ? { ...f, severity: "critical" } : f)));
    assertSums(r, "T3");
    const a = attributionOfReport(r);
    const o = parts(a.overall);
    assert.equal(o.after, CRITICAL_CAP);
    assert.ok(a.cappedNow && o.fixedPts > 0 && o.restPts < 0, JSON.stringify(o));
    assertPrinted(
      r,
      `Your score fell from ${o.before} to ${CRITICAL_CAP}, although the 1 issue you fixed added ${o.fixedPts === 1 ? "1 point" : `${o.fixedPts} points`}. The other ${-o.restPts} points down are ${T2_TAIL}`,
      attributionAreaLines(a).map((l) => l.text),
      "T3",
    );
  });

  test("T4: an info-severity fix moves nothing (0 points); held at 49 while a critical issue is open", () => {
    const info: Edit = (f) => (f.ruleId === "act.unlinked-tasks" ? { ...f, severity: "info" } : f);
    const r = pair(apply(recorded, info), apply(recorded, info, fix("act.unlinked-tasks")));
    const a = attributionOfReport(r);
    assert.deepEqual([parts(areaOf(a, "activity")).fixedPts, parts(a.overall).fixedPts], [0, 0]);
    assertPrinted(r, "The 1 issue you fixed did not move the score by a whole point.", [], "T4");
    // Still capped: a critical issue open in both runs, two issues fixed: the cap holds the score at 49 inside the walk.
    const critical: Edit = (f) => (f.ruleId === "sec.modify-all-data" ? { ...f, severity: "critical" } : f);
    const capped = pair(apply(recorded, critical), apply(recorded, critical, fix(FIX_HIGH), fix("aut.legacy-process-builder")));
    const c = attributionOfReport(capped);
    assert.deepEqual(parts(c.overall), { before: 49, after: 49, fixedPts: 0, newPts: 0, restPts: 0, fixedRules: 2, newRules: 0 });
    assert.ok(c.cappedNow && parts(areaOf(c, "automation")).fixedPts > 0);
    assertPrinted(capped, "The 2 issues you fixed did not move the score by a whole point. It is held at 49 while a critical issue is open.", attributionAreaLines(c).map((l) => l.text), "T4 capped");
  });

  test("T5: nothing fixed and nothing new, the score moved all the same", () => {
    const r = pair(recorded, apply(recorded, (f) => (["cur.coverage", "cur.stale-deals", "sec.modify-all-data"].includes(f.ruleId) ? { ...f, severity: "low" } : f)));
    const o = parts(attributionOfReport(r).overall);
    assert.ok(o.before !== o.after && o.fixedRules === 0 && o.newRules === 0, JSON.stringify(o));
    assertPrinted(r, `None of the change from ${o.before} to ${o.after} comes from issues fixed or new issues.`, attributionAreaLines(attributionOfReport(r)).map((l) => l.text), "T5");
    assert.ok(attributionAreaLines(attributionOfReport(r)).every((l) => l.text.includes("fixes 0, new issues 0, other changes")));
  });

  test("the withheld sentence: a stored earlier score today's scorer doesn't give", () => {
    const earlier = earlierOf(recorded);
    const stale = { ...earlier, scores: earlier.scores!.map((s): Score => (s.domain === "automation" && s.status === "measured" ? { ...s, score: s.score + 3 } : s)) };
    const r = pair(stale, apply(recorded, fix(FIX_HIGH)));
    const a = attributionOfReport(r);
    assert.deepEqual(areaOf(a, "automation"), { domain: "automation", withheld: "scoring_changed" });
    assert.deepEqual(a.overall, { withheld: "scoring_changed" });
    assertPrinted(r, ATTRIBUTION_WITHHELD_SENTENCE, attributionAreaLines(a).map((l) => l.text), "withheld");
    assert.ok(!attributionAreaLines(a).some((l) => l.text.startsWith("Automation")));
  });
});

// ─── The design's B5 edges ──────────────────────────────────────────────────

describe("the design's edges (DECISIONS.md 865)", () => {
  test("an area unscored then, and an area unscored now: withheld with their kinds, no line, the rest given", () => {
    const then = apply(recorded, unmeasured((f) => f.domain === "revenue_opportunities"));
    const now = apply(recorded, unmeasured((f) => f.domain === "lead_funnel"), fix(FIX_HIGH));
    const r = pair(then, now);
    const a = attributionOfReport(r);
    assert.deepEqual(areaOf(a, "revenue_opportunities"), { domain: "revenue_opportunities", withheld: "not_scored_then" });
    assert.deepEqual(areaOf(a, "lead_funnel"), { domain: "lead_funnel", withheld: "not_scored_now" });
    assertSums(r, "unscored");
    assert.ok(isParts(a.overall));
    assert.ok(!attributionAreaLines(a).some((l) => /Lead funnel|Revenue/.test(l.text)));
  });

  test("differing rule set versions: the parts stand while the stored scores reproduce, and are withheld when they don't", () => {
    const earlier = { ...earlierOf(recorded), run: { ...earlierOf(recorded).run, ruleSetVersion: "2026.10-m1" } };
    const r = pair(earlier, apply(recorded, fix(FIX_HIGH)));
    assert.ok(r.progress!.checksChanged, "the checks-changed sentence prints beside it");
    assert.ok(isParts(attributionOfReport(r).overall));
    assertSums(r, "versions differ");
    const stale = { ...earlier, scores: earlier.scores!.map((s): Score => (s.domain === "security" && s.status === "measured" ? { ...s, score: s.score - 1 } : s)) };
    const w = attributionOfReport(pair(stale, apply(recorded, fix(FIX_HIGH))));
    assert.deepEqual([areaOf(w, "security"), w.overall], [{ domain: "security", withheld: "scoring_changed" }, { withheld: "scoring_changed" }]);
  });

  test("a loosened pass (ruleChanged) lands in the rest, never in fixes", () => {
    const usage = (version: number, status: "issue" | "passed"): Edit => (f) => (f.ruleId === "int.api-usage" ? { ...f, ruleVersion: version, status, notMeasurableReason: null, facts: { DailyApiRequestsShare: 1, DailyApiRequestsUsed: 1000, DailyApiRequestsMax: 100_000, DailyAsyncApexExecutionsShare: 88 }, ...(status === "issue" ? { severity: "medium" as const } : {}) } : f);
    const r = pair(apply(recorded, usage(2, "issue")), apply(recorded, usage(3, "passed")));
    assert.ok(r.progress!.ruleChanged?.some((c) => c.ruleId === "int.api-usage"), "the comparison reads it as changed");
    assert.ok(!r.progress!.fixed.some((c) => c.ruleId === "int.api-usage"));
    const i = parts(areaOf(attributionOfReport(r), "integrations"));
    assert.ok(i.fixedPts === 0 && i.fixedRules === 0 && i.restPts > 0, JSON.stringify(i));
  });

  test("stricter, newly measured and not run now all land in the rest", () => {
    // Newly measured (809): every earlier reading not measurable, an issue now.
    const nm = pair(apply(recorded, unmeasured((f) => f.ruleId === "cur.coverage")), recorded);
    assert.ok(nm.progress!.newlyMeasured?.some((c) => c.ruleId === "cur.coverage"));
    const c = parts(areaOf(attributionOfReport(nm), "current_pipeline"));
    assert.ok(c.newPts === 0 && c.newRules === 0 && c.restPts < 0, JSON.stringify(c));
    // Not run now (779): the rule has no finding this time.
    const nr = pair(recorded, recorded.filter((f) => f.ruleId !== "cur.stale-deals"));
    assert.ok(nr.progress!.notRunNow?.some((x) => x.ruleId === "cur.stale-deals"));
    const n = parts(areaOf(attributionOfReport(nr), "current_pipeline"));
    assert.ok(n.fixedPts === 0 && n.restPts > 0, JSON.stringify(n));
    assertSums(nr, "not run now");
    // Stricter (754): no tightening is declared, so the comparison is the real one with the new issue moved to `stricter`, as 754 lists it.
    const now = apply(recorded, raise(PASS_ACTIVITY));
    const [a, b] = [side("hc-then", recorded), side("hc-now", now)];
    const p = compareWithBaseline(a, b);
    const moved: Progress = { ...p, added: p.added.filter((x) => x.ruleId !== PASS_ACTIVITY), stricter: p.added.filter((x) => x.ruleId === PASS_ACTIVITY) };
    const s = parts(attributionOf(moved, { findings: recorded, scores: a.scores }, { findings: now, overall: b.overall }).areas.find((x) => x.domain === "activity")!);
    assert.ok(s.newPts === 0 && s.newRules === 0 && s.restPts < 0, JSON.stringify(s));
  });

  test("the last critical issue fixed lifts the cap inside the fixes' points", () => {
    const critical: Edit = (f) => (f.ruleId === "sec.modify-all-data" ? { ...f, severity: "critical" } : f);
    const r = pair(apply(recorded, critical), apply(recorded, critical, fix("sec.modify-all-data")));
    const a = attributionOfReport(r);
    const o = parts(a.overall);
    assert.equal(o.before, CRITICAL_CAP);
    assert.ok(!a.cappedNow && o.fixedPts === o.after - CRITICAL_CAP && o.fixedPts > 10, JSON.stringify(o));
    assertPrinted(r, `Your score went from 49 to ${o.after}. The 1 issue you fixed added ${o.fixedPts} points.`, attributionAreaLines(a).map((l) => l.text), "cap lifted");
  });

  test("a fix and a new issue under the same rule: the rule is still open, and its change is in the rest", () => {
    const rule = "cfg.unused-custom-fields";
    const ids = recorded.filter((f) => f.ruleId === rule).map((f) => f.id);
    const then = recorded.map((f): Finding => (f.ruleId !== rule ? f : f.id === ids[0] ? { ...f, status: "issue", severity: "low" } : { ...f, status: "passed" }));
    const now = recorded.map((f): Finding => (f.ruleId !== rule ? f : f.id === ids[1] ? { ...f, status: "issue", severity: "high", confidence: "high" } : { ...f, status: "passed" }));
    const r = pair(then, now);
    assert.ok(r.progress!.remaining.some((c) => c.ruleId === rule) && !r.progress!.fixed.some((c) => c.ruleId === rule) && !r.progress!.added.some((c) => c.ruleId === rule));
    const c = parts(areaOf(attributionOfReport(r), "configuration"));
    assert.deepEqual([c.fixedPts, c.newPts], [0, 0]);
    assert.ok(c.restPts < 0, JSON.stringify(c));
  });

  test("an override present: the split is the same with it and without it", () => {
    const sized = recorded.find((f) => f.ruleId === "dq.open-opps-past-close" && f.status === "issue")!;
    const row: NumberOverride = { id: "ov-0001", runId: EARLIER_ID, target: { type: "finding", id: sized.id, field: "value.amount" }, previousValue: sized.value.kind === "not_sized" ? 0 : sized.value.amount, newValue: 1234, reason: "Checked with the customer.", overriddenBy: "Synthetic Reviewer", overriddenAt: "2026-07-02T12:00:00.000Z" };
    const now = apply(recorded, fix(FIX_HIGH), raise(PASS_ACTIVITY));
    const without = pair(earlierOf(recorded), now);
    const withIt = pair(earlierOf(recorded, { overrides: [row] }), now, { overrides: [{ ...row, runId: `${run.id}-recheck` }] });
    assert.ok(withIt.refused.length === 0 && withIt.input.overrides?.length === 1);
    assert.deepEqual(attributionOfReport(withIt), attributionOfReport(without));
  });

  test("unexpected_sign: a rule listed as fixed that reads worse now is withheld, never said to have added", () => {
    const now = apply(recorded, (f) => (f.ruleId === "act.unlinked-tasks" ? { ...f, severity: "critical", confidence: "high" } : f));
    const [a, b] = [side("hc-then", recorded), side("hc-now", now)];
    const p = compareWithBaseline(a, b);
    const wrong: Progress = { ...p, fixed: [{ ruleId: "act.unlinked-tasks", title: "x", findingIds: recorded.filter((f) => f.ruleId === "act.unlinked-tasks").map((f) => f.id) }] };
    const at = attributionOf(wrong, { findings: recorded, scores: a.scores }, { findings: now, overall: b.overall });
    assert.deepEqual(at.areas.find((x) => x.domain === "activity"), { domain: "activity", withheld: "unexpected_sign" });
    assert.deepEqual(at.overall, { withheld: "unexpected_sign" });
    assert.deepEqual(attributionSentences(at), [], "nothing said");
  });

  test("rule_moved_area: a replaced rule in another area now withholds both areas and the overall", () => {
    const now = apply(recorded, fix(FIX_HIGH), (f) => (f.ruleId === FIX_HIGH ? { ...f, domain: "configuration" } : f));
    const at = attributionOfReport(pair(recorded, now));
    assert.deepEqual([areaOf(at, "automation"), areaOf(at, "configuration"), at.overall], [{ domain: "automation", withheld: "rule_moved_area" }, { domain: "configuration", withheld: "rule_moved_area" }, { withheld: "rule_moved_area" }]);
  });

  test("fixed ids are ordered by the weight removed, largest first", () => {
    const r = pair(recorded, apply(recorded, fix("aut.flows-without-fault-paths"), fix(FIX_HIGH)));
    const auto = parts(areaOf(attributionOfReport(r), "automation")) as AttributionParts & { fixedFindingIds: string[] };
    const id = (ruleId: string) => recorded.find((f) => f.ruleId === ruleId && f.status === "issue")!.id;
    assert.deepEqual(auto.fixedFindingIds, [id(FIX_HIGH), id("aut.flows-without-fault-paths")]);
  });
});

// ─── The number check, each template's figures made wrong in turn ────────────

/** Whole numbers nothing in the scope backs as a plain count or as points. */
const freeOf = (scope: FigureSet): number[] => Array.from({ length: 9000 }, (_, i) => i + 1001).filter((n) => !checkNumbers(String(n), scope).passed && !checkNumbers(`${n} points`, scope).passed && !checkNumbers(`-${n}`, scope).passed).slice(0, 3);

/** The sentence passes; each of its figures made wrong in turn, with the same sign, is refused. */
function assertEachFigureChecked(r: BuiltReport, sentence: string, what: string): number {
  const { scope } = rawProgress(r);
  assert.deepEqual(checkNumbers(sentence, scope).unmatched, [], `${what}: passes when right`);
  const [wrong] = freeOf(scope) as [number];
  const runs = [...sentence.matchAll(/\d+/g)];
  for (const m of runs) {
    const bad = `${sentence.slice(0, m.index)}${wrong}${sentence.slice(m.index + m[0].length)}`;
    assert.equal(checkNumbers(bad, scope).passed, false, `${what}: ${m[0]} made ${wrong} at ${m.index} passed`);
  }
  return runs.length;
}

describe("each template with each of its figures made wrong in turn is refused (DECISIONS.md 865)", () => {
  const t1 = pair(recorded, apply(recorded, fix(FIX_HIGH), fix("aut.legacy-process-builder"), raise(PASS_ACTIVITY, "high")));
  const t2 = pair(recorded, apply(recorded, fix(FIX_HIGH), (f) => (["cur.coverage", "cur.stale-deals", "sec.modify-all-data"].includes(f.ruleId) ? { ...f, severity: "low" } : f)));
  const t3 = pair(recorded, apply(recorded, fix(FIX_HIGH), (f) => (f.ruleId === "cur.coverage" ? { ...f, severity: "critical" } : f)));
  const critical: Edit = (f) => (f.ruleId === "sec.modify-all-data" ? { ...f, severity: "critical" } : f);
  const t4 = pair(apply(recorded, critical), apply(recorded, critical, fix(FIX_HIGH), fix("aut.legacy-process-builder")));
  const t5 = pair(recorded, apply(recorded, (f) => (["cur.coverage", "cur.stale-deals", "sec.modify-all-data"].includes(f.ruleId) ? { ...f, severity: "low" } : f)));
  const counts: Record<string, number> = {};

  for (const [name, r, index] of [["T1", t1, 0], ["T2", t2, 1], ["T3", t3, 0], ["T3's T2", t3, 1], ["T4 capped", t4, 0], ["T5", t5, 0]] as const) {
    test(`${name}: passes when right, refused with any figure wrong`, () => {
      const said = attributionSentences(r.progress!.attribution);
      assert.ok(said[index], `${name} is said`);
      counts[name] = assertEachFigureChecked(r, said[index]!.text, name);
    });
  }
  test("T6: every part of every line, its sign kept", () => {
    for (const r of [t1, t2, t3, t5]) for (const l of attributionAreaLines(r.progress!.attribution)) assertEachFigureChecked(r, l.text, l.text);
  });
  test("T6: a part's sign flipped is refused where the other sign is no figure of the page", () => {
    const { scope } = rawProgress(t1);
    const line = attributionAreaLines(t1.progress!.attribution).find((l) => l.text.startsWith("Activity"))!.text;
    const flipped = line.replace("new issues −", "new issues +");
    assert.notEqual(flipped, line);
    // The plain value is the area's own move, which the page already prints; written with a minus it is a different figure.
    const minus = line.replace(/fixes 0/, "fixes −1");
    assert.equal(checkNumbers(minus, scope).passed, false, "a fix written as a loss");
  });
  test("the points are registered as points: without them T1's \"added N points\" is refused", () => {
    const { scope } = rawProgress(t1);
    const sentence = attributionSentences(t1.progress!.attribution)[0]!.text;
    const withoutPoints = { ...scope, figures: scope.figures.filter((f) => !(f.source === PROGRESS && f.kind === "points")) };
    assert.equal(checkNumbers(sentence, withoutPoints).passed, false);
    assert.deepEqual(progressPoints(t1.progress!), [parts(attributionOfReport(t1).overall).fixedPts]);
  });
});

// ─── The three cases the approved sentences did not cover (DECISIONS.md 866) ──

describe("new issues and no fixes, T4 with new issues, and a score that stayed (DECISIONS.md 866)", () => {
  const NEW_THREE = ["fct.forecasting-in-use", "tech.apex-code-size", PASS_ACTIVITY];
  const lower: Edit = (f) => (["cur.coverage", "cur.stale-deals", "sec.modify-all-data"].includes(f.ruleId) ? { ...f, severity: "low" } : f);
  const info: Edit = (f) => (f.ruleId === "act.unlinked-tasks" ? { ...f, severity: "info" } : f);
  const issueRules = [...new Set(recorded.filter((f) => f.status === "issue").map((f) => f.ruleId))];
  const passedRule = recorded.find((f) => f.status === "passed" && !issueRules.includes(f.ruleId))!.ruleId;
  const c1 = pair(recorded, apply(recorded, ...NEW_THREE.map((rule) => raise(rule, "high"))));
  const c1Rest = pair(recorded, apply(recorded, raise(NEW_THREE[0]!, "high"), raise(NEW_THREE[1]!, "high"), lower));
  const c1Zero = pair(recorded, apply(recorded, raise(PASS_ACTIVITY, "high")));
  const c2 = pair(apply(recorded, info), apply(recorded, info, fix("act.unlinked-tasks"), raise(NEW_THREE[0]!, "high"), raise(NEW_THREE[1]!, "high")));
  const c3 = pair(recorded, apply(recorded, fix(issueRules[0]!), fix(issueRules[1]!), raise(passedRule)));
  const lines = (r: BuiltReport) => attributionAreaLines(r.progress!.attribution).map((l) => l.text);

  test("case 1: new issues and no fixes say what they took off", () => {
    assertSums(c1, "case 1");
    assert.deepEqual(parts(attributionOfReport(c1).overall), { before: 66, after: 64, fixedPts: 0, newPts: -2, restPts: 0, fixedRules: 0, newRules: 3 });
    assertPrinted(c1, "Your score went from 66 to 64. 3 new issues took off 2 points.", lines(c1), "case 1");
  });
  test("case 1 with T2 after it: the rest is said as elsewhere", () => {
    assertSums(c1Rest, "case 1 rest");
    assert.deepEqual(parts(attributionOfReport(c1Rest).overall), { before: 66, after: 67, fixedPts: 0, newPts: -1, restPts: 2, fixedRules: 0, newRules: 2 });
    assertPrinted(c1Rest, `Your score went from 66 to 67. 2 new issues took off 1 point. The other 2 points up are ${T2_TAIL}`, lines(c1Rest), "case 1 rest");
  });
  test("case 1 at 0 points: the new issue did not move the score by a whole point", () => {
    assert.deepEqual(parts(attributionOfReport(c1Zero).overall), { before: 66, after: 66, fixedPts: 0, newPts: 0, restPts: 0, fixedRules: 0, newRules: 1 });
    assertPrinted(c1Zero, "The 1 new issue did not move the score by a whole point.", lines(c1Zero), "case 1 zero");
  });
  test("case 2: T4, then what the new issues took off", () => {
    assertSums(c2, "case 2");
    assert.deepEqual(parts(attributionOfReport(c2).overall), { before: 66, after: 65, fixedPts: 0, newPts: -1, restPts: 0, fixedRules: 1, newRules: 2 });
    assertPrinted(c2, "The 1 issue you fixed did not move the score by a whole point. 2 new issues took off 1 point.", lines(c2), "case 2");
  });
  test("case 3: a score that did not move stayed at its figure", () => {
    assertPrinted(c3, "Your score stayed at 66. The 2 issues you fixed added 1 point, and 1 new issue took off 1.", lines(c3), "case 3");
    assert.ok(!notesOf(slide(c3)).some((n) => n.includes("went from 66 to 66")));
  });

  for (const [name, r, index] of [["case 1", c1, 0], ["case 1's T2", c1Rest, 1], ["case 1 at 0 points", c1Zero, 0], ["case 2's T4", c2, 0], ["case 2", c2, 1], ["case 3", c3, 0]] as const) {
    test(`${name}: passes when right, refused with any figure wrong`, () => {
      const said = attributionSentences(r.progress!.attribution);
      assert.ok(said[index], `${name} is said`);
      assert.ok(assertEachFigureChecked(r, said[index]!.text, name) > 0);
    });
  }
  test("\"took off N points\" is registered as points: without them cases 1 and 2 are refused", () => {
    for (const [r, index] of [[c1, 0], [c2, 1]] as const) {
      const { scope } = rawProgress(r);
      const sentence = attributionSentences(r.progress!.attribution)[index]!.text;
      const withoutPoints = { ...scope, figures: scope.figures.filter((f) => !(f.source === PROGRESS && f.kind === "points")) };
      assert.equal(checkNumbers(sentence, scope).passed, true, sentence);
      assert.equal(checkNumbers(sentence, withoutPoints).passed, false, sentence);
    }
    assert.deepEqual(progressPoints(c1.progress!), [2]);
  });
});

// ─── New issues that cost no whole point (DECISIONS.md 867) ──────────────────

describe("new issues that cost no whole point: the zero form after T1, T3, T4 and \"stayed at\", never \"took off 0\" (DECISIONS.md 867)", () => {
  const critical: Edit = (f) => (f.ruleId === "cur.coverage" ? { ...f, severity: "critical" } : f);
  const info: Edit = (f) => (f.ruleId === "act.unlinked-tasks" ? { ...f, severity: "info" } : f);
  const t1 = pair(recorded, apply(recorded, fix(FIX_HIGH), raise(PASS_ACTIVITY, "low")));
  const t3 = pair(recorded, apply(recorded, fix(FIX_HIGH), critical, raise(PASS_ACTIVITY, "low")));
  const t4 = pair(apply(recorded, info), apply(recorded, info, fix("act.unlinked-tasks"), raise(PASS_ACTIVITY, "high")));
  // An open issue read as high now takes off the point the fix added: the score stays.
  const stayed = pair(recorded, apply(recorded, fix(FIX_HIGH), (f) => (f.ruleId === "sec.unused-access" ? { ...f, severity: "high" } : f), raise(PASS_ACTIVITY, "low")));
  const lines = (r: BuiltReport) => attributionAreaLines(r.progress!.attribution).map((l) => l.text);
  const ZERO = "The 1 new issue did not move the score by a whole point.";

  test("T1: the fix's points, then the zero form", () => {
    assertSums(t1, "T1 zero");
    assert.deepEqual(parts(attributionOfReport(t1).overall), { before: 66, after: 67, fixedPts: 1, newPts: 0, restPts: 0, fixedRules: 1, newRules: 1 });
    assertPrinted(t1, `Your score went from 66 to 67. The 1 issue you fixed added 1 point. ${ZERO}`, lines(t1), "T1 zero");
  });
  test("T3: the fall, the fix's points, the zero form, then T2", () => {
    assertSums(t3, "T3 zero");
    const o = parts(attributionOfReport(t3).overall);
    assert.deepEqual(o, { before: 66, after: CRITICAL_CAP, fixedPts: 1, newPts: 0, restPts: CRITICAL_CAP - 67, fixedRules: 1, newRules: 1 });
    assertPrinted(t3, `Your score fell from 66 to ${CRITICAL_CAP}, although the 1 issue you fixed added 1 point. ${ZERO} The other ${67 - CRITICAL_CAP} points down are ${T2_TAIL}`, lines(t3), "T3 zero");
  });
  test("T4: no whole point from the fix, then the zero form", () => {
    assertSums(t4, "T4 zero");
    assert.deepEqual(parts(attributionOfReport(t4).overall), { before: 66, after: 66, fixedPts: 0, newPts: 0, restPts: 0, fixedRules: 1, newRules: 1 });
    assertPrinted(t4, `The 1 issue you fixed did not move the score by a whole point. ${ZERO}`, lines(t4), "T4 zero");
  });
  test("stayed at: the fix's points, the zero form, then T2 for the point down", () => {
    assertSums(stayed, "stayed zero");
    assert.deepEqual(parts(attributionOfReport(stayed).overall), { before: 66, after: 66, fixedPts: 1, newPts: 0, restPts: -1, fixedRules: 1, newRules: 1 });
    assertPrinted(stayed, `Your score stayed at 66. The 1 issue you fixed added 1 point. ${ZERO} The other 1 point down is ${T2_TAIL}`, lines(stayed), "stayed zero");
  });
  for (const [name, r] of [["T1", t1], ["T3", t3], ["T4", t4], ["stayed at", stayed]] as const) {
    test(`${name}: no "took off 0" or "added 0"; each sentence passes when right and is refused with any figure wrong`, () => {
      const said = attributionSentences(r.progress!.attribution);
      assert.equal(said[1]!.text, ZERO, name);
      assert.deepEqual(said[1]!.numbers, [1], name);
      for (const s of [...said, ...attributionAreaLines(r.progress!.attribution)]) assert.ok(!s.text.includes("took off 0") && !s.text.includes("added 0"), s.text);
      for (const s of said) assertEachFigureChecked(r, s.text, `${name}: ${s.text}`);
    });
  }
});

// ─── Before this, and with no baseline ──────────────────────────────────────

describe("a comparison made before this reads as before; a run with no baseline has nothing (DECISIONS.md 865)", () => {
  const r = pair(recorded, apply(recorded, fix(FIX_HIGH), raise(PASS_ACTIVITY)));
  const { attribution, ...before } = r.progress!;
  const old: Progress = before;

  test("without the block: no sentence, no line, no figure, no room taken", () => {
    assert.ok(attribution);
    assert.equal(attributionNote(old.attribution), null);
    assert.deepEqual(attributionAreaLines(old.attribution), []);
    assert.equal(progressNoteWeight(r.progress!), progressNoteWeight(old) + ATTRIBUTION_WEIGHT);
    assert.deepEqual(progressPoints(old), []);
    // Its figures are added after the others; the slide's overflow counts move only by the room the note takes.
    const split = attributionFigures(attribution).numbers;
    assert.deepEqual(progressFigures(r.progress!).slice(-split.length), split);
    const html = slide({ ...r, progress: old });
    assert.ok(!html.includes("Your score went from") && !html.includes("you fixed"));
    const site = micrositePages({ ...r, progress: old }, pseudonyms).find((p) => p.slug === "progress")!.html;
    assert.ok(!site.includes("Your score went from") && !site.includes(": fixes "));
  });

  test("a first health check has no progress and so no block", () => {
    const first = buildReport(earlierOf(recorded));
    assert.equal(first.progress, null);
    assert.ok(!first.dataset.figures.some((f) => f.source === PROGRESS));
  });
});
