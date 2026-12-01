import { test, describe, before } from "node:test";
import assert from "node:assert/strict";
import { cpSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { analyseExtracts, loadExtracts, runFromRecording, tempDir } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { issueUnder, passedUnder, STUCK_LIMITS_BEFORE_3, stuckBefore3, LOOSENED, TIGHTENED } from "../../engine/loosened.ts";
import { fixRuleOf, FIX_TABLE } from "../../fix/table.ts";
import { buildReport } from "../../narrative/sections.ts";
import { loadRun } from "../../render/render-run.ts";
import { currentPipelineModule } from "../current-pipeline/index.ts";
import { areaReasonFrom, COUNTED_WHEN_MEASURED_FROM, scoreDomain } from "../scoring.ts";
import type { Finding } from "../../schemas/index.ts";

// cur.stuck-in-stage version 3 no longer runs (DECISIONS.md 781), and version 2 runs no longer either: version 4 is the
// check. But a run made before keeps its findings, and 781 says a stored finding at version 2 or 3 still reads, scores
// and compares between runs as 777 to 779 say. These are those stories, told with stored findings (the rule's own
// tests, which ran version 3, went with it).

const RULE = "cur.stuck-in-stage";
let extracts: Map<string, unknown>;

before(async () => {
  extracts = loadExtracts((await runFromRecording()).dir);
});

describe("a stored version 3 finding scores, and gives its area's reason, as it did (decision 777)", () => {
  // The review's edge: three other current-pipeline checks not measurable too, so one more unmeasured check tips the area.
  const others = (): Finding[] =>
    analyseExtracts(extracts, { modules: [currentPipelineModule] })
      .findings.filter((x) => x.ruleId !== RULE)
      .map((x) => (["cur.stale-deals", "cur.close-date-pushes", "cur.missing-next-steps"].includes(x.ruleId) ? { ...x, status: "not_measurable" as const, notMeasurableReason: "x" } : x));
  const nm = (ruleVersion: number) => ({ id: "f-stuck", ruleId: RULE, domain: "current_pipeline", ruleVersion, status: "not_measurable", notMeasurableReason: "We can't tell, y.", facts: {} }) as unknown as Finding;
  const area = (fs: Finding[]) => {
    const a = scoreDomain("current_pipeline", fs);
    return [a.status, a.status === "measured" ? a.score : a.reason];
  };

  test("version 3 not measurable counts only when it measures; version 2 not measurable counts in the area's coverage", () => {
    assert.equal(COUNTED_WHEN_MEASURED_FROM[RULE], 3);
    assert.deepEqual(area([...others(), nm(3)]), area(others()), "version 3 not measurable scores the area as if the check weren't there");
    assert.equal(area(others())[0], "measured");
    assert.equal(area([...others(), nm(2)])[0], "not_measurable", "version 2 not measurable counts in the area's coverage, as before");
  });

  test("an unscored area's reason, as a digest or document of the stored run reads it again, leaves version 3's out", () => {
    // Every other check not measurable: the area is unscored, and its reason is made from its own checks' reasons (769).
    const all = others().map((x) => ({ ...x, status: "not_measurable" as const, notMeasurableReason: "x" }));
    const reason = String(area(all)[1]);
    assert.equal(area(all)[0], "not_measurable");
    assert.deepEqual(areaReasonFrom("current_pipeline", [...all, nm(3)], reason), areaReasonFrom("current_pipeline", all, reason));
    assert.ok(areaReasonFrom("current_pipeline", all, reason), "made from the area's own checks' reasons");
  });
});

describe("a stored version 3 finding's fix prompt is its own (decision 777)", () => {
  test("version 3 has its own words, version 2's hours; version 2 and 4, and no version, read the table's", () => {
    assert.equal(fixRuleOf(RULE, 2), FIX_TABLE[RULE]);
    assert.equal(fixRuleOf(RULE, 4), FIX_TABLE[RULE]);
    assert.equal(fixRuleOf(RULE, undefined), FIX_TABLE[RULE]);
    assert.notEqual(fixRuleOf(RULE, 3)!.prompt, FIX_TABLE[RULE]!.prompt);
    assert.deepEqual(fixRuleOf(RULE, 3)!.hours, FIX_TABLE[RULE]!.hours);
  });
});

describe("between runs: version 3 loosened and tightened version 2, as stored runs hold them (decisions 732, 754)", () => {
  test("the judges read version 2's own rounded shares: above 40% overall or 60% in a segment was raised", () => {
    assert.deepEqual(STUCK_LIMITS_BEFORE_3, { total: 40, segment: 60 });
    assert.equal(stuckBefore3({ wonLineRate: 40 }), "passed");
    assert.equal(stuckBefore3({ wonLineRate: 40.1 }), "raised");
    assert.equal(stuckBefore3({ wonLineRate: 30, wonLineWorstSegmentRate: 60 }), "passed");
    assert.equal(stuckBefore3({ wonLineRate: 30, wonLineWorstSegmentRate: 60.1 }), "raised");
    assert.equal(stuckBefore3({ rate: 90 }), "unknown", "no reading of the won line: version 2 couldn't have measured it");
    const [l] = LOOSENED[RULE]!;
    const [t] = TIGHTENED[RULE]!;
    assert.deepEqual([l!.version, l!.from, t!.version, t!.from], [3, [1, 2], 3, [1, 2]]);
    assert.equal(l!.raisedBefore!({ rate: 1 }, undefined), true, "unknown: still raised, never a fix");
    assert.equal(t!.passedBefore!({ rate: 99 }, undefined, 2), true, "unknown: never new");
    assert.deepEqual(passedUnder({ ruleId: RULE, ruleVersion: 3, status: "issue", facts: { wonLineRate: 22, wonLineWorstSegmentRate: 50 } }, undefined), [1, 2]);
    assert.deepEqual(passedUnder({ ruleId: RULE, ruleVersion: 3, status: "issue", facts: { wonLineRate: 84.3 } }, undefined), []);
    assert.equal(passedUnder({ ruleId: RULE, ruleVersion: 2, status: "issue", facts: { rate: 84.3 } }, undefined), undefined, "a version 2 issue reads as before");
    assert.equal(issueUnder({ ruleId: RULE, ruleVersion: 2, status: "passed", facts: { rate: 30 } }, undefined), undefined, "a version 2 pass reads as before");
  });

  let recorded: string;
  before(async () => {
    recorded = (await runFromRecording({ answers: loadAnswers() })).dir;
  });
  /** Two stored runs a month apart, copies of the synthetic run with the rule's findings set: which list the rule is in. */
  function story(earlier: (f: Finding) => Finding, now: (f: Finding) => Finding) {
    const parent = tempDir();
    const dir = join(parent, "hc-2026-11-09-recheck");
    const before = join(parent, "hc-2026-10-09-earlier");
    cpSync(recorded, dir, { recursive: true });
    cpSync(recorded, before, { recursive: true });
    const read = (d: string, file: string) => JSON.parse(readFileSync(join(d, file), "utf8"));
    const run = read(recorded, "run.json");
    writeFileSync(join(before, "run.json"), JSON.stringify({ ...run, id: "hc-2026-10-09-earlier", asOf: "2026-10-09T12:00:00.000Z", baselineRunId: null }));
    writeFileSync(join(dir, "run.json"), JSON.stringify({ ...run, baselineRunId: "hc-2026-10-09-earlier" }));
    const findings = read(recorded, "findings.json") as Finding[];
    writeFileSync(join(before, "findings.json"), JSON.stringify(findings.map((f) => (f.ruleId === RULE ? earlier(f) : f))));
    writeFileSync(join(dir, "findings.json"), JSON.stringify(findings.map((f) => (f.ruleId === RULE ? now(f) : f))));
    const progress = buildReport(loadRun(dir).input).progress!;
    const CATEGORIES = ["fixed", "remaining", "added", "unknown", "newlyMeasured", "ruleChanged", "stricter", "changedBack"] as const;
    return CATEGORIES.filter((k) => (progress[k] ?? []).some((c: { ruleId: string }) => c.ruleId === RULE));
  }
  // The recorded run's finding is version 4's pass, carrying version 2's reading (wonLineRate 84.3): set as each stored run had it.
  const at = (ruleVersion: number, status: "issue" | "passed", facts: Record<string, number> = {}) => (f: Finding): Finding => ({ ...f, ruleVersion, status, ...(status === "issue" ? { severity: "high" as const } : {}), facts: { ...f.facts, ...facts } });

  test("an issue under 2, then a pass under 3 that 2 would still have raised: apart, never fixed", () => {
    assert.deepEqual(story(at(2, "issue"), at(3, "passed", { wonLineRate: 57.3 })), ["ruleChanged"]);
  });
  test("an issue under 2, then a pass under 3 that 2 would have passed too: fixed", () => {
    assert.deepEqual(story(at(2, "issue"), at(3, "passed", { wonLineRate: 30, wonLineWorstSegmentRate: 50 })), ["fixed"]);
  });
  test("a pass under 2, then an issue under 3 that 2 would have passed: found by a stricter check, open and never new", () => {
    assert.deepEqual(story(at(2, "passed"), at(3, "issue", { wonLineRate: 30, wonLineWorstSegmentRate: 50 })), ["stricter"]);
  });
  test("a pass under 2, then an issue under 3 that 2 would have raised too: new", () => {
    assert.deepEqual(story(at(2, "passed"), at(3, "issue")), ["added"]);
  });
  test("an issue under 3, then a pass under 2 (a switch once turned off again): apart, never fixed", () => {
    assert.deepEqual(story(at(3, "issue"), at(2, "passed")), ["ruleChanged"]);
  });
  test("a pass under 3, then an issue under 2: open and never new, and never called stricter", () => {
    assert.deepEqual(story(at(3, "passed"), at(2, "issue")), ["changedBack"]);
  });
  test("an issue under 2, then an issue under 3: still open", () => {
    assert.deepEqual(story(at(2, "issue"), at(3, "issue")), ["remaining"]);
  });
  test("an issue under 2 or 3, then version 4 as the engine runs it now: the check changed, said once, never fixed", () => {
    for (const v of [2, 3]) assert.deepEqual(story(at(v, "issue"), (f) => f), ["ruleChanged"], `from ${v}`);
  });
});
