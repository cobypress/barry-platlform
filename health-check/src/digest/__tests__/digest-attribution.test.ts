import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, digestTextsAt, type CheckedDigest } from "../checked.ts";
import { buildDigest, digestAttribution } from "../build.ts";
import { buildReport, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { DigestAttribution, DIGEST_KEYS, RunDigest } from "../../schemas/digest.ts";
import type { Finding } from "../../schemas/index.ts";
import { scoreDomains } from "../../domains/scoring.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { unstorableAt } from "../../worker/inventory.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";

// The digest's attribution block (DECISIONS.md 865): what moved the score since the baseline, numbers and ids only.
// It is stored, passes the checked digest and the strict shadow, and holds no automatic run: every count, mask and
// hold is the same with it as without it.

const MADE_AT = "2026-12-03T09:00:00.000Z";
const automatic = loadWithStrict((await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() })).dir);
const consultant = loadWithStrict((await runFromRecording({ answers: loadAnswers() })).dir);
type Loaded = typeof automatic;

const fix = (findings: Finding[], ...rules: string[]): Finding[] => findings.map((f) => (rules.includes(f.ruleId) && f.status === "issue" ? { ...f, status: "passed", value: { kind: "not_sized", reason: "Passed." } } : f));
const raise = (findings: Finding[], ruleId: string): Finding[] => findings.map((f) => (f.ruleId === ruleId ? { ...f, status: "issue", severity: "high", confidence: "high", notMeasurableReason: null } : f));

/**
 * A re-check whose findings are the recorded run's own, so every sentence it serves is the rule's: the earlier run is
 * the one edited, with a check that passes now raised then (fixed since) and two issues open now passing then (new).
 */
function recheckOf(l: Loaded, product?: "pulse", gated?: true): ReportInput {
  const now = l.input;
  const issues = [...new Set(now.findings.filter((f) => f.status === "issue").map((f) => f.ruleId))];
  const passed = now.findings.find((f) => f.status === "passed" && !issues.includes(f.ruleId))!.ruleId;
  const then = raise(fix(now.findings, issues[0]!, issues[1]!), passed);
  const earlier: ReportInput = { ...now, run: { ...now.run, id: `${now.run.id}-earlier` }, findings: then, scores: scoreDomains(now.run.modules, then) };
  return { ...now, run: { ...now.run, baselineRunId: earlier.run.id, ...(product ? { product } : {}), ...(gated ? { gated } : {}) }, baseline: earlier };
}

const noBlock = (i: ReportInput): BuiltReport => {
  const r = buildReport(i);
  if (!r.progress) return r;
  const { attribution: _a, ...progress } = r.progress;
  return { ...r, progress };
};
const check = (input: ReportInput, l: Loaded, build?: (i: ReportInput) => BuiltReport): CheckedDigest => checkedDigest({ input, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT, ...(build ? { build } : {}), ...l.strict });
const keysOf = (value: unknown): string[] =>
  Array.isArray(value) ? value.flatMap(keysOf) : value && typeof value === "object" ? Object.entries(value).flatMap(([k, v]) => [k, ...(k === "alsoFor" ? [] : keysOf(v))]) : [];

describe("the attribution block in a digest (DECISIONS.md 865)", () => {
  for (const [what, l, input] of [
    ["automatic re-check", automatic, recheckOf(automatic)],
    ["gated pulse", automatic, recheckOf(automatic, "pulse", true)],
    ["consultant-led re-check", consultant, recheckOf(consultant)],
  ] as const) {
    test(`${what}: carried as the report has it, stored, checked and held exactly as without it`, () => {
      const c = check(input, l);
      const w = check(input, l, noBlock);
      const report = buildReport(input);
      assert.ok(c.digest?.attribution, "carried");
      assert.deepEqual([c.digest!.attribution!.overall].map((o) => ("withheld" in o ? o : [o.fixedRules, o.newRules])), [[1, 2]], "one fixed, two new");
      assert.deepEqual(c.digest!.attribution, report.progress!.attribution, "the report's own, numbers and ids");
      assert.ok(DigestAttribution.safeParse(c.digest!.attribution).success);
      // Stored: every key the schema's, as both stores refuse a digest with one that isn't.
      for (const k of keysOf(c.digest)) assert.ok(DIGEST_KEYS.has(k), `${k} isn't in DIGEST_KEYS`);
      assert.equal(unstorableAt(c.digest, [], DIGEST_KEYS), null);
      // No text in the block, so nothing for the marks or the number check.
      assert.deepEqual(digestTextsAt(c.digest).filter((t) => t.path.startsWith("attribution")), []);
      // Held, masked and counted exactly as without it; the rest of the digest byte for byte.
      const counts = (x: CheckedDigest) => ({ masks: x.masks, unmatched: x.unmatched, unmarked: x.unmarked, held: x.held, readinessWithheld: x.readinessWithheld, pathsWithheld: x.pathsWithheld, probabilityWithheld: x.probabilityWithheld });
      assert.deepEqual(counts(c), counts(w));
      const { attribution: _a, ...rest } = c.digest!;
      assert.equal(JSON.stringify(rest), JSON.stringify(w.digest));
      assert.equal(w.digest!.attribution, undefined);
      // The strict shadow worked out, and the same with it as without it.
      assert.ok(c.strictShadow?.ok, JSON.stringify(c.strictShadow));
      assert.deepEqual(c.strictShadow, w.strictShadow);
      if (what !== "consultant-led re-check") assert.equal(c.held, null, "an automatic run is released with it");
    });
  }

  test("a run with no baseline has no block, and its digest is as without it", () => {
    const c = check(automatic.input, automatic);
    assert.equal(c.digest!.attribution, undefined);
    assert.ok(!Object.hasOwn(c.digest!, "attribution"));
  });

  test("a block that doesn't parse is left out, never the digest", () => {
    const r = buildReport(recheckOf(consultant));
    const bad = { ...r, progress: { ...r.progress!, attribution: { ...r.progress!.attribution!, overall: { before: 10, after: 20, fixedPts: 1, newPts: 0, restPts: 0, fixedRules: 1, newRules: 0 } } } };
    assert.equal(digestAttribution(bad), null, "parts that don't sum");
    const d = buildDigest({ report: bad, pseudonyms: consultant.pseudonyms, inventory: null, madeAt: MADE_AT });
    assert.equal(d.attribution, undefined);
    assert.ok(RunDigest.safeParse(d).success);
  });

  test("the schema holds the sum, the signs and the kinds; a reader that doesn't know the key strips it", () => {
    const parts = { before: 66, after: 67, fixedPts: 3, newPts: -1, restPts: -1, fixedRules: 2, newRules: 1 };
    const ok = { baselineRunId: "hc-1", cappedNow: false, overall: parts, areas: [{ domain: "automation", ...parts, fixedFindingIds: ["a"], newFindingIds: [] }, { domain: "security", withheld: "scoring_changed" }] };
    assert.ok(DigestAttribution.safeParse(ok).success);
    for (const overall of [{ ...parts, restPts: 0 }, { ...parts, fixedPts: -1, restPts: 3 }, { ...parts, newPts: 1, restPts: -3 }, { withheld: "something_else" }, { ...parts, name: "x" }]) assert.equal(DigestAttribution.safeParse({ ...ok, overall }).success, false, JSON.stringify(overall));
    // Version 1 as before: a digest schema without the key reads one with it by dropping it.
    const without = RunDigest.omit({ attribution: true });
    const d = check(recheckOf(automatic), automatic).digest!;
    const read = without.parse(d) as Record<string, unknown>;
    assert.equal(read.attribution, undefined);
    assert.equal(d.version, 1);
  });
});
