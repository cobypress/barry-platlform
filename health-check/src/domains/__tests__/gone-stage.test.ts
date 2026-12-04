import { describe, test, before } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadCalibration, loadRecording, ReplayTransport, syntheticProvider } from "../../testing/replay.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";
import { allFindings, allMetrics, type AnalysisOutput } from "../../engine/evaluate.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { writeCheckpoint } from "../../engine/checkpoint.ts";
import { NAMED_VALUES_FILE, NOT_FIGURES_FILE } from "../../engine/named.ts";
import { loadRun } from "../../render/render-run.ts";
import { checkedDigest, type CheckedDigest } from "../../digest/checked.ts";
import { scoreDomains } from "../scoring.ts";
import { historicPipelineModule } from "../historic-pipeline/index.ts";
import { GONE_SHARE } from "../historic-pipeline/cohort.ts";
import type { Calibration, Finding, Metric } from "../../schemas/index.ts";

// A stage that survives only in old deal history (DECISIONS.md 910): the org's
// stage settings don't hold it, no deal is in it now, and a few deals passed
// through it. Made here from the recorded synthetic org, the trap planted in a
// copy of its checkpoints, so no other test's figures move.

const GONE = "Legacy Qualification";
const OTHER_GONE = "Old Demo";
const RULES = ["pipe.skipped-stages", "pipe.going-backwards", "pipe.dead-end-stage", "pipe.path-insights", "pipe.probability-vs-reality"];
const PROCESS_RULES = RULES.slice(0, 3);
const METRICS = [
  "historic.stage_transitions", "historic.won_skipped_stage", "historic.went_backwards", "historic.path_to_won", "historic.path_to_lost", "historic.win_drivers",
  "historic.path_variants", "historic.stage_probability_vs_won", "historic.stage_conversion", "historic.pipeline_point_in_time_count", "historic.pipeline_point_in_time_value",
];
const PROCESS_METRICS = METRICS.slice(0, 6);
const leftOut = (n: number, stages = [GONE]): string =>
  `${n} deal${n === 1 ? " is" : "s are"} left out because ${n === 1 ? "it" : "they"} passed through ${stages.length === 1 ? "a stage" : "stages"} your org no longer has: ${list(stages)}.`;
const list = (stages: string[]): string => (stages.length === 1 ? stages[0]! : `${stages.slice(0, -1).join(", ")} and ${stages.at(-1)}`);

type Extracts = Map<string, any>;
type Opp = { Id: string; IsClosed: boolean; CloseDate: string; StageName: string };
type Row = { Id: string; OpportunityId: string; StageName: string; CreatedDate: string };

const opportunities = (ex: Extracts): { opportunities: { data: Opp[] }; history: { data: Row[] } } => ex.get("opportunities");
const rowsOf = (ex: Extracts, id: string): Row[] => opportunities(ex).history.data.filter((h) => h.OpportunityId === id).sort((a, b) => (a.CreatedDate < b.CreatedDate ? -1 : a.CreatedDate > b.CreatedDate ? 1 : 0));
let seq = 0;

/** Each deal passed through `stage`: a row in it beside its second, as a stage since deleted leaves in the history. */
function touched(ex: Extracts, ids: readonly string[], stage = GONE): Extracts {
  const out = clone(ex);
  for (const id of ids) {
    const second = rowsOf(out, id)[1]!;
    opportunities(out).history.data.push({ ...second, Id: `008${String(990_000 + seq++).padStart(12, "0")}`, StageName: stage });
  }
  return out;
}
/** The same org with these deals deleted, and their history with them. */
function deleted(ex: Extracts, ids: readonly string[]): Extracts {
  const out = clone(ex);
  const gone = new Set(ids);
  const o = opportunities(out);
  o.opportunities.data = o.opportunities.data.filter((d) => !gone.has(d.Id));
  o.history.data = o.history.data.filter((h) => !gone.has(h.OpportunityId));
  return out;
}
/**
 * Deals every analysis here counts: closed well inside the window, with three
 * or more rows of history starting in an open stage, and not the deal holding
 * the org's first history row.
 */
function candidates(ex: Extracts): string[] {
  const first = [...opportunities(ex).history.data].sort((a, b) => (a.CreatedDate < b.CreatedDate ? -1 : 1))[0]!.OpportunityId;
  return opportunities(ex)
    .opportunities.data.filter((d) => d.IsClosed && d.CloseDate >= "2025-06-01" && d.CloseDate <= "2026-09-30" && d.Id !== first && rowsOf(ex, d.Id).length >= 3)
    .map((d) => d.Id);
}

const everything = (a: AnalysisOutput): { findings: Finding[]; metrics: Metric[] } => ({ findings: allFindings(a), metrics: allMetrics(a) });
const rule = (a: AnalysisOutput, id: string): Finding => {
  const f = allFindings(a).filter((x) => x.ruleId === id);
  assert.equal(f.length, 1, id);
  return f[0]!;
};
const metric = (a: AnalysisOutput, id: string): Metric => allMetrics(a).find((m) => m.id === id)!;
/** What a figure is, apart from the words said around it. */
const figuresOf = (m: Metric) => (m.status === "measured" ? { status: m.status, value: m.value, n: m.n, segments: m.segments, series: m.series, stats: m.stats, exclusions: m.exclusions } : { status: m.status, reason: m.reason });
const occurrences = (text: string, part: string): number => text.split(part).length - 1;

let consultant: Extracts;
let automatic: Extracts;
let automaticDir: string;
let ordered: Calibration;

before(async () => {
  consultant = loadExtracts((await runFromRecording({ log: () => {} })).dir);
  const calibration = await automaticSyntheticCalibration();
  // The open stage the automatic calibration can't place put in order, as a customer would answer it, so the process checks run.
  ordered = { ...calibration, stages: [...calibration.stages.map((s) => (s.category === "open" && s.order !== undefined ? { ...s, order: s.order + (s.order >= 2 ? 1 : 0) } : s)), { name: "Qualified", category: "open", order: 2 }] };
  const made = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay(), log: () => {} });
  automaticDir = made.dir;
  automatic = loadExtracts(made.dir);
});

for (const route of ["consultant-led", "automatic"] as const) {
  describe(`two deals of many through a stage the org no longer has, ${route} (DECISIONS.md 910)`, () => {
    let gone: AnalysisOutput;
    let without: AnalysisOutput;
    let picked: string[];
    before(() => {
      const ex = route === "automatic" ? automatic : consultant;
      const calibration = route === "automatic" ? ordered : loadCalibration();
      picked = candidates(ex).slice(0, 2);
      gone = analyseExtracts(touched(ex, picked), { calibration, markPeriods: route === "automatic" });
      without = analyseExtracts(deleted(ex, picked), { calibration, markPeriods: route === "automatic" });
    });

    test("all five checks and their eleven metrics are measured, as on the org with those deals deleted", () => {
      for (const id of RULES) {
        const [f, was] = [rule(gone, id), rule(without, id)];
        assert.notEqual(f.status, "not_measurable", `${id}: ${f.notMeasurableReason}`);
        assert.equal(f.status, was.status, id);
        assert.deepEqual(f.facts, was.facts, id);
        // The same words, with the note after them; at no more than medium confidence, as any finding that leaves deals out.
        assert.equal(f.summary.replace(` ${leftOut(2)}`, ""), was.summary, id);
        assert.notEqual(f.confidence, "high", id);
      }
      for (const id of METRICS) {
        const [m, was] = [metric(gone, id), metric(without, id)];
        assert.equal(m.status, "measured", `${id}: ${m.status === "not_measurable" ? m.reason : ""}`);
        assert.deepEqual(figuresOf(m), figuresOf(was), id);
        assert.deepEqual(m.status === "measured" && m.assumptions.filter((x) => x !== leftOut(2)), was.status === "measured" && was.assumptions, id);
      }
    });

    test("each block says the sentence once, with the count and the stage's name", () => {
      for (const id of RULES) assert.equal(occurrences(rule(gone, id).summary, leftOut(2)), 1, id);
      for (const id of METRICS) {
        const m = metric(gone, id);
        assert.equal(m.status === "measured" && m.assumptions.filter((x) => x === leftOut(2)).length, 1, id);
      }
      // Nothing else says it: no check that doesn't read the history leaves anyone out.
      const others = [...allFindings(gone).filter((f) => !RULES.includes(f.ruleId)).map((f) => f.summary ?? ""), ...allMetrics(gone).filter((m) => !METRICS.includes(m.id)).flatMap((m) => (m.status === "measured" ? m.assumptions : []))];
      assert.deepEqual(others.filter((t) => t.includes("no longer has")), []);
    });

    test("the count is a named value of each block's owner", () => {
      const named = gone.named ?? {};
      for (const id of RULES) {
        const owner = Object.entries(named).find(([key]) => key === rule(gone, id).id)?.[1];
        assert.equal(owner?.goneLeftOut, 2, id);
      }
      for (const id of METRICS) assert.equal(named[id]?.goneLeftOut, 2, id);
    });
  });
}

describe("how many may be left out: at most 5% of the deals an analysis counts", () => {
  let base: Extracts;
  let m: number;
  let pool: string[];
  before(() => {
    // The process checks count the deals closed in the window that were open at some point; a few deleted so 5% is a whole number.
    const all = candidates(consultant);
    const first = analyseExtracts(consultant);
    const n = (metric(first, "historic.stage_transitions") as Extract<Metric, { status: "measured" }>).n;
    const k = n % (100 / GONE_SHARE);
    base = deleted(consultant, k === 0 ? [] : all.slice(-k));
    m = n - k;
    assert.equal((metric(analyseExtracts(base), "historic.stage_transitions") as Extract<Metric, { status: "measured" }>).n, m);
    pool = all.slice(0, m / 20 + 1);
    assert.equal(pool.length, m / 20 + 1);
  });

  test("exactly 5%: left out, and measured", () => {
    const at = analyseExtracts(touched(base, pool.slice(0, m / 20)));
    for (const id of PROCESS_RULES) assert.ok(rule(at, id).summary.endsWith(leftOut(m / 20)), id);
    for (const id of PROCESS_METRICS) assert.equal(metric(at, id).status, "measured", id);
  });

  test("one more: not measurable, with the counts and no word of a question", () => {
    const over = analyseExtracts(touched(base, pool));
    const reason = `${m / 20 + 1} of ${m} deals passed through a stage your org no longer has (${GONE}), too many to leave out.`;
    for (const id of PROCESS_RULES) assert.equal(rule(over, id).notMeasurableReason, reason, id);
    for (const id of PROCESS_METRICS) assert.equal(metric(over, id).status === "not_measurable" && (metric(over, id) as { reason: string }).reason, reason, id);
    // Each analysis counts its own deals: one that counts more of them can still leave these out.
    const paths = metric(over, "historic.path_variants");
    assert.equal(paths.status, "measured");
    assert.ok(paths.status === "measured" && paths.assumptions.includes(leftOut(m / 20 + 1)));
    for (const id of [...RULES, ...METRICS]) {
      const text = allFindings(over).find((f) => f.ruleId === id)?.notMeasurableReason ?? (allMetrics(over).find((x) => x.id === id) as { reason?: string } | undefined)?.reason ?? "";
      assert.doesNotMatch(text, /tell us|told us/i, id);
    }
  });
});

describe("a deal in a stage the org's settings don't list, now", () => {
  test("every analysis that reads the history is not measurable, with its reason, and none leaves deals out", () => {
    const ex = touched(consultant, candidates(consultant).slice(0, 2));
    const open = opportunities(ex).opportunities.data.find((d) => !d.IsClosed)!;
    open.StageName = GONE;
    const a = analyseExtracts(ex);
    const reason = `1 deal is in a stage your org's settings don't list (${GONE}), so we can't tell what it means.`;
    for (const id of RULES) assert.equal(rule(a, id).notMeasurableReason, reason, id);
    for (const id of METRICS) assert.equal((metric(a, id) as { reason?: string }).reason, reason, id);
    // Two deals, two stages: the plural.
    const two = touched(consultant, []);
    const deals = opportunities(two).opportunities.data.filter((d) => !d.IsClosed).slice(0, 2);
    deals[0]!.StageName = GONE;
    deals[1]!.StageName = OTHER_GONE;
    const b = analyseExtracts(two);
    assert.equal(rule(b, "pipe.going-backwards").notMeasurableReason, `2 deals are in stages your org's settings don't list (${GONE} and ${OTHER_GONE}), so we can't tell what they mean.`);
  });
});

describe("two stages the org no longer has", () => {
  test("the list wording, once, the stages in order", () => {
    const [x, y, z] = candidates(consultant);
    const ex = touched(touched(consultant, [x!, y!]), [y!, z!], OTHER_GONE);
    const a = analyseExtracts(ex);
    for (const id of RULES) assert.equal(occurrences(rule(a, id).summary, leftOut(3, [GONE, OTHER_GONE])), 1, id);
    // One deal: "it", the stages listed all the same.
    const one = analyseExtracts(touched(touched(consultant, [x!]), [x!], OTHER_GONE));
    assert.ok(rule(one, "pipe.going-backwards").summary.endsWith(`1 deal is left out because it passed through stages your org no longer has: ${GONE} and ${OTHER_GONE}.`));
  });
});

describe("a stage whose meaning isn't known but isn't gone: as before (DECISIONS.md 598)", () => {
  test("with the stage settings unread, nothing says a stage is gone: the reason as today, byte for byte", () => {
    const ex = touched(consultant, candidates(consultant).slice(0, 2));
    ex.set("opportunity-stages", { status: "unavailable", reason: "INVALID_TYPE: no", source: { kind: "soql", api: "rest", query: "x" } });
    const a = analyseExtracts(ex);
    const today = `The calibration doesn't say what these stages mean: ${GONE}.`;
    for (const id of PROCESS_RULES) assert.equal(rule(a, id).notMeasurableReason, today, id);
    for (const id of [...PROCESS_METRICS, "historic.path_variants", "historic.stage_conversion"]) assert.equal((metric(a, id) as { reason?: string }).reason, today, id);
    assert.ok(!JSON.stringify(everything(a)).includes("no longer has"));
  });

  test("a stage the calibration names, set aside because the org's settings don't hold it, is not gone: the reason as today", () => {
    // An automatic calibration's reading from a name stands only while this run's flags say closed and not won (stageMap).
    const ex = touched(automatic, candidates(automatic).slice(0, 2));
    const calibration: Calibration = { ...ordered, stages: [...ordered.stages, { name: GONE, category: "lost", from: "name" } as Calibration["stages"][number]] };
    const a = analyseExtracts(ex, { calibration, markPeriods: true });
    for (const id of PROCESS_RULES) assert.equal(rule(a, id).notMeasurableReason, `You haven't told us what these stages mean: ${GONE}.`, id);
  });

  test("a deal through both a gone stage and such a stage is left out whole, and the rest is measured", () => {
    const [x, y] = candidates(automatic);
    const ex = touched(touched(automatic, [x!, y!]), [x!], "Retired Stage");
    const calibration: Calibration = { ...ordered, stages: [...ordered.stages, { name: "Retired Stage", category: "lost", from: "name" } as Calibration["stages"][number]] };
    const a = analyseExtracts(ex, { calibration, markPeriods: true });
    const was = analyseExtracts(deleted(automatic, [x!, y!]), { calibration, markPeriods: true });
    for (const id of RULES) assert.equal(rule(a, id).summary.replace(` ${leftOut(2)}`, ""), rule(was, id).summary, id);
    // Used by a deal still counted, it stops the analysis as today, and only it is named.
    const z = candidates(automatic)[2]!;
    const kept = analyseExtracts(touched(ex, [z], "Retired Stage"), { calibration, markPeriods: true });
    assert.equal(rule(kept, "pipe.going-backwards").notMeasurableReason, "You haven't told us what these stages mean: Retired Stage.");
  });
});

/** The automatic run's folder with this analysis in it, and its digest checked as the worker checks it. */
function digestOf(a: AnalysisOutput, calibration: Calibration): CheckedDigest {
  const write = (f: string, v: unknown) => writeFileSync(join(automaticDir, f), JSON.stringify(v));
  write("findings.json", allFindings(a));
  write("metrics.json", allMetrics(a));
  write("scores.json", scoreDomains(JSON.parse(readFileSync(join(automaticDir, "run.json"), "utf8")).modules, a.findings));
  write("calibration.json", calibration);
  const loaded = loadRun(automaticDir);
  return checkedDigest({ input: loaded.input, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: "2026-12-04T09:00:00.000Z", named: a.named ?? {}, notFigures: a.notFigures ?? {} });
}

describe("what the customer reads, on an automatic run", () => {
  test("the strict trace traces every count said: nothing untraced beyond the run with those deals deleted", () => {
    const picked = candidates(automatic).slice(0, 2);
    const gone = digestOf(analyseExtracts(touched(automatic, picked), { calibration: ordered, markPeriods: true }), ordered);
    const without = digestOf(analyseExtracts(deleted(automatic, picked), { calibration: ordered, markPeriods: true }), ordered);
    assert.ok(gone.strictShadow?.ok && without.strictShadow?.ok);
    assert.deepEqual(gone.strictShadow.shadow.figures, without.strictShadow.shadow.figures);
    assert.equal(gone.strictShadow.shadow.untraced, without.strictShadow.shadow.untraced);
    assert.ok(gone.strictShadow.shadow.checked > without.strictShadow.shadow.checked, "the counts said were checked");
    assert.deepEqual([gone.masks, gone.unmatched, gone.unmarked], [without.masks, without.unmatched, without.unmarked]);
    // The stage's name is marked as the org's words wherever the sentence is served.
    const d = gone.digest!;
    const served = d.findings.filter((f) => RULES.includes(f.ruleId) && f.summary?.includes(leftOut(2)));
    assert.ok(served.length >= 3);
    for (const f of served) {
      const at = f.summary!.indexOf(GONE, f.summary!.indexOf(leftOut(2)));
      assert.ok(f.orgWords?.summary?.orgWords.some((s) => s.start === at && s.end === at + GONE.length), f.ruleId);
    }
    const paths = d.paths!.notStated!;
    const at = paths.reason.indexOf(GONE);
    assert.ok(at > 0 && paths.orgWords?.reason?.orgWords.some((s) => s.start === at && s.end === at + GONE.length));
  });

  test("not measurable for a gone stage: a reason of its own kind, and no unlock sentence", () => {
    const ex = touched(automatic, []);
    opportunities(ex).opportunities.data.find((d) => !d.IsClosed)!.StageName = GONE;
    const c = digestOf(analyseExtracts(ex, { calibration: ordered, markPeriods: true }), ordered);
    const reason = `1 deal is in a stage your org's settings don't list (${GONE}), so we can't tell what it means.`;
    for (const block of [c.digest!.paths!, c.digest!.probability!]) {
      assert.deepEqual({ kind: block.notStated?.kind, reason: block.notStated?.reason, unlock: block.notStated?.unlock }, { kind: "other", reason, unlock: undefined });
      const at = reason.indexOf(GONE);
      assert.deepEqual(block.notStated!.orgWords!.reason!.orgWords, [{ start: at, end: at + GONE.length }]);
    }
    // Too many to leave out: the same, with the counts traced.
    const many = touched(automatic, candidates(automatic).slice(0, 80));
    const t = digestOf(analyseExtracts(many, { calibration: ordered, markPeriods: true }), ordered);
    for (const block of [t.digest!.paths!, t.digest!.probability!]) {
      assert.equal(block.notStated?.kind, "other");
      assert.match(block.notStated!.reason, /^80 of [\d,]+ deals passed through a stage your org no longer has \(Legacy Qualification\), too many to leave out\.$/);
      assert.equal(block.notStated?.unlock, undefined);
    }
    assert.ok(t.strictShadow?.ok);
    // Nothing untraced: the stage probabilities, whose period days are untraced on this org either way, aren't said.
    assert.deepEqual(t.strictShadow.shadow.figures, []);
  });

  test("a gone stage named as a person is: the pseudonymiser holds it as a person, as any stage so named", () => {
    const picked = candidates(automatic).slice(0, 2);
    const c = digestOf(analyseExtracts(touched(automatic, picked, "Priya Shah"), { calibration: ordered, markPeriods: true }), ordered);
    const served = JSON.stringify(c.digest);
    assert.ok(!served.includes("Priya Shah"));
    const f = c.digest!.findings.find((x) => x.ruleId === "pipe.going-backwards")!;
    assert.match(f.summary!, /2 deals are left out because they passed through a stage your org no longer has: (one|another) person\./);
    // The paths block's reason, holding a person, is said as the people sentence.
    assert.equal(c.digest!.paths!.notStated!.reason, "This issue involves named people. It's described in full in your report.");
  });
});

describe("a resumed run", () => {
  test("analysed from its checkpoints, it leaves out the same deals and says the same", async () => {
    const first = await runFromRecording({ modules: [historicPipelineModule], log: () => {} });
    const changed = touched(loadExtracts(first.dir), candidates(consultant).slice(0, 2));
    writeCheckpoint(join(first.dir, "checkpoints", "opportunities.json"), changed.get("opportunities"));
    const path = join(first.dir, "run.json");
    const state = JSON.parse(readFileSync(path, "utf8")) as { status: string };
    state.status = "stopped_budget";
    writeFileSync(path, JSON.stringify(state));
    const resumed = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: [historicPipelineModule], outDir: dirname(first.dir), resume: first.run.id, now: new Date(AS_OF), transport: new ReplayTransport(loadRecording()), connectedUser: CONNECTED_USER, log: () => {} });
    const fresh = analyseExtracts(changed, { modules: [historicPipelineModule] });
    for (const id of RULES) {
      const f = allFindings(resumed.output!).find((x) => x.ruleId === id)!;
      assert.equal(f.summary, rule(fresh, id).summary, id);
      assert.ok(f.summary.endsWith(leftOut(2)) || f.summary.includes(` ${leftOut(2)} `), id);
    }
    for (const id of METRICS) assert.deepEqual(allMetrics(resumed.output!).find((m) => m.id === id), metric(fresh, id), id);
  });
});
