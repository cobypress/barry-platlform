import { describe, test, before } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadCalibration } from "../../testing/replay.ts";
import { allFindings, allMetrics, type AnalysisOutput } from "../../engine/evaluate.ts";
import { loadRun } from "../../render/render-run.ts";
import { checkedDigest, type CheckedDigest } from "../../digest/checked.ts";
import { buildDataset, checkNumbers } from "../../numbercheck/index.ts";
import { scoreDomains } from "../scoring.ts";
import type { Calibration, Finding } from "../../schemas/index.ts";

// A long list of stages the calibration doesn't cover names the first 20,
// whole, and how many more (DECISIONS.md 918). An org with 1,000
// stage names of 255 characters made a 257,000-character sentence. With 20 or
// fewer, every sentence is as it was.

type Extracts = Map<string, any>;
const short = (i: number): string => `Stage ${String(i).padStart(4, "0")}`;
const long = (i: number): string => `${i} ${"0 ".repeat(130)}`.slice(0, 255);

/** The org with n more stages: in its stage settings, or only in its deals' history. */
function withStages(ex: Extracts, n: number, where: "settings" | "deals", name = short): Extracts {
  const out = clone(ex);
  const names = Array.from({ length: n }, (_, i) => name(i));
  if (where === "settings") {
    const stages = out.get("opportunity-stages");
    stages.data = [...stages.data, ...names.map((s, i) => ({ ApiName: s, MasterLabel: s, IsActive: true, IsClosed: false, IsWon: false, SortOrder: 50 + i, DefaultProbability: 10 }))];
  } else {
    const o = out.get("opportunities");
    const row = o.history.data[0];
    o.history.data = [...o.history.data, ...names.map((s, i) => ({ ...row, Id: `008${String(980_000 + i).padStart(12, "0")}`, StageName: s }))];
  }
  return out;
}

const rule = (a: AnalysisOutput): Finding => {
  const f = allFindings(a).filter((x) => x.ruleId === "pipe.unmapped-stages");
  assert.equal(f.length, 1);
  return f[0]!;
};
const text = (a: AnalysisOutput): string => rule(a).notMeasurableReason ?? rule(a).summary;

/** The stages as listed today: "A, B, C" or "A, B and C". */
const commas = (n: number): string => Array.from({ length: n }, (_, i) => short(i)).join(", ");
const and = (n: number): string => (n === 1 ? short(0) : `${commas(n - 1)} and ${short(n - 1)}`);
/** Past 20: the first 20, then how many more. */
const capped = (n: number): string => `${commas(20)} and ${n - 20} more`;

const CONSULTANT_READ = "Where a deal in scope is in one, we've used Salesforce's own setting for whether it's open, won or lost, and said so";
const FROM_SETTINGS = (names: string): string =>
  `You haven't told us what these stages mean, so we read them from your Salesforce stage settings: ${names}. Where a deal is in one, we've used Salesforce's own setting for whether it's open, won or lost, and said so. If you tell us what each means, your next health check can use it.`;
const flaggedSummary = (n: number, names: string): string => `${n} stages in the org aren't in the calibration: ${names}. ${CONSULTANT_READ}; a check that needs its place in the sales order is reported as not measurable.`;
const historySummary = (n: number, names: string): string =>
  `${n} stages in the org aren't in the calibration: ${names}. ${CONSULTANT_READ}, except for ${names}, which Salesforce's stage settings don't hold: deals that passed through them are left out of the checks that read stage history, or those checks aren't measured. A check that needs a stage's place in the sales order is reported as not measurable.`;

let consultant: Extracts;
let automatic: Extracts;
let automaticDir: string;
let ordered: Calibration;

before(async () => {
  consultant = loadExtracts((await runFromRecording({ log: () => {} })).dir);
  const calibration = await automaticSyntheticCalibration();
  // As the gone-stage tests put it: the open stage the automatic calibration can't place, in order.
  ordered = { ...calibration, stages: [...calibration.stages.map((s) => (s.category === "open" && s.order !== undefined ? { ...s, order: s.order + (s.order >= 2 ? 1 : 0) } : s)), { name: "Qualified", category: "open", order: 2 }] };
  const made = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay(), log: () => {} });
  automaticDir = made.dir;
  automatic = loadExtracts(made.dir);
});

const consultantRun = (n: number, where: "settings" | "deals", name = short): AnalysisOutput => analyseExtracts(withStages(consultant, n, where, name), { calibration: loadCalibration() });
const automaticRun = (n: number, where: "settings" | "deals", name = short): AnalysisOutput => analyseExtracts(withStages(automatic, n, where, name), { calibration: ordered, markPeriods: true });

describe("the stages the calibration doesn't cover: at most 20 named (DECISIONS.md 918)", () => {
  test("20 or fewer: every sentence as it was", () => {
    for (const n of [1, 2, 20]) {
      assert.equal(text(consultantRun(n, "settings")), flaggedSummary(n, commas(n)), `${n}`);
      assert.equal(text(consultantRun(n, "deals")), historySummary(n, commas(n)).replace(n === 1 ? "through them" : "\u0000", "through it"), `${n}`);
      assert.equal(text(automaticRun(n, "settings")), FROM_SETTINGS(commas(n)), `${n}`);
      assert.equal(text(automaticRun(n, "deals")), `${and(n)} ${n === 1 ? "appears" : "appear"} in your deals but not in your stage settings.`, `${n}`);
    }
  });

  test("21, 25 and 1,000: the first 20 in the same order, then how many more", () => {
    for (const n of [21, 25, 1000]) {
      assert.equal(text(consultantRun(n, "settings")), flaggedSummary(n, capped(n)), `${n}`);
      assert.equal(text(consultantRun(n, "deals")), historySummary(n, capped(n)), `${n}`);
      assert.equal(text(automaticRun(n, "settings")), FROM_SETTINGS(capped(n)), `${n}`);
      assert.equal(text(automaticRun(n, "deals")), `${capped(n)} appear in your deals but not in your stage settings.`, `${n}`);
    }
    assert.ok(text(automaticRun(21, "settings")).includes(`${short(19)} and 1 more.`));
  });

  test("each name is printed whole, as a list of 20 or fewer prints it", () => {
    const said = text(automaticRun(1000, "settings", long));
    assert.ok(said.includes(" and 980 more"));
    // The names sort as text: "0 0 0 …", "1 0 0 …", "10 0 0 …".
    const first = Array.from({ length: 1000 }, (_, i) => long(i)).sort().slice(0, 20);
    assert.equal(said, FROM_SETTINGS(`${first.join(", ")} and 980 more`));
    assert.ok(said.length < 6000, `${said.length} characters`);
  });

  test("a person's name in a stage's name is a token, as it is in a list of 20", () => {
    const person = (automatic.get("users").data as Array<{ Name: string }>).map((u) => u.Name).find(Boolean)!;
    const named = (i: number): string => (i === 0 ? `Awaiting sign off from ${"very ".repeat(10)} ${person} and team` : short(i));
    const [few, many] = [text(automaticRun(20, "settings", named)), text(automaticRun(25, "settings", named))];
    const shown = (t: string): string => t.slice(t.indexOf("Awaiting"), t.indexOf(", Stage 0001"));
    assert.equal(shown(many), shown(few));
    assert.equal(shown(many), `Awaiting sign off from ${"very ".repeat(10)} [[user:U0001]] and team`);
    assert.ok(!many.includes(person.split(" ")[0]!), "no part of the person's name");
  });

  describe("a person's name in a stage's name: the count still traces once the name is a token (DECISIONS.md 918)", () => {
    const person = (): string => (automatic.get("users").data as Array<{ Name: string }>).map((u) => u.Name).find(Boolean)!;
    const holding = (i: number): string => (i === 0 ? `Awaiting sign off from ${person()} and team` : short(i));
    // A consultant-led finding read into an automatic run's digest is held for its unmarked words whatever its stages
    // are called; each route is held exactly as with plain names, and on an automatic run that is not at all.
    const routes = [
      { name: "consultant-led, in the settings", run: (name = holding) => consultantRun(25, "settings", name), calibration: () => loadCalibration(), sentence: "and 5 more" },
      { name: "consultant-led, only in deals: both lists cut", run: (name = holding) => consultantRun(25, "deals", name), calibration: () => loadCalibration(), sentence: "and 5 more" },
      { name: "automatic, in the settings", run: (name = holding) => automaticRun(25, "settings", name), calibration: () => ordered, sentence: "and 5 more" },
      // A name we can't say is never listed here (cohort.ts goneGate): the stages are counted instead, as before.
      { name: "automatic, only in deals", run: (name = holding) => automaticRun(25, "deals", name), calibration: () => ordered, sentence: "25 stages appear in your deals but not in your stage settings." },
    ];
    for (const route of routes) {
      test(route.name, () => {
        const a = route.run();
        const said = text(a);
        assert.ok(said.includes(route.sentence), said.slice(0, 200));
        assert.ok(!said.includes(person().split(" ")[0]!), "no part of the person's name");
        if (route.sentence.startsWith("and")) {
          assert.ok(said.includes("Awaiting sign off from [[user:U0001]] and team"), said.slice(0, 200));
          assert.deepEqual(a.named?.[rule(a).id], { moreStages: 5 });
        }
        const [checked, plain] = [digestOf(a, route.calibration()), digestOf(route.run(short), route.calibration())];
        assert.equal(checked.strict, 0);
        assert.deepEqual(checked.strictShadow?.ok && checked.strictShadow.shadow.figures, []);
        assert.equal(checked.held, plain.held);
        assert.equal(checked.unmarked, plain.unmarked);
        if (route.calibration() === ordered) assert.equal(checked.held, null);
      });
    }

    test("a count that isn't the one named is still untraced", () => {
      const a = automaticRun(25, "settings", holding);
      const id = rule(a).id;
      const wrong = { ...a, named: { ...a.named, [id]: { moreStages: 6 } } };
      const checked = digestOf(wrong, ordered);
      assert.equal(checked.held, "digest_held");
      assert.equal(checked.strict, 1);
    });
  });

  test("the count left traces: the number check passes the summary, and the strict trace finds nothing more untraced", () => {
    const f = rule(consultantRun(1000, "deals"));
    const outcome = checkNumbers(f.summary, buildDataset({ findings: [f], metrics: [] }), { orgWords: [] });
    assert.equal(outcome.passed, true, JSON.stringify(outcome.unmatched.slice(0, 5)));
    const [many, few] = [digestOf(automaticRun(1000, "deals"), ordered), digestOf(automaticRun(20, "deals"), ordered)];
    assert.ok(many.strictShadow?.ok && few.strictShadow?.ok);
    assert.deepEqual(many.strictShadow.shadow.figures, few.strictShadow.shadow.figures);
    assert.equal(many.strictShadow.shadow.untraced, few.strictShadow.shadow.untraced);
    const said = many.digest!.findings.find((x) => x.ruleId === "pipe.unmapped-stages");
    assert.ok(said && JSON.stringify(said).includes("and 980 more"));
  });
});

function digestOf(a: AnalysisOutput, calibration: Calibration): CheckedDigest {
  const write = (f: string, v: unknown) => writeFileSync(join(automaticDir, f), JSON.stringify(v));
  write("findings.json", allFindings(a));
  write("metrics.json", allMetrics(a));
  write("scores.json", scoreDomains(JSON.parse(readFileSync(join(automaticDir, "run.json"), "utf8")).modules, a.findings));
  write("calibration.json", calibration);
  const loaded = loadRun(automaticDir);
  return checkedDigest({ input: loaded.input, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: "2026-12-04T09:00:00.000Z", named: a.named ?? {}, notFigures: a.notFigures ?? {} });
}
