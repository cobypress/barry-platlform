import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, type CheckedDigest } from "../checked.ts";
import { ALL_MODULES, SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { scoreDomains } from "../../domains/scoring.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { MAX_ITEM_READS } from "../../extract/metadata-tooling.ts";
import type { ReportInput } from "../../narrative/sections.ts";
import type { Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import { fieldsNotInOrg, refusalSentence } from "../../salesforce/refusal-words.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording, tempDir } from "../../testing/harness.ts";
import { ManyRules } from "../../testing/many-rules.ts";
import { syntheticProvider } from "../../testing/replay.ts";
import { buildScaleOrg, FIVE_HUNDRED_USERS, scaled } from "../../testing/scale-org.ts";
import { Simulator } from "../../testing/simulator.ts";
import { loadWithStrict, strictOfAnalysis } from "../../testing/strict-folder.ts";
import { explainedLines, explainUntraced } from "../../testing/strict-explain.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";

// Whole orgs through the real analysis, checked as the worker checks them: each is
// released with nothing the strict trace can't trace (DECISIONS.md 909). On a
// failure the message names each untraced figure with its owner, kind and
// sentence, so the next gap names itself. The scale orgs at the seeds and sizes
// the review held (a count from 1900 to 2099 read as a year), and around them.

const calibration = await automaticSyntheticCalibration();
const MADE_AT = "2026-12-04T09:00:00.000Z";
// The synthetic org's run, whose extracts the every-branch cases change.
const made = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() });
const loaded = loadWithStrict(made.dir);
const extracts = loadExtracts(made.dir);

type Judged = { c: CheckedDigest; why: () => string };
function judgedInput(input: ReportInput, pseudonyms: Pseudonymiser, strict: ReturnType<typeof strictOfAnalysis>): Judged {
  const c = checkedDigest({ input, pseudonyms, inventory: null, madeAt: MADE_AT, ...strict });
  return { c, why: () => explainedLines(explainUntraced(input, pseudonyms, strict, MADE_AT)) };
}
async function judged(options: Parameters<typeof runFromRecording>[0]): Promise<Judged> {
  const run = await runFromRecording(options);
  const l = loadWithStrict(run.dir);
  return judgedInput(l.input, l.pseudonyms, l.strict);
}

function clean({ c, why }: Judged): void {
  assert.deepEqual({ held: c.held, strict: c.strict, strictFailed: c.strictFailed }, { held: null, strict: 0, strictFailed: 0 }, `${JSON.stringify({ unmatched: c.unmatched, masks: c.masks, unmarked: c.unmarked })}\n${why()}`);
}

describe("generated orgs, automatic, every module: released, strict 0 (DECISIONS.md 909)", () => {
  const SIZES: Array<[number, number]> = [[0.02, 20261107], [0.02, 5], [0.03, 6], [0.05, 7], [0.08, 8], [0.12, 9]];
  for (const [factor, seed] of SIZES) {
    test(`scale org ${factor} of 500 users, seed ${seed}`, async () => {
      clean(await judged({ calibration, answers: [], reviewMode: "automatic", modules: ALL_MODULES, transport: new Simulator({ records: buildScaleOrg(scaled(FIVE_HUNDRED_USERS, factor), seed), pageSize: 2000 }) }));
    });
  }
  test("the synthetic org, automatic", async () => {
    clean(await judged({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() }));
  });
  test("the synthetic org's gated monthly scan", async () => {
    clean(await judged({ calibration, answers: [], product: "pulse", gated: true, transport: new Simulator() }));
  });
});

describe("the branches only a real org reaches, automatic: released, strict 0 (DECISIONS.md 909)", () => {
  test("more Workflow Rules and flows than we read one at a time, on the Tooling route", async () => {
    const run = await runHealthCheck({ provider: syntheticProvider, calibration, modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(AS_OF), transport: new ManyRules({ readOnly: true }, MAX_ITEM_READS + 1), connectedUser: CONNECTED_USER, log: () => {}, reviewMode: "automatic" });
    const l = loadWithStrict(run.dir);
    clean(judgedInput(l.input, l.pseudonyms, l.strict));
  });

  // As the every-branch test drives them (digest-every-branch.test.ts): every read unreadable at once, for each way a
  // reason is written, and every sample too thin; here each figure the trace can't trace is named on a failure.
  const analysed = (changed: Map<string, unknown>, cal = calibration): Judged => {
    const analysis = analyseExtracts(changed, { calibration: cal, markPeriods: true });
    const input: ReportInput = { ...loaded.input, calibration: cal, findings: analysis.findings, metrics: analysis.metrics, scores: scoreDomains(loaded.input.run.modules, analysis.findings, loaded.input.run.ruleSetVersion) };
    return judgedInput(input, loaded.pseudonyms, strictOfAnalysis(analysis));
  };
  const unreadable = (value: unknown, reason: string): unknown => {
    const v = value as Record<string, unknown>;
    const source = (v && "source" in v ? v.source : { kind: "soql", api: "rest", query: "x" }) as unknown;
    if ("status" in v) return { status: "unavailable", reason, source };
    const out = clone(v);
    for (const [k, part] of Object.entries(out)) if (part && typeof part === "object" && "status" in part) out[k] = { status: "unavailable", reason, source: (part as { source?: unknown }).source ?? source };
    return out;
  };
  const REASONS = [...(["no_permission", "refused", "unanswered", "not_available"] as const).map((k) => refusalSentence("Account", k)), "The org reported no limits.", fieldsNotInOrg(["Account.Region__c", "Account.Tier__c"])];
  for (const reason of REASONS) {
    test(`every read unreadable at once: ${reason.slice(0, 40)}`, () => {
      clean(analysed(new Map([...extracts].map(([id, v]) => [id, unreadable(v, reason)]))));
    });
  }
  test("every sample too thin", () => {
    clean(analysed(extracts, { ...clone(calibration), minSample: 1_000_000 }));
  });
});
