import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest } from "../checked.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { buildScaleOrg, FIVE_HUNDRED_USERS, scaled } from "../../testing/scale-org.ts";
import { Simulator } from "../../testing/simulator.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";
import { explainedLines, explainUntraced } from "../../testing/strict-explain.ts";

// Whole orgs through the real analysis, checked as the worker checks them: each is
// released with nothing the strict trace can't trace (DECISIONS.md 909). On a
// failure the message names each untraced figure with its owner, kind and
// sentence, so the next gap names itself. The scale orgs at the seeds and sizes
// the review held (a count from 1900 to 2099 read as a year), and around them.

const calibration = await automaticSyntheticCalibration();
const MADE_AT = "2026-12-04T09:00:00.000Z";

async function judged(options: Parameters<typeof runFromRecording>[0]) {
  const run = await runFromRecording(options);
  const l = loadWithStrict(run.dir);
  const c = checkedDigest({ input: l.input, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT, ...l.strict });
  return { c, why: () => explainedLines(explainUntraced(l.input, l.pseudonyms, l.strict, MADE_AT)) };
}

function clean({ c, why }: Awaited<ReturnType<typeof judged>>): void {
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
