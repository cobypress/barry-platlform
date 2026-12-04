import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { existsSync, rmSync } from "node:fs";
import { join } from "node:path";
import { NAMED_VALUES_FILE } from "../../engine/named.ts";
import { strictShadow } from "../../digest/strict.ts";
import { plantInTrace } from "../../digest/__tests__/strict-plant.ts";
import { automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { Simulator } from "../../testing/simulator.ts";
import { createJobHandler } from "../worker.ts";
import { baseDeps, consoleRun, RUN_ID, runInput, syntheticConnection } from "./helpers.ts";

// Decision 909: a run already in flight when the rule changes is judged by the
// new rule on the delivery that finishes it. The worker decides nothing until
// the delivery that saves the run's output, and a delivery that resumes runs
// the analysis again (its named values written anew) before it decides, so the
// strict trace that decides is always this delivery's.

const job = { kind: "run", runId: RUN_ID } as const;
const LINE = new RegExp(`^Run ${RUN_ID}: Strict trace: (\\d+) of (\\d+) figures untraced(?: \\(([^)]*)\\))?; held: (yes|no)\\.$`);

/** An automatic run whose first delivery dies before its output is saved, as a kill after the analysis would leave it. */
async function cutBeforeSave() {
  const deps = baseDeps({ dataTransport: new Simulator(), automatic: { on: true } });
  deps.store.addRun(runInput({ run: consoleRun({ reviewMode: "automatic" }), calibration: await automaticSyntheticCalibration(), intake: null, answers: [] }));
  await deps.tokens.save(syntheticConnection());
  const save = deps.store.saveRunOutput.bind(deps.store);
  let cut = true;
  deps.store.saveRunOutput = async (...a) => {
    if (cut) {
      cut = false;
      throw new Error("the delivery was cut off");
    }
    return save(...a);
  };
  const handle = createJobHandler(deps);
  await assert.rejects(handle(job, { final: false }));
  assert.equal(deps.store.runs.get(RUN_ID)!.run.status, "analysing");
  assert.equal(deps.store.flags.size, 0, "nothing decided on the delivery that died");
  return { deps, handle, dir: deps.store.runs.get(RUN_ID)!.runDir! };
}

describe("a run in flight is judged by the new rule when it resumes (DECISIONS.md 909)", () => {
  test("clean: released, its line in the new words, strict 0", async () => {
    const { deps, handle } = await cutBeforeSave();
    const from = deps.lines.length;
    const outcome = await handle(job, { final: true });
    assert.equal(outcome.outcome, "done", outcome.detail);
    assert.equal(deps.store.runs.get(RUN_ID)!.run.status, "released");
    const said = deps.lines.slice(from).filter((l) => LINE.test(l));
    assert.equal(said.length, 1, deps.lines.slice(from).join("\n"));
    assert.equal(LINE.exec(said[0]!)![1], "0");
    assert.equal(LINE.exec(said[0]!)![4], "no");
    assert.equal((deps.store.strictShadowAtRun.get(RUN_ID) as { wouldHold?: boolean }).wouldHold, false);
  });

  test("a figure the strict trace can't trace on the resuming delivery: held as digest_held, strict 1", async () => {
    const { deps, handle } = await cutBeforeSave();
    deps.strictTrace = plantInTrace("value");
    const from = deps.lines.length;
    const outcome = await handle(job, { final: true });
    assert.equal(outcome.outcome, "done", outcome.detail);
    assert.equal(outcome.detail, `Run ${RUN_ID} is held: digest_held`);
    const flag = deps.store.flags.get(`${RUN_ID}|digest_held`)!;
    assert.ok(flag, "digest_held raised");
    assert.equal(flag.counts.strict, 1);
    assert.equal(flag.counts.strictFailed, 0);
    const said = deps.lines.slice(from).filter((l) => LINE.test(l));
    assert.equal(said.length, 1);
    assert.equal(LINE.exec(said[0]!)![4], "yes");
    assert.equal((deps.store.strictShadowAtRun.get(RUN_ID) as { wouldHold?: boolean }).wouldHold, true);
  });

  test("a trace that throws on the resuming delivery: held, strictFailed 1", async () => {
    const { deps, handle } = await cutBeforeSave();
    deps.strictTrace = () => {
      throw new Error("the trace broke");
    };
    const outcome = await handle(job, { final: true });
    assert.equal(outcome.detail, `Run ${RUN_ID} is held: digest_held`);
    const flag = deps.store.flags.get(`${RUN_ID}|digest_held`)!;
    assert.deepEqual([flag.counts.strict, flag.counts.strictFailed], [0, 1]);
  });

  test("the resuming delivery traces with its own named values, never the dead delivery's: their file taken away is written again", async () => {
    const { deps, handle, dir } = await cutBeforeSave();
    rmSync(join(dir, NAMED_VALUES_FILE));
    let seen: number | null = null;
    deps.strictTrace = (d, r, s, named, ...rest) => {
      seen = Object.keys(named ?? {}).length;
      return strictShadow(d, r, s, named, ...rest);
    };
    assert.equal((await handle(job, { final: true })).detail, `Run ${RUN_ID} is released`);
    assert.ok(existsSync(join(dir, NAMED_VALUES_FILE)));
    assert.ok(seen !== null && seen > 0, "the trace had this delivery's named values");
  });
});
