import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { MAX_ITEM_READS } from "../../extract/metadata-tooling.ts";
import { automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { tempDir } from "../../testing/harness.ts";
import { ManyRules } from "../../testing/many-rules.ts";
import { syntheticProvider } from "../../testing/replay.ts";
import { AS_OF, CONNECTED_USER } from "../../testing/synthetic-org.ts";

// The Tooling read's "too many" sentence, its step read in one process and the
// run analysed in another, as a resumed run is (DECISIONS.md 909): the counts come
// from the sentence as the checkpoint holds it, so the run is released with strict
// 0; a stored sentence of another shape or limit names nothing, and is held.

const calibration = await automaticSyntheticCalibration();
const run = await runHealthCheck({ provider: syntheticProvider, calibration, modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(AS_OF), transport: new ManyRules({ readOnly: true }, MAX_ITEM_READS + 1), connectedUser: CONNECTED_USER, log: () => {}, reviewMode: "automatic" });
const child = fileURLToPath(new URL("../../testing/strict-resume-child.ts", import.meta.url));
const inAnotherProcess = (...change: string[]) => JSON.parse(execFileSync(process.execPath, [child, run.dir, ...change], { encoding: "utf8", timeout: 120_000 }).trim().split("\n").at(-1)!) as { held: string | null; strict: number; strictFailed: number; said: number };

describe("a resumed Tooling run traces the read's counts from its checkpoint (DECISIONS.md 909)", () => {
  test("analysed in a fresh process: the sentence is said, and the run is released with strict 0", () => {
    const r = inAnotherProcess();
    assert.ok(r.said > 0, JSON.stringify(r));
    assert.deepEqual({ held: r.held, strict: r.strict, strictFailed: r.strictFailed }, { held: null, strict: 0, strictFailed: 0 });
  });

  test("a checkpoint whose sentence isn't ours as we write it (another limit) names nothing: held, strict 1 or more", () => {
    const r = inAnotherProcess(`more than the ${MAX_ITEM_READS} we read`, `more than the ${MAX_ITEM_READS - 1} we read`);
    assert.ok(r.said > 0, JSON.stringify(r));
    assert.equal(r.held, "digest_held");
    assert.ok(r.strict >= 1, JSON.stringify(r));
  });
});
