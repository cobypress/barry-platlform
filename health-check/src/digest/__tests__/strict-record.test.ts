import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { mkdtempSync, cpSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { strictShadow } from "../strict.ts";
import { automaticLines, type AutomaticResult } from "../../cli/automatic.ts";
import { loadRun } from "../../render/render-run.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { checkedDigests } from "../../worker/run-job.ts";

// The strict trace's record and its line (909 review): a trace that was worked
// out, whose record alone couldn't be made or kept, decided nothing (strictFailed
// 0), so no record says it failed and the line never says "held"; a trace that
// failed held the check, and its record and line say so.

const calibration = await automaticSyntheticCalibration();
const NOW = () => new Date("2026-12-04T09:00:00.000Z");
const run = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() });
const loaded = loadRun(run.dir);
type Strict = typeof strictShadow;

function judged(strict: Strict) {
  const dir = mkdtempSync(join(tmpdir(), "hc-strict-record-"));
  cpSync(run.dir, dir, { recursive: true });
  const lines: string[] = [];
  const out = checkedDigests({ runId: "hc-record", dir, reportInput: loaded.input, pseudonyms: loaded.pseudonyms, inventory: null, automatic: true, gatedPulse: false, wording: false, now: NOW, log: (l) => lines.push(l), strict });
  const c = out.checkedOne!;
  const result = {
    kind: "decided", runId: "hc-record", dir, decision: "release", held: null, sections: [], score: null, findings: {}, insights: {}, notMeasurable: [], connectedUserTold: true, calls: { calibration: 0, run: 0 },
    digest: { made: true, masks: c.masks, unmatched: c.unmatched, unmarked: c.unmarked, held: c.held, readinessWithheld: c.readinessWithheld, strict: c.strict, strictFailed: c.strictFailed },
    strictShadow: out.shadowRecord,
    ...(out.shadowNotKept ? { strictShadowNotKept: out.shadowNotKept } : {}),
  } as unknown as AutomaticResult;
  return { c, record: out.shadowRecord, line: automaticLines(result).find((l) => l.startsWith("Strict trace:")), lines };
}

describe("a strict trace whose record couldn't be kept is never said to have failed (DECISIONS.md 909)", () => {
  test("counts the record can't hold: strictFailed 0, no record, and the line gives the record's reason", () => {
    const j = judged((...a) => ({ ...strictShadow(...a), checked: -1 }));
    assert.equal(j.c.strictFailed, 0);
    assert.equal(j.record, null);
    assert.equal(j.line, "Strict trace: its record couldn't be kept (invalid); the check was decided as above.");
  });

  test("counts that can't be written: strictFailed 0, no record, and the line gives the record's reason", () => {
    const j = judged((...a) => ({ ...strictShadow(...a), checked: 1n as unknown as number }));
    assert.equal(j.c.strictFailed, 0);
    assert.equal(j.record, null);
    assert.equal(j.line, "Strict trace: its record couldn't be kept (TypeError); the check was decided as above.");
  });

  test("a trace that failed: strictFailed 1, held, and the record and the line say so", () => {
    const j = judged(() => {
      throw new RangeError("planted");
    });
    assert.equal(j.c.strictFailed, 1);
    assert.equal(j.c.held, "digest_held");
    assert.deepEqual(j.record && "failed" in j.record ? j.record.failed : null, "RangeError");
    assert.equal(j.line, "Strict trace: couldn't be worked out (RangeError); held: yes.");
  });

  test("a trace kept whole: its counts are the record", () => {
    const j = judged(strictShadow);
    assert.equal(j.c.strictFailed, 0);
    assert.ok(j.record && "checked" in j.record && j.record.checked > 0);
    assert.match(j.line!, /^Strict trace: /);
    assert.doesNotMatch(j.line!, /couldn't/);
  });
});
