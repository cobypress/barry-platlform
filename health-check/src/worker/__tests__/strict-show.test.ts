import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { pulseShowRefusal, strictCountsOf, STRICT_FAILED_SHOW_REFUSAL, STRICT_SHOW_REFUSAL } from "../postgres-store.ts";

// Decision 909 item 5: a held monthly scan is never shown past a strict hold,
// and the refusal says why in the console's words; the loose cases keep theirs.

const LOOSE = "This monthly scan's details didn't pass our checks, so it can't be shown: run it again.";
const held = (counts: Record<string, unknown> | undefined, also: string[] = []) => {
  const flags = [{ kind: "digest_held", counts }, ...also.map((kind) => ({ kind, counts: {} }))];
  return pulseShowRefusal({ product: "pulse", source: "org_settings", kept: true, hasResult: false, openFlags: flags.map((f) => f.kind), strict: strictCountsOf(flags) });
};

describe("Show on a held monthly scan, by the digest_held flag's counts (DECISIONS.md 909)", () => {
  test("each count shape: the exact refusal", () => {
    const loose = { masks: 0, ceiling: 0, unmatched: 1, unmarked: 0 };
    const cases: Array<[string, Record<string, unknown> | undefined, string]> = [
      ["an old flag without the keys", loose, LOOSE],
      ["no counts at all", undefined, LOOSE],
      ["strict: 1", { ...loose, unmatched: 0, strict: 1, strictFailed: 0 }, STRICT_SHOW_REFUSAL],
      ["strict: 3", { ...loose, unmatched: 0, strict: 3, strictFailed: 0 }, STRICT_SHOW_REFUSAL],
      ["strictFailed: 1", { ...loose, unmatched: 0, strict: 0, strictFailed: 1 }, STRICT_FAILED_SHOW_REFUSAL],
      ["both", { ...loose, unmatched: 0, strict: 2, strictFailed: 1 }, STRICT_SHOW_REFUSAL],
      ["strict with loose counts too", { ...loose, strict: 1, strictFailed: 0 }, STRICT_SHOW_REFUSAL],
      ["a count that isn't a whole number is none", { ...loose, strict: 0.5, strictFailed: "1" }, LOOSE],
    ];
    for (const [name, counts, why] of cases) assert.equal(held(counts), why, name);
  });

  test("the console's words, exactly", () => {
    assert.equal(STRICT_SHOW_REFUSAL, "A figure in its results summary doesn't trace to the measurement it belongs to. That is a fault in our wording, so running it again won't clear it: tell the engineering side, and run it again once it is fixed.");
    assert.equal(STRICT_FAILED_SHOW_REFUSAL, "The check of its figures didn't finish, so it can't be shown. Run it again.");
  });

  test("a scan held only for a moved score or too little measured is still shown", () => {
    for (const kind of ["score_moved", "mostly_unmeasured"]) {
      const flags = [{ kind, counts: { strict: 0 } }];
      assert.equal(pulseShowRefusal({ product: "pulse", source: "org_settings", kept: true, hasResult: false, openFlags: [kind], strict: strictCountsOf(flags) }), null, kind);
    }
  });
});
