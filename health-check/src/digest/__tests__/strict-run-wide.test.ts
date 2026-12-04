import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, digestDataset, digestTextsAt, type DigestText } from "../checked.ts";
import { buildDigest } from "../build.ts";
import { RUN_DATES, strictDataset, strictScope, strictShadow, strictUntraced } from "../strict.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import { buildReport } from "../../narrative/sections.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";
import type { RunDigest } from "../../schemas/digest.ts";

// The run-wide blocks traced to what each is made from (DECISIONS.md 909 review):
// a plan phase to the run's sources, the plan's shape and the findings it lists;
// a value group to the run's sources, the value model's totals, its own group
// and findings; the overall score's lines and the edition note to the run's
// sources and the scores. A count of some other finding's planted in one is held.

const calibration = await automaticSyntheticCalibration();
const MADE_AT = "2026-12-04T09:00:00.000Z";
const run = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() });
const l = loadWithStrict(run.dir);
const report = buildReport(l.input);
const digest = buildDigest({ report, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT });
const all = strictDataset(report, digestDataset(report, l.pseudonyms), l.strict.named);

/** A whole count one finding holds that nothing in the text's scope does: the whole set traces it, the scope must not. */
function outsideCount(t: DigestText): number {
  const scope = scopeDataset(all, strictScope(digest, report, t)!);
  const owners = new Map<number, Set<string>>();
  for (const f of all.figures) if (Number.isInteger(f.value) && f.value > 20 && f.value < 1900) owners.set(f.value, (owners.get(f.value) ?? new Set()).add(f.source));
  const inScope = new Set(scope.figures.map((f) => f.value));
  const picked = [...owners].find(([v, by]) => by.size === 1 && !inScope.has(v));
  assert.ok(picked, `no count outside ${t.path}'s scope`);
  return picked[0];
}

function planted(path: string): { held: string | null; strict: number; byKind: number; value: number } {
  const t = digestTextsAt(digest).find((x) => x.path === path && x.text);
  assert.ok(t, `the synthetic run has a ${path}`);
  const value = outsideCount(t);
  const plant = ` We counted ${value} widgets.`;
  // The trace sees the plant, as it would see a run-wide text that said it.
  const strict: typeof strictShadow = (d, ...rest) => {
    const into = d as RunDigest & Record<string, unknown>;
    if (path === "plan.phases[].title") into.plan.phases[t.at[0]!]!.title += plant;
    else if (path === "value.groups[].label") into.value.groups[t.at[0]!]!.label += plant;
    else if (path === "overall.caveat" && into.overall.status === "measured") into.overall.caveat += plant;
    else if (path === "editionNote") into.editionNote += plant;
    return strictShadow(d, ...rest);
  };
  const c = checkedDigest({ input: l.input, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT, ...l.strict, strict });
  const kind = path.startsWith("plan.") ? "plan" : path.startsWith("value.") ? "value" : path.startsWith("overall.") ? "score" : "other";
  return { held: c.held, strict: c.strict, byKind: c.strictShadow?.ok ? (c.strictShadow.shadow.byKind[kind as never] as { untraced: number } | undefined)?.untraced ?? 0 : -1, value };
}

describe("run-wide texts trace to what each block is made from (DECISIONS.md 909)", () => {
  for (const path of ["plan.phases[].title", "value.groups[].label", "overall.caveat"]) {
    test(`another finding's count planted in ${path} is held`, () => {
      const t = digestTextsAt(digest).find((x) => x.path === path && x.text)!;
      const value = outsideCount(t);
      // The whole set holds it: before the scope, this traced.
      assert.deepEqual(strictUntraced(`We counted ${value} widgets.`, [], all).unmatched, []);
      const p = planted(path);
      assert.ok(p.strict >= 1 && p.byKind >= 1, JSON.stringify(p));
      assert.equal(p.held, "digest_held");
    });
  }

  test("each block's scope, as said", () => {
    const at = (path: string) => digestTextsAt(digest).find((x) => x.path === path && x.text)!;
    const phase = at("plan.phases[].title");
    const ids = digest.plan.phases[phase.at[0]!]!.findingIds;
    assert.deepEqual(new Set(strictScope(digest, report, phase)), new Set(["run", "summary", "structure", RUN_DATES, "plan", ...ids, ...ids.flatMap((id) => digest.plan.alsoFor[id] ?? [])]));
    const label = at("value.groups[].label");
    const g = digest.value.groups[label.at[0]!]!;
    assert.deepEqual(new Set(strictScope(digest, report, label)), new Set(["run", "summary", "structure", RUN_DATES, "value:total", `value:${g.id}`, g.counted, ...g.lineIds]));
    assert.deepEqual(new Set(strictScope(digest, report, at("overall.caveat"))), new Set(["run", "summary", "structure", RUN_DATES, "score:overall", ...digest.areas.map((a) => `score:${a.domain}`)]));
    assert.deepEqual(new Set(strictScope(digest, report, { path: "editionNote", at: [], text: "" })), new Set(["run", "summary", "structure", RUN_DATES, "score:overall", ...digest.areas.map((a) => `score:${a.domain}`)]));
  });
});
