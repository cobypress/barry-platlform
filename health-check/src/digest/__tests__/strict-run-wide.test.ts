import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, digestDataset, digestTextsAt, marksOf, type DigestText } from "../checked.ts";
import { buildDigest, PLAN_HOURS_APART } from "../build.ts";
import { ownerOf, RUN_DATES, strictDataset, strictScope, strictShadow, strictUntraced } from "../strict.ts";
import { CURRENCY_NOT_NAMED } from "../../engine/currency.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import { buildReport } from "../../narrative/sections.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";
import type { RunDigest } from "../../schemas/digest.ts";

// The run-wide blocks traced to what each is made from (DECISIONS.md 909 review):
// a plan phase to the run's dates, the summary's counts, the report's shape, the
// plan's shape and the findings it lists; the plan's hours note to the same and
// the findings its total names; a value group to those run-wide sources, the
// value model's totals, its own group and findings; the currency note to the
// run-wide sources and the totals; the overall score's lines and the edition note
// to the run-wide sources and the scores. Never the run's API calls or API
// version. A count of some other finding's, or the run's call count, planted in
// any of them is held.

const calibration = await automaticSyntheticCalibration();
const MADE_AT = "2026-12-04T09:00:00.000Z";
const run = await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay() });
const l = loadWithStrict(run.dir);
const report = buildReport(l.input);
const all = strictDataset(report, digestDataset(report, l.pseudonyms), l.strict.named);
const OURS = { orgWordsMarked: true as const, orgWords: [] };
const RUN_WIDE = ["summary", "structure", RUN_DATES];

/**
 * The digest with every run-wide text the review asked for: the synthetic run
 * has no hours note or currency note, so each is put in, as built, with its marks
 * (ours), over the plan's quick wins and none of its other findings.
 */
function constructed(d: RunDigest, plant = ""): RunDigest {
  const at = (path: string) => digestTextsAt(d).find((x) => x.path === path && x.text)!;
  if (plant) {
    d.plan.phases[at("plan.phases[].title").at[0]!]!.title += plant;
    d.value.groups[at("value.groups[].label").at[0]!]!.label += plant;
    if (d.overall.status === "measured") d.overall.caveat += plant;
  }
  const ids = d.plan.quickWins.slice(0, 1);
  d.plan.hoursTotal = { low: 1, high: 2, findingIds: ids, partialFindingIds: [], withoutHoursFindingIds: [], note: PLAN_HOURS_APART + plant, orgWords: { note: OURS } } as unknown as RunDigest["plan"]["hoursTotal"];
  d.value.currencyNote = CURRENCY_NOT_NAMED + plant;
  d.value.orgWords = { ...(d.value.orgWords ?? {}), currencyNote: OURS };
  return d;
}
const digest = constructed(buildDigest({ report, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT }));
const PATHS = ["plan.phases[].title", "plan.hoursTotal.note", "value.groups[].label", "value.currencyNote", "overall.caveat"] as const;
const textAt = (path: string): DigestText => {
  const t = digestTextsAt(digest).find((x) => x.path === path && x.text);
  assert.ok(t && marksOf(digest, t), `a marked ${path}`);
  return t;
};
const scopeOf = (path: string) => scopeDataset(all, strictScope(digest, report, textAt(path))!);

/** A whole count one finding holds that no text's scope here does: the whole set traces it, every scope must not. */
function outsideCount(): number {
  const inScope = new Set(PATHS.flatMap((p) => scopeOf(p).figures.map((f) => f.value)));
  const owners = new Map<number, Set<string>>();
  for (const f of all.figures) if (Number.isInteger(f.value) && f.value > 20 && f.value < 1900) owners.set(f.value, (owners.get(f.value) ?? new Set()).add(f.source));
  const picked = [...owners].find(([v, by]) => by.size === 1 && !inScope.has(v));
  assert.ok(picked, "no count outside the run-wide texts' scopes");
  return picked[0];
}

/** The run checked with `value` planted in every run-wide text: what the strict trace couldn't trace, by kind. */
function planted(value: number) {
  const strict: typeof strictShadow = (d, ...rest) => strictShadow(constructed(d, ` We counted ${value} widgets.`), ...rest);
  const c = checkedDigest({ input: l.input, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT, ...l.strict, strict });
  assert.ok(c.strictShadow?.ok);
  const figures = c.strictShadow.shadow.figures;
  return { held: c.held, strict: c.strict, byPath: (path: string) => figures.filter((f) => f.figure === String(value) && f.ruleId === ownerOf(digest, report, textAt(path))).length };
}

describe("run-wide texts trace to what each block is made from (DECISIONS.md 909)", () => {
  test("another finding's count planted in each run-wide text is held, in each", () => {
    const value = outsideCount();
    // The whole set holds it: with the whole set as scope, this traced.
    assert.deepEqual(strictUntraced(`We counted ${value} widgets.`, [], all).unmatched, []);
    const p = planted(value);
    assert.equal(p.held, "digest_held");
    for (const path of PATHS) assert.ok(p.byPath(path) >= 1, `${path}: ${JSON.stringify({ strict: p.strict })}`);
  });

  test("the run's API call count planted in each run-wide text is held, in each", () => {
    const calls = report.input.run.budget.callsMade;
    assert.ok(all.figures.some((f) => f.source === "run" && f.value === calls), "the run's source holds its call count");
    for (const path of PATHS) assert.ok(!scopeOf(path).figures.some((f) => f.value === calls), `${calls} is held by nothing else in ${path}'s scope`);
    const p = planted(calls);
    assert.equal(p.held, "digest_held");
    for (const path of PATHS) assert.ok(p.byPath(path) >= 1, path);
  });

  test("each block's scope, as said", () => {
    const scope = (path: string) => new Set(strictScope(digest, report, textAt(path)));
    const ids = digest.plan.phases[textAt("plan.phases[].title").at[0]!]!.findingIds;
    assert.deepEqual(scope("plan.phases[].title"), new Set([...RUN_WIDE, "plan", ...ids, ...ids.flatMap((id) => digest.plan.alsoFor[id] ?? [])]));
    assert.deepEqual(scope("plan.hoursTotal.note"), new Set([...RUN_WIDE, "plan", ...digest.plan.hoursTotal!.findingIds]));
    const g = digest.value.groups[textAt("value.groups[].label").at[0]!]!;
    assert.deepEqual(scope("value.groups[].label"), new Set([...RUN_WIDE, "value:total", `value:${g.id}`, g.counted, ...g.lineIds]));
    assert.deepEqual(scope("value.currencyNote"), new Set([...RUN_WIDE, "value:total"]));
    const scores = new Set([...RUN_WIDE, "score:overall", ...digest.areas.map((a) => `score:${a.domain}`)]);
    assert.deepEqual(scope("overall.caveat"), scores);
    assert.deepEqual(new Set(strictScope(digest, report, { path: "editionNote", at: [], text: "" })), scores);
  });
});
