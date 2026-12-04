import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { ALL_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { fingerprint } from "../fingerprint.ts";
import { runFromRecording, tempDir } from "../harness.ts";
import { loadAnswers, loadCalibration, syntheticProvider } from "../replay.ts";
import { buildScaleOrg, FIVE_HUNDRED_USERS, scaled } from "../scale-org.ts";
import { Simulator } from "../simulator.ts";
import { AS_OF, CONNECTED_USER } from "../synthetic-org.ts";
import { ENGINE_STAGES_SOQL, STAGES_SOQL } from "../../extract/opportunities.ts";
import { DURATION_MEDIANS } from "../../domains/average.ts";
import { renderRawNotes } from "../../notes/raw-notes.ts";
import { loadRun } from "../../render/render-run.ts";

/** The measures decision 853 typed hours. */
const HOURS_MEASURES = ["lead.median_response_hours", "survey.admin_hours", "survey.rekeying_hours", "survey.hours_lost"];

// What the engine concludes, held still while how it gets there changes
// (DECISIONS.md 341). A change made for memory or speed must leave every
// file here byte for byte the same. A change that means to move a finding,
// a metric or the raw notes updates these, and says why in its commit.

// Decision 712 moved the recorded run's findings.json, metrics.json and raw-notes.md: 706's sentence names its period from
// the day the stage history starts (5 November 2024, not 31 October), and 703's variant table counts no closing-out
// moves (none of the synthetic org's 45 came within a day of its close). Both rows are stored, not served. The
// generated org's files didn't move. The earlier hashes below are each decision's own, taken from this run.
// Decision 726 moved both runs' findings.json and raw-notes.md: int.api-usage, version 3, raises a daily allowance only
// from 95% used, and the async Apex trap moved from 88% to 96% so it still fires, medium as before. metrics.json and
// scores.json didn't move. Each earlier decision's findings.json hash below was taken again from this run.
// Decision 775 moved both runs' metrics.json and raw-notes.md, and only those: three metric texts no longer end in a
// pointer to our own notes ("(QUESTIONS.md 3)", "(QUESTIONS.md)"). Each earlier decision's metrics.json hash below was
// taken again from this run; no findings.json, scores.json or other hash moved.
// Decision 781 moved both runs' findings.json, metrics.json, scores.json, action-lists.json and raw-notes.md: the
// lead journey, the case status paths, the areas' own reasons and stuck-in-stage version 4 with its list for review
// are the engine now, not switches. Every hash below, the earlier decisions' too, was taken again from this run.
// Decision 827 moved both runs' raw-notes.md, and only that: the API-only step describes PermissionSet before its two
// queries, so each run makes one more API call (178 to 179 on the recorded run), which the notes count. No finding,
// metric, score or other file moved.
// Decision 844 moved both runs' metrics.json, and only that: three places keep an average beside a stage's or a
// quarter's median, only on the part a page prints and only where 709's rule shows it (DECISIONS.md 847). With them
// taken out, metrics.json is as before 844. raw-notes.md doesn't print a part's average, so it never moved.
// Decision 853 moved both runs' metrics.json and raw-notes.md, and only those: a lead's first response is typed hours
// and keeps its average (the stat mean) by 709's rule, so its raw notes heading says "hours" and its detail line gives
// the mean. With the unit put back to count and the mean taken out, metrics.json is as before 853 (BEFORE_853).
// Decision 879 moved both runs' metrics.json and raw-notes.md, and only those: a count of 0 below the calibrated minimum
// reads "There are no <things>, which is below the calibrated minimum of 20" (three deal size points on the recorded run,
// the slipped deals' reason on the generated one). Every metrics.json and raw-notes.md hash below, the earlier decisions'
// too, was taken again from this run; no findings.json, scores.json or other hash moved.
// Decision 898 moved both runs' metrics.json and raw-notes.md, and only those: a too-few reason names the set it counted,
// and the one such reason these runs hold is the quarterly sales cycle's point, "won deals with a sales cycle we can
// measure" where it said "won deals" (one point on the recorded run at 0, two on the generated one at 19 and 6). Every
// metrics.json and raw-notes.md hash below, the earlier decisions' too, was taken again from this run; no findings.json,
// scores.json or other hash moved.
// Its second part moved both runs' findings.json and raw-notes.md, and only those: the pass and issue sentences of
// lead.conversion-by-source, lead.no-first-response, utl.unused-reports and act.deals-without-activity name the set
// their share is of, in the words of their too-few reasons (each finding's summary, its fix prompt, and its marks'
// offsets and text hashes). Every findings.json and raw-notes.md hash below, the earlier decisions' too, was taken again.
// decision 924: spans dropped from 6 marks (recorded) and 5 (generated); texts unchanged (findings.json: recorded bbfb4faea4dd3691 -> e3a19c446f5dc7b2, generated 753a9c4e0579c41b -> 7cf18f4765c26de3).
const GOLDEN: Record<string, Record<string, string>> = {
  recorded: { "findings.json": "e3a19c446f5dc7b2", "metrics.json": "368ac42e23b6952d", "scores.json": "40b8f071a87dab6c", "manual-steps.json": "c4daf1ca86584a33", "action-lists.json": "6106519e281c82ce", "raw-notes.md": "f52a87577c94ddcb", "handbook.json": "64dcafcf493eef42" },
  generated: { "findings.json": "7cf18f4765c26de3", "metrics.json": "a5285e0a11968ffe", "scores.json": "c9421c594040f3de", "manual-steps.json": "15ae87c4fd76d7b6", "action-lists.json": "e125ff977e0093bc", "raw-notes.md": "4513328b33faac46", "handbook.json": "23c075e2337e23a8" },
};

// Before decision 853 typed the four hours measures hours: metrics.json and raw-notes.md as they were.
const BEFORE_853: Record<string, { "metrics.json": string; "raw-notes.md": string }> = {
  recorded: { "metrics.json": "0e9233a2f03b4dfe", "raw-notes.md": "7c664b4ad0f332d6" },
  generated: { "metrics.json": "7e1975faeccff404", "raw-notes.md": "3505823a151c430f" },
};

// findings.json before decision 714 put a difficulty on each issue: that key is all that moved it, and nothing else moved.
// decision 924: spans dropped from 6 marks; texts unchanged (recorded before 714: cfcd5d33ea25f50a -> 2e856089e97da145).
const BEFORE_714: Record<string, string> = { recorded: "2e856089e97da145", generated: "998e50194fd092df" };

// Before decision 844 kept an average beside the printed parts of three places: with those taken out, metrics.json
// hashes as it did. No other file moved.
const BEFORE_844: Record<string, { "metrics.json": string }> = {
  recorded: { "metrics.json": "2afdbd07bbb7adec" },
  generated: { "metrics.json": "e93899469ee9a883" },
};

// Before decision 709 kept each duration's average beside its median: with the stat taken out, metrics.json hashes as
// it did. findings.json and scores.json never moved; raw-notes.md gains the stat in each measure's detail line.
const BEFORE_709: Record<string, { "metrics.json": string }> = {
  recorded: { "metrics.json": "1702ab5878608bf9" },
  generated: { "metrics.json": "1e771fac80ac6c81" },
};

// Before decision 706 added the stage probabilities' finding and metric, and its stage read named the probability field:
// with those taken out, and the stage read's evidence naming the query as it was, findings.json and metrics.json hash
// as they did. raw-notes.md gains their sections and the counts they add to. Nothing else moved.
// decision 924: spans dropped from 6 marks; texts unchanged (recorded before 706: 1ee3d9e1c79fd29a -> a7e731cbcbcd02c0).
const BEFORE_706: Record<string, { "findings.json": string; "metrics.json": string }> = {
  recorded: { "findings.json": "a7e731cbcbcd02c0", "metrics.json": "1479f1c5603052b7" },
  // decision 924: spans dropped from 5 marks; texts unchanged (generated before 706: de10b45eeb241e01 -> eaf9019b7382a662).
  generated: { "findings.json": "eaf9019b7382a662", "metrics.json": "56591ea9f8a0e1a8" },
};

// Before decision 703 added the path insights' findings and the variant table's metric: with those taken out,
// findings.json and metrics.json hash as they did. raw-notes.md gains their sections and the two counts they add to.
const BEFORE_703: Record<string, { "findings.json": string; "metrics.json": string }> = {
  // decision 924: spans dropped from 6 marks; texts unchanged (recorded before 703: dcf7631529ae2747 -> 718709494bfb71bb).
  recorded: { "findings.json": "718709494bfb71bb", "metrics.json": "6dd75909fb631503" },
  // decision 924: spans dropped from 5 marks; texts unchanged (generated before 703: f9e8307f31044350 -> 976d3e10133dbc4a).
  generated: { "findings.json": "976d3e10133dbc4a", "metrics.json": "cf3d4847b6e529c1" },
};

// findings.json before decisions 628 and 636 added each issue's hours to fix, time band, fix complexity and fix prompt.
// Those two keys are all that moved it: with them taken out it hashes as it did.
const BEFORE_628: Record<string, string> = { recorded: "a55ac1aa0d54b01d", generated: "20ce8ba29d534989" };

// findings.json before decision 655 marked the org's words in each finding's sentences: the key it added is all that moved it.
const BEFORE_655: Record<string, string> = { recorded: "913eb861648eb7b2", generated: "e5320b6ce9b92c55" };

// findings.json before decision 663 marked the value's reason and assumptions and the hours' basis: those three keys of the marks are all that moved it.
// decision 924: spans dropped from 3 marks; texts unchanged (recorded before 663: 1797f724d91eae7f -> c3725118bbdc131d).
// decision 924: spans dropped from 3 marks; texts unchanged (generated before 663: 1846e42d4e6e3089 -> 621cbbce1bab4d9f).
const BEFORE_663: Record<string, string> = { recorded: "c3725118bbdc131d", generated: "621cbbce1bab4d9f" };

// findings.json before decision 672 marked the org's words in each issue's fix prompt: that key of the marks is all that moved it.
// decision 924: spans dropped from 3 marks; texts unchanged (recorded before 672: 10f4902f99b92d79 -> 1040e17505fe2676).
// decision 924: spans dropped from 3 marks; texts unchanged (generated before 672: 964d19cfcc10f92a -> a91ffa082f30adad).
const BEFORE_672: Record<string, string> = { recorded: "1040e17505fe2676", generated: "a91ffa082f30adad" };

const recordedDir = async () => (await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES })).dir;
const generatedDir = async () =>
  (await runHealthCheck({ provider: syntheticProvider, connectedUser: CONNECTED_USER, calibration: loadCalibration(), answers: loadAnswers(), modules: ALL_MODULES, outDir: tempDir(), now: new Date(AS_OF), transport: new Simulator({ records: buildScaleOrg(scaled(FIVE_HUNDRED_USERS, 0.005)), pageSize: 2000 }) })).dir;
const recorded = async () => fingerprint(await recordedDir());
const generated = async () => fingerprint(await generatedDir());

/** The run's metrics.json with decision 844's averages taken out: each segment's and series point's. */
function withoutPartAverages(dir: string): void {
  const path = join(dir, "metrics.json");
  type Part = { mean?: number };
  const metrics = (JSON.parse(readFileSync(path, "utf8")) as Array<{ id: string; stats?: Record<string, number>; segments?: Part[]; series?: Part[] }>).map((m) => {
    const out: typeof m = { ...m };
    if (m.segments) out.segments = m.segments.map(({ mean: _m, ...s }) => s);
    if (m.series) out.series = m.series.map(({ mean: _m, ...p }) => p);
    return out;
  });
  writeFileSync(path, `${JSON.stringify(metrics, null, 2)}\n`);
}

/** The run's metrics.json as before decision 853: the hours measures back to count, with no average kept. */
function withoutHours(dir: string): void {
  const path = join(dir, "metrics.json");
  const metrics = (JSON.parse(readFileSync(path, "utf8")) as Array<{ id: string; unit: string; stats?: Record<string, number> }>).map((m) => {
    if (!HOURS_MEASURES.includes(m.id)) return m;
    const { mean: _m, ...stats } = m.stats ?? {};
    return { ...m, unit: "count", ...(m.stats ? { stats } : {}) };
  });
  writeFileSync(path, `${JSON.stringify(metrics, null, 2)}\n`);
}

/** The run's raw-notes.md written again from the run folder's files, as the run writes it from its output. */
function rewriteRawNotes(dir: string): void {
  const { input, pseudonyms } = loadRun(dir, { baseline: false });
  const { run, calibration, findings, metrics, manualSteps, scores, facts } = input;
  writeFileSync(join(dir, "raw-notes.md"), renderRawNotes({ run, calibration, findings, metrics, manualSteps, scores, facts, pseudonyms }));
}

/** The run's metrics.json with decision 709's average taken out of each duration's stats, and 844's and 853's after it. */
function withoutAverages(dir: string): void {
  withoutHours(dir);
  withoutPartAverages(dir);
  const path = join(dir, "metrics.json");
  const metrics = (JSON.parse(readFileSync(path, "utf8")) as Array<{ id: string; stats?: Record<string, number> }>).map((m) => {
    if (!m.stats || !DURATION_MEDIANS.has(m.id)) return m;
    const { mean: _m, ...stats } = m.stats;
    return { ...m, stats };
  });
  writeFileSync(path, `${JSON.stringify(metrics, null, 2)}\n`);
}

/** The run's findings.json with decision 714's difficulty taken out of every finding. */
function withoutDifficulty(dir: string): void {
  const path = join(dir, "findings.json");
  const findings = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown>>).map(({ difficulty: _d, ...rest }) => rest);
  writeFileSync(path, `${JSON.stringify(findings, null, 2)}\n`);
}

/** The run's findings.json and metrics.json with decision 706's finding and metric taken out, its stage read named as before it, and 709's averages and 714's difficulty before them. */
function withoutProbabilities(dir: string): void {
  withoutDifficulty(dir);
  withoutAverages(dir);
  for (const [file, ours] of [["findings.json", (x: Record<string, unknown>) => x.ruleId === "pipe.probability-vs-reality"], ["metrics.json", (x: Record<string, unknown>) => x.id === "historic.stage_probability_vs_won"]] as const) {
    const path = join(dir, file);
    const rows = (JSON.parse(readFileSync(path, "utf8").replaceAll(ENGINE_STAGES_SOQL, STAGES_SOQL)) as Array<Record<string, unknown>>).filter((x) => !ours(x));
    writeFileSync(path, `${JSON.stringify(rows, null, 2)}\n`);
  }
}

/** The run's findings.json and metrics.json with decision 703's findings and metric taken out, and 706's before them, written as the run writes them. */
function withoutPaths(dir: string): void {
  withoutProbabilities(dir);
  for (const [file, ours] of [["findings.json", (x: Record<string, unknown>) => x.ruleId === "pipe.path-insights"], ["metrics.json", (x: Record<string, unknown>) => x.id === "historic.path_variants"]] as const) {
    const path = join(dir, file);
    const rows = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown>>).filter((x) => !ours(x));
    writeFileSync(path, `${JSON.stringify(rows, null, 2)}\n`);
  }
}

/** The run's findings.json with every finding's hours and prompt taken out, and the later marks (655), written as the run writes it. */
function withoutFixFields(dir: string): void {
  const path = join(dir, "findings.json");
  const findings = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown>>).map(({ effortHours: _h, timeBand: _b, fixComplexity: _c, fixPrompt: _p, orgWords: _w, ...rest }) => rest);
  writeFileSync(path, `${JSON.stringify(findings, null, 2)}\n`);
}

/** The run's findings.json with only decision 655's marks taken out. */
function withoutOrgWords(dir: string): void {
  const path = join(dir, "findings.json");
  const findings = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown>>).map(({ orgWords: _w, ...rest }) => rest);
  writeFileSync(path, `${JSON.stringify(findings, null, 2)}\n`);
}

/** The run's findings.json with only decision 672's marks taken out. */
function withoutPromptMarks(dir: string): void {
  const path = join(dir, "findings.json");
  const findings = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown> & { orgWords?: Record<string, unknown> }>).map(({ orgWords, ...rest }) => {
    if (!orgWords) return rest;
    const { fixPrompt: _p, ...earlier } = orgWords;
    return Object.keys(earlier).length > 0 ? { ...rest, orgWords: earlier } : rest;
  });
  writeFileSync(path, `${JSON.stringify(findings, null, 2)}\n`);
}

/** The run's findings.json with decision 663's marks, and the later 672's, taken out. */
function withoutLaterMarks(dir: string): void {
  const path = join(dir, "findings.json");
  const findings = (JSON.parse(readFileSync(path, "utf8")) as Array<Record<string, unknown> & { orgWords?: Record<string, unknown> }>).map(({ orgWords, ...rest }) => {
    if (!orgWords) return rest;
    const { valueReason: _r, valueAssumptions: _a, hoursBasis: _h, fixPrompt: _p, ...earlier } = orgWords;
    return Object.keys(earlier).length > 0 ? { ...rest, orgWords: earlier } : rest;
  });
  writeFileSync(path, `${JSON.stringify(findings, null, 2)}\n`);
}

test("the synthetic org's findings, metrics, scores, action lists, raw notes and handbook are as they were", async () => {
  assert.deepEqual(await recorded(), GOLDEN.recorded);
});

// On the recorded run alone, before any generated run in this process (decision 655's store, as above); the generated
// org's findings.json is held without the difficulty by the 628 and 655 tests below.
test("decision 714 moved findings.json by the difficulty alone: without it it is as it was, and nothing else moved", async () => {
  const dir = await recordedDir();
  const issues = (JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ status: string; difficulty?: unknown }>).filter((f) => f.status === "issue");
  assert.ok(issues.length > 0 && issues.every((f) => f.difficulty));
  withoutDifficulty(dir);
  assert.deepEqual(fingerprint(dir), { ...GOLDEN.recorded, "findings.json": BEFORE_714.recorded });
});

// Before any generated run in this process: a sentence another run quoted with org words reads as unknown in a later one
// (the safe side of decision 655's store), which moves an earlier mark, so the earlier marks are compared on a first run.
test("decisions 663 and 672 moved findings.json by the value, hours and fix prompt marks alone: without them it is as it was, and nothing else moved", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ orgWords?: { valueAssumptions?: unknown; hoursBasis?: unknown } }>;
    assert.ok(findings.some((f) => f.orgWords?.valueAssumptions) && findings.some((f) => f.orgWords?.hoursBasis), name);
    // Decision 672 moved it by the fix prompts' marks alone, on every issue: without them it is as it was before 672.
    const prompts = (findings as Array<{ fixPrompt?: string; orgWords?: { fixPrompt?: unknown } }>).filter((f) => f.fixPrompt);
    assert.ok(prompts.length > 0 && prompts.every((f) => f.orgWords?.fixPrompt), `${name}: every prompt marked`);
    // Decision 706's finding and measure taken out alone, on a first run: findings.json and metrics.json are as before it.
    assert.ok(findings.length > 0 && JSON.stringify(findings).includes("pipe.probability-vs-reality"), name);
    withoutProbabilities(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_706[name] }, `${name} before 706`);
    // Decision 703's findings and measure taken out too: findings.json and metrics.json are as before it.
    withoutPaths(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name] }, `${name} before 703`);
    withoutPromptMarks(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name], "findings.json": BEFORE_672[name] }, `${name} before 672`);
    withoutLaterMarks(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name], "findings.json": BEFORE_663[name] }, name);
  }
});

test("decision 709 moved metrics.json by the averages alone: without them it is as it was, and scores never moved", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const metrics = JSON.parse(readFileSync(join(dir, "metrics.json"), "utf8")) as Array<{ id: string; stats?: Record<string, number> }>;
    assert.ok(metrics.some((m) => typeof m.stats?.mean === "number"), name);
    withoutAverages(dir);
    // findings.json is held by the golden tests either side, each on a first run: a run after a generated one reads
    // some org-word marks as unknown (decision 655's store), so it isn't compared here.
    const { "findings.json": _f, ...rest } = fingerprint(dir);
    const { "findings.json": _g, ...expected }: Record<string, string> = { ...GOLDEN[name], ...BEFORE_709[name] };
    assert.deepEqual(rest, expected, name);
  }
});

test("decision 844 moved metrics.json by its averages alone: without them it is as it was", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const metrics = JSON.parse(readFileSync(join(dir, "metrics.json"), "utf8")) as Array<{ id: string; segments?: Array<{ mean?: number }>; series?: Array<{ mean?: number }> }>;
    assert.ok(metrics.some((m) => [...(m.segments ?? []), ...(m.series ?? [])].some((p) => typeof p.mean === "number")), name);
    // BEFORE_844 was taken before decision 853, so 853's change is taken out too.
    withoutHours(dir);
    withoutPartAverages(dir);
    const { "findings.json": _f, ...rest } = fingerprint(dir);
    const { "findings.json": _g, ...expected }: Record<string, string> = { ...GOLDEN[name], ...BEFORE_844[name] };
    assert.deepEqual(rest, expected, name);
  }
});

test("decision 853 moved metrics.json and raw-notes.md by the hours measures' unit and average alone: without them both are as they were", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const metrics = JSON.parse(readFileSync(join(dir, "metrics.json"), "utf8")) as Array<{ id: string; unit: string; stats?: Record<string, number> }>;
    const lead = metrics.find((m) => m.id === "lead.median_response_hours");
    assert.equal(lead?.unit, "hours", name);
    assert.equal(typeof lead?.stats?.mean, "number", name);
    // The raw notes written again from the folder's files are the run's own, byte for byte, so the rewrite below shows only what the metrics change.
    rewriteRawNotes(dir);
    assert.equal(fingerprint(dir)["raw-notes.md"], GOLDEN[name]!["raw-notes.md"], `${name}: the rewrite is the run's own notes`);
    // With 853 taken out of metrics.json and the notes written again from it, every file is as before 853.
    withoutHours(dir);
    rewriteRawNotes(dir);
    const { "findings.json": _f, ...rest } = fingerprint(dir);
    const { "findings.json": _g, ...expected }: Record<string, string> = { ...GOLDEN[name], ...BEFORE_853[name] };
    assert.deepEqual(rest, expected, name);
  }
});

test("a generated org's are too, read through Salesforce's paging", async () => {
  assert.deepEqual(await generated(), GOLDEN.generated);
});

test("decision 628 moved findings.json by the hours and prompts alone: without them it is as it was, and nothing else moved", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const issues = (JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ status: string; effortHours?: unknown; fixPrompt?: unknown }>).filter((f) => f.status === "issue");
    assert.ok(issues.length > 0 && issues.every((f) => f.effortHours && f.fixPrompt), name);
    withoutPaths(dir);
    withoutFixFields(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name], "findings.json": BEFORE_628[name] }, name);
  }
});

test("decision 655 moved findings.json by the org-word marks alone: without them it is as it was, and nothing else moved", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ orgWords?: unknown }>;
    assert.ok(findings.some((f) => f.orgWords), name);
    withoutPaths(dir);
    withoutOrgWords(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name], "findings.json": BEFORE_655[name] }, name);
  }
});

// Last, so no earlier test reads a run after it: with its findings and measure taken out, and every finding's marks
// (which a run after a generated one reads as unknown, the safe side of decision 655's store), it is as before 655.
test("decision 703 added the path insights and the variant table alone: without them findings.json and metrics.json are as they were, and nothing else but the raw notes moved", async () => {
  for (const [name, dir] of [["recorded", await recordedDir()], ["generated", await generatedDir()]] as const) {
    const findings = JSON.parse(readFileSync(join(dir, "findings.json"), "utf8")) as Array<{ ruleId: string }>;
    assert.ok(findings.some((f) => f.ruleId === "pipe.path-insights"), name);
    withoutPaths(dir);
    withoutOrgWords(dir);
    assert.deepEqual(fingerprint(dir), { ...GOLDEN[name], ...BEFORE_703[name], "findings.json": BEFORE_655[name] }, name);
  }
});
