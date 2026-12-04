import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest, digestDataset, digestTextsAt, marksOf, probabilityDataset, settleProbability, untraced, type CheckedDigest } from "../checked.ts";
import { saidNumbers } from "../paths.ts";
import { cutSummary, digestProbability, notStatedKind, PROBABILITY_STEPS, probabilityWords, unlockOf, type ProbabilitySteps } from "../probability.ts";
import { PROBABILITY_RULE } from "../../domains/historic-pipeline/probability/index.ts";
import { rewordFinding } from "../../engine/automatic-words.ts";
import { NAMED_VALUES_FILE, NOT_FIGURES_FILE } from "../../engine/named.ts";
import { textSha256 } from "../../engine/org-words.ts";
import { buildReport, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { MASK } from "../../render/repair.ts";
import { DIGEST_KEYS, PROBABILITY_NOT_STATED, type RunDigest } from "../../schemas/digest.ts";
import type { Calibration, Finding } from "../../schemas/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { checkSections, decideRelease } from "../../worker/release.ts";
import { existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { deals, EARLY, openDeals, probabilityAnalysis, probabilityFinding, real, strictMadeHere, small, USUAL, type Options, type Spec } from "./probability-orgs.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";

// The digest's probability block (DECISIONS.md 845): the rule's one finding
// (706) cut into a sentence per stage, served only on a check made by code, and
// settled apart as the paths block is (758), so a run with it is released or
// held exactly as without it, with the same masks, unmatched and unmarked. Each
// finding here is the real rule's, made from deals built by hand
// (probability-orgs.ts), put in place of the synthetic org's own in an automatic
// run's stored findings; the rule's own file and tests are unchanged.

const MADE_AT = "2026-12-02T09:00:00.000Z";
const automaticDir = (await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() })).dir;
const automatic = loadWithStrict(automaticDir);
const consultant = loadWithStrict((await runFromRecording({ answers: loadAnswers() })).dir);
type Loaded = typeof automatic;

const [A, , , D] = USUAL as [string, string, string, string];
const SET = { Prospecting: 66, Discovery: 66, Proposal: 66, Negotiation: 90 };

/** The run's input with this finding in place of the rule's own. */
const withOurs = (f: Finding | null, l: Loaded = automatic): ReportInput => ({ ...l.input, findings: [...l.input.findings.filter((x) => x.ruleId !== PROBABILITY_RULE), ...(f ? [f] : [])] });
const noBlock = (i: ReportInput): BuiltReport => ({ ...buildReport(i), probabilityInsights: undefined });
const check = (input: ReportInput, l: Loaded = automatic, build?: (i: ReportInput) => BuiltReport): CheckedDigest =>
  checkedDigest({ input, pseudonyms: l.pseudonyms, inventory: null, madeAt: MADE_AT, ...(build ? { build } : {}), ...strictOf(l, input) });

/**
 * What the worker would give the strict trace (909): the run folder's named values and not-figures, and for a finding
 * made here in place of the run's own, the values its analysis named. The run's own finding keeps the folder's.
 */
const strictOf = (l: Loaded, input: ReportInput = l.input) => {
  const here = strictMadeHere();
  const own = new Map(l.input.findings.map((f) => [f.id, f.summary]));
  const madeHere = input.findings.filter((f) => f.ruleId === PROBABILITY_RULE && own.get(f.id) !== f.summary && here.named[f.id]).map((f) => f.id);
  return {
    named: { ...l.strict.named, ...Object.fromEntries(madeHere.map((id) => [id, here.named[id]!])) },
    notFigures: { ...l.strict.notFigures, ...Object.fromEntries(madeHere.filter((id) => here.notFigures[id]).map((id) => [id, here.notFigures[id]!])) },
  };
};

/** The counts a hold is decided on, the hold, and the digest apart from `probability`: the same with the block as without it. */
function assertSameAsWithout(c: CheckedDigest, w: CheckedDigest, what: string): void {
  const counts = (x: CheckedDigest) => ({ masks: x.masks, unmatched: x.unmatched, unmarked: x.unmarked, held: x.held, readinessWithheld: x.readinessWithheld, pathsWithheld: x.pathsWithheld });
  assert.deepEqual(counts(c), counts(w), what);
  const { probability: _p, ...rest } = c.digest ?? {};
  assert.deepEqual(c.digest ? rest : null, w.digest, what);
  assert.equal(w.probabilityWithheld, undefined, what);
  assert.equal(w.digest?.probability, undefined, what);
}

const keysOf = (value: unknown): string[] =>
  Array.isArray(value) ? value.flatMap(keysOf) : value && typeof value === "object" ? Object.entries(value).flatMap(([k, v]) => [k, ...(k === "alsoFor" ? [] : keysOf(v))]) : [];

/** Every served sentence's figures are exactly its numbers, in order; every text of the block is marked; every key is the schema's. */
function assertWellFormed(d: RunDigest): void {
  for (const k of keysOf(d)) assert.ok(DIGEST_KEYS.has(k), `${k} isn't in DIGEST_KEYS`);
  const p = d.probability;
  if (!p) return;
  for (const t of digestTextsAt(d).filter((x) => x.path.startsWith("probability."))) assert.ok(marksOf(d, t), `${t.path} unmarked`);
  p.stages.forEach((s) => {
    if (s.sentence === MASK) return void assert.equal(s.figures, undefined);
    // A stage's figures are its own sentence's numbers and nothing else: the note names none (849).
    assert.deepEqual(saidNumbers(s.sentence, s.orgWords?.sentence?.orgWords ?? []), (s.figures ?? []).map((x) => x.value), s.sentence);
    assert.deepEqual(s.orgWords?.stage, { orgWordsMarked: true, orgWords: [{ start: 0, end: s.stage.length }] });
    assert.equal(s.sentence.slice(0, s.stage.length), s.stage);
  });
}

/** The automatic run with this finding: released, the block well formed and its texts all served, and every count as without it. */
function served(f: Finding, what: string, withheld = 0): NonNullable<RunDigest["probability"]> {
  const input = withOurs(f);
  const c = check(input);
  assertSameAsWithout(c, check(input, automatic, noBlock), what);
  assert.deepEqual({ held: c.held, unmarked: c.unmarked, unmatched: c.unmatched, withheld: c.probabilityWithheld }, { held: null, unmarked: 0, unmatched: 0, withheld }, what);
  assertWellFormed(c.digest!);
  const set = probabilityDataset(buildReport(input), digestDataset(buildReport(input), automatic.pseudonyms));
  assert.deepEqual(untraced({ ...c.digest!, findings: [], metrics: [], readiness: undefined, paths: undefined } as unknown as RunDigest, set), [], what);
  return c.digest!.probability!;
}

const names = (p: NonNullable<RunDigest["probability"]>, i = 0) => (p.stages[i]!.figures ?? []).map((x) => x.name);

// ─── Each sentence and groups form, through the real rule ───────────────────

describe("each stage's sentence, cut from the summary with its figures named (DECISIONS.md 845)", () => {
  test("none still open, set higher, no way to split: the probability, the closed and the won share", () => {
    const f = probabilityFinding(deals(100, USUAL, 66), { calibration: real, probabilities: SET });
    const p = served(f, "open 0");
    assert.equal(p.stages.length, 1);
    assert.deepEqual([p.stages[0]!.stage, p.stages[0]!.direction], [D, "set_higher"]);
    assert.deepEqual(names(p), ["probability", "closed", "wonShare"]);
    assert.deepEqual(p.stages[0]!.figures!.map((x) => x.value), [90, 100, 66]);
    assert.match(p.stages[0]!.sentence, / We couldn't check this within groups: [^.]+\.$/);
    assert.equal(p.headline!.text, f.title);
    assert.equal(p.note, "This compares each setting with what happened to the deals that reached the stage; it doesn't say why they differ.");
    assert.equal(p.recommendation, f.recommendation);
    assert.equal(p.confidence, f.confidence);
    assert.equal(p.findingId, f.id);
    assert.equal(p.named, 1);
    assert.equal(p.notStated, undefined);
    // The sentences and the note put back together are the summary, word for word.
    assert.equal([...p.stages.map((s) => s.sentence), p.note].join(" "), f.summary);
  });

  test("one still open: the deals in the period, 1 open, the share and the other closed", () => {
    const f = probabilityFinding([...deals(100, USUAL, 66), ...openDeals(1, EARLY)], { calibration: real, probabilities: SET });
    const p = served(f, "open 1");
    assert.match(p.stages[0]!.sentence, /Of the 101 deals that reached it between [^,]+, 1 is still open and 66% of the other 100 were won/);
    assert.deepEqual(p.stages[0]!.figures!.map((x) => [x.name, x.value]), [["probability", 90], ["reachedInPeriod", 101], ["open", 1], ["wonShare", 66], ["closed", 100]]);
  });

  test("several still open: the same names, with the count of open said", () => {
    const f = probabilityFinding([...deals(200, USUAL, 132), ...openDeals(5, EARLY)], { calibration: real, probabilities: SET });
    const p = served(f, "open 5");
    assert.match(p.stages[0]!.sentence, /, 5 are still open and /);
    assert.deepEqual(names(p), ["probability", "reachedInPeriod", "open", "wonShare", "closed"]);
    assert.deepEqual(p.stages[0]!.figures!.slice(1, 3).map((x) => x.value), [205, 5]);
  });

  test("set lower", () => {
    const p = served(probabilityFinding(deals(100, USUAL, 66), { calibration: real, probabilities: { ...SET, Negotiation: 40 } }), "lower");
    assert.equal(p.stages[0]!.direction, "set_lower");
    assert.match(p.stages[0]!.sentence, /so in that period it was set lower than what happened\./);
  });

  test("two stages, each in its own direction, in Salesforce's stage order", () => {
    const f = probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 } });
    const p = served(f, "mixed");
    assert.deepEqual(p.stages.map((s) => [s.stage, s.direction]), [[A, "set_lower"], [D, "set_higher"]]);
    assert.equal(p.named, 2);
    assert.equal(p.headline!.text, "The probabilities on 2 stages in Salesforce were higher or lower than how often their deals were won");
    assert.equal([...p.stages.map((s) => s.sentence), p.note].join(" "), f.summary);
  });

  const groups: Array<[string, Spec[], Record<string, number>, RegExp, Array<[string, number]>]> = [
    ["every group, in each of the ways", [...deals(50, USUAL, 33, { segment: "X" }), ...deals(50, USUAL, 33, { segment: "Y" })], SET, / in every group we could compare, in each of the 2 ways /, [["ways", 2]]],
    ["most groups, in each of the ways", [...deals(80, USUAL, 52, { segment: "X", owner: 0 }), ...deals(80, USUAL, 52, { segment: "Y", owner: 1 }), ...deals(40, USUAL, 39, { segment: "X", owner: 2 })], { ...SET, Prospecting: 76, Discovery: 76, Proposal: 76 }, / in most groups, in each of the 4 ways /, [["ways", 4]]],
    ["most groups in some of the ways", [...deals(70, USUAL, 45, { segment: "X", owner: 0 }), ...deals(70, USUAL, 45, { segment: "Y", owner: 1 }), ...deals(35, USUAL, 34, { segment: "X", owner: 2 }), ...deals(35, USUAL, 34, { segment: "Y", owner: 3 })], { ...SET, Prospecting: 76, Discovery: 76, Proposal: 76 }, / in most groups in 3 of the 4 ways /, [["waysHeld", 3], ["ways", 4]]],
  ];
  for (const [name, specs, probabilities, said, tail] of groups) {
    test(`the groups sentence: ${name}`, () => {
      const p = served(probabilityFinding(specs, { calibration: real, probabilities }), name);
      assert.match(p.stages[0]!.sentence, said);
      assert.deepEqual(p.stages[0]!.figures!.slice(-tail.length).map((x) => [x.name, x.value]), tail);
    });
  }

  test("deals made before the stage history are left out, and the sentence says whose they are", () => {
    const f = probabilityFinding([...deals(100, USUAL, 66), ...deals(10, USUAL, 5, { late: 30 })], { calibration: real, probabilities: SET });
    const p = served(f, "left out");
    assert.match(p.stages[0]!.sentence, /^Negotiation is set to 90% in Salesforce\. Of the \d+ deals made since your stage history starts that reached it between /);
  });

  test("a stage named with our own words in it still cuts where the org's words end", () => {
    const odd = "Negotiation is set to 40% in Salesforce.";
    const f = probabilityFinding(deals(100, USUAL, 50), { calibration: real, rename: [D, odd], probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, [odd]: 80 } });
    const p = served(f, "odd name");
    assert.deepEqual(p.stages.map((s) => s.stage), [A, odd]);
    assert.ok(p.stages[1]!.sentence.startsWith(`${odd} is set to 80% in Salesforce. `));
    assert.equal(p.stages[1]!.figures![0]!.value, 80);
    assert.equal([...p.stages.map((s) => s.sentence), p.note].join(" "), f.summary);
  });
});

// ─── Nothing out of line, and not measurable ─────────────────────────────────

const UNLOCKS = {
  stages_not_mapped: "Tell us what those stages mean, and your next health check can compare each stage's probability with how often its deals are won.",
  too_many_open: "This can fill in as those deals close.",
  too_few_won_and_lost: "A stage needs enough deals that reached it and have since closed, some won and some lost. It can fill in as more of them close.",
};
const usual = deals(20, USUAL, 12);
/** 20 deals, 2 won, the org's only stage history, entering every stage from `start` and closing `hours` later (886). */
const planted = (start: string, hours: number): Spec[] =>
  deals(20, USUAL, 2).map((d, i) => {
    const at = Date.parse(start) + i * 60_000;
    return { ...d, at, enter: USUAL.map((_, k) => at + k * 1000), closedAt: at + hours * 3_600_000 };
  });
/** History from 01:00 UTC on the check's own day, closing 10 hours later: a lag of 1 day, and no period. */
const recent = planted("2026-10-31T01:00:00Z", 10);
/** History from the day before, closing 25 hours later: a lag of 2 days, and no period. */
const dayBefore = planted("2026-10-30T09:00:00Z", 25);
/** `n` deals along `path`, `won` won, made at `at` a second apart, entering each stage `enter` after, closing `close` hours after (null: open). */
const mk = (n: number, won: number, path: string[], at: number, enter: number[], close: number | null): Spec[] =>
  deals(n, path, won).map((d, i) => ({ ...d, at: at + i * 1000, enter: enter.map((o) => at + i * 1000 + o), closedAt: close === null ? null : at + i * 1000 + close * 3_600_000 }));
const AT29 = Date.parse("2026-10-29T09:00:00Z");
/** Case A of 890's review: 20 closed after 50 hours, 100 still open. */
const caseA = [...mk(20, 10, USUAL, AT29, [0, 1000, 2000, 3000], 50), ...mk(100, 0, USUAL, AT29 + 3_600_000, [0, 1000, 2000, 3000], null)];
/** Case C: Prospecting held back (10 won, 30 lost closed), the later stages with a period and none won. */
const caseC = [...mk(20, 0, USUAL, AT29, [0, 3_600_000, 3_601_000, 3_602_000], 3), ...mk(20, 10, [USUAL[0]!], AT29, [0], 50)];
const RECENT_REASON = "Stage history begins on 31 October 2026. That is not yet long enough to compare stages: we only count deals that have had time to close since they reached a stage, and how long that takes is not yet known. Later checks will measure deals from that day.";
const RECENT_UNLOCK = "We need stage history that goes back further than the time deals take to close; it begins on 31 October 2026.";
/** `unmarked`: the engine's reason quotes the read's own failure and carries no marks, so it is withheld (rule 10), as it is everywhere it has none. */
type Reasoned = { kind: (typeof PROBABILITY_NOT_STATED)[number]; specs: Spec[]; options: Options; reason: RegExp; unlock?: string | RegExp; unmarked?: true; automaticOnly?: true };
/**
 * A stage with no meaning that the org's settings were read and the calibration names: an automatic calibration's
 * reading from its name, set aside because this run's settings don't hold it (cohort.ts stageMap). Only an automatic
 * run's calibration is read that way, and a stage neither names is one the org no longer has (DECISIONS.md 910).
 */
const setAside: Calibration = { ...small, source: "org_settings", stages: [...small.stages, { name: "Mystery", category: "lost", from: "name" } as Calibration["stages"][number]] };
const REASONS: Array<[string, Reasoned]> = [
  ["the pass", { kind: "none_out_of_line", specs: deals(100, USUAL, 50), options: { calibration: real, probabilities: { Prospecting: 50, Discovery: 50, Proposal: 50, Negotiation: 50 } }, reason: /^None of the 4 stages we could test had a probability in Salesforce 10 points or more from how often the deals that reached it were won, beyond what chance could make of them\.$/ }],
  ["the pass with the too-open tail", { kind: "none_out_of_line", specs: [...deals(100, USUAL, 66), ...openDeals(10, EARLY, [D])], options: { calibration: real, probabilities: SET }, reason: /^None of the 3 stages we could test had .* For Negotiation, too many of the deals that reached it in its period are still open to say how often they are won\.$/ }],
  ["deals not read", { kind: "deals_not_read", specs: usual, options: { history: "unavailable" }, reason: /^OpportunityHistory couldn't be read: /, unmarked: true }],
  ["stage settings not read", { kind: "settings_not_read", specs: usual, options: { stages: "unavailable" }, reason: /^Salesforce's stage settings couldn't be read, so the probability set on each stage isn't known: /, unmarked: true }],
  ["the probability refused", { kind: "probability_refused", specs: usual, options: { stages: "no probabilities" }, reason: /^Salesforce didn't give us the probability set on each stage: / }],
  ["stages not mapped", { kind: "stages_not_mapped", specs: [...usual, ...deals(5, [A, "Mystery"], 0)], options: { calibration: setAside }, reason: /what these stages mean: Mystery\.$/, automaticOnly: true }],
  ["history not tracked", { kind: "history_not_tracked", specs: usual, options: { history: "none" }, reason: /^Stage history isn't tracked for these deals: none of the 20 deals / }],
  ["too few closed", { kind: "too_few_closed", specs: usual.slice(0, 4), options: {}, reason: /^4 closed deals with stage history is below (?:the calibrated|our) minimum of 5\.$/, unlock: "We need at least 5 closed deals with stage history to compare each stage's probability with what happened, and found 4." }],
  ["too few closed, made since the history starts", { kind: "too_few_closed", specs: [...deals(10, USUAL, 5, { late: 30 }), ...deals(4, USUAL, 2)], options: {}, reason: /^4 closed deals created since your stage history starts is below (?:the calibrated|our) minimum of 5\.$/, unlock: "We need at least 5 closed deals with stage history to compare each stage's probability with what happened, and found 4." }],
  ["no probability set", { kind: "no_probability_set", specs: usual, options: { probabilities: { Prospecting: null, Discovery: null, Proposal: null, Negotiation: null } }, reason: /^None of the open stages your closed deals reached has a probability set in Salesforce\.$/ }],
  ["too many open", { kind: "too_many_open", specs: [...deals(100, USUAL, 66), ...openDeals(10, EARLY)], options: { calibration: real, probabilities: SET }, reason: /^No open stage could be tested: too many of the deals that reached /, unlock: UNLOCKS.too_many_open }],
  ["too few won and lost", { kind: "too_few_won_and_lost", specs: deals(25, USUAL, 2), options: { calibration: real, probabilities: SET }, reason: /^No open stage could be tested: none with a probability set had enough deals /, unlock: UNLOCKS.too_few_won_and_lost }],
  ["stage history too recent", { kind: "history_too_recent", specs: recent, options: {}, reason: new RegExp(`^${RECENT_REASON.replace(/[.]/g, "\\.")}$`), unlock: RECENT_UNLOCK }],
  ["stage history too recent, from the day before", { kind: "history_too_recent", specs: dayBefore, options: {}, reason: new RegExp(`^${"Stage history begins on 30 October 2026. That is not yet long enough to compare stages: we only count deals that have had time to close since they reached a stage, and how long that takes is not yet known. Later checks will measure deals from that day.".replace(/[.]/g, "\\.")}$`), unlock: "We need stage history that goes back further than the time deals take to close; it begins on 30 October 2026." }],
  ["case A, young history with most deals open", { kind: "history_too_recent", specs: caseA, options: {}, reason: /^Stage history begins on 29 October 2026\. That is not yet long enough to compare stages: [^.]*\. Later checks will measure deals from that day\.$/, unlock: "We need stage history that goes back further than the time deals take to close; it begins on 29 October 2026." }],
  // The history leads, and the stages truly short of won deals are named after it: the kind is the history's (890).
  ["case C, mixed and none tested", { kind: "history_too_recent", specs: caseC, options: {}, reason: /^Stage history begins on 29 October 2026\. That is not yet long enough to compare stages: [^.]*\. Later checks will measure deals from that day\. Discovery, Proposal and Negotiation didn't have enough deals that reached them and have since closed to be tested: a stage needs 5 or more, with 5 won and 5 lost\.$/, unlock: "We need stage history that goes back further than the time deals take to close; it begins on 29 October 2026." }],
  // From the lag's 2 days before, the period is that one day: its deals are counted, and too few were won, which is true.
  ["stage history from the lag's days before", { kind: "too_few_won_and_lost", specs: planted("2026-10-29T09:00:00Z", 25), options: {}, reason: /^No open stage could be tested: none with a probability set had enough deals /, unlock: UNLOCKS.too_few_won_and_lost }],
];

/** Each number an unlock line says is one its reason says. */
const assertUnlockNumbers = (unlock: string, reason: string, what: string) => {
  const left = [...saidNumbers(reason)];
  for (const n of saidNumbers(unlock)) {
    const at = left.indexOf(n);
    assert.ok(at >= 0, `${what}: ${n} isn't in the reason`);
    left.splice(at, 1);
  }
};

describe("nothing out of line, or not measurable: the engine's reason, its kind, and only a true unlock (DECISIONS.md 845)", () => {
  for (const [name, r] of REASONS) {
    for (const words of r.automaticOnly ? (["automatic"] as const) : (["consultant", "automatic"] as const)) {
      test(`${name}, in ${words} words`, () => {
        const made = probabilityFinding(r.specs, r.options);
        const f = words === "automatic" ? rewordFinding(made) : made;
        const p = served(f, `${name} ${words}`, r.unmarked ? 1 : 0);
        if (r.unmarked) {
          // The kind is read before the guard and the check, so the console knows why, and shows no reason it can't vouch for.
          assert.deepEqual([p.notStated!.kind, p.notStated!.reason, p.notStated!.unlock], [r.kind, MASK, undefined]);
          const made = buildReport(withOurs(f)).probabilityInsights![0]!;
          assert.match(made.notMeasurableReason!, r.reason);
          assert.equal(made.orgWords?.notMeasurableReason, undefined);
          return;
        }
        assert.deepEqual([p.stages.length, p.headline, p.note, p.recommendation, p.confidence, p.named], [0, undefined, undefined, undefined, undefined, undefined]);
        assert.equal(p.notStated!.kind, r.kind);
        assert.match(p.notStated!.reason, r.reason);
        assert.equal(p.notStated!.reason, f.status === "not_measurable" ? f.notMeasurableReason : f.summary);
        if (r.kind === "stages_not_mapped") assert.match(p.notStated!.reason, words === "automatic" ? /^You haven't told us/ : /^The calibration doesn't say/);
        if (r.kind === "too_few_closed") assert.match(p.notStated!.reason, words === "automatic" ? /our minimum/ : /the calibrated minimum/);
        assert.equal(p.notStated!.unlock, r.unlock);
        if (p.notStated!.unlock) assertUnlockNumbers(p.notStated!.unlock, p.notStated!.reason, name);
        assert.deepEqual(p.notStated!.orgWords?.unlock, p.notStated!.unlock ? { orgWordsMarked: true, orgWords: [] } : undefined);
      });
    }
  }

  test("every kind has a reason the engine writes, but other; the other reason the rule can give is read alike", () => {
    assert.deepEqual(new Set(REASONS.map(([, r]) => r.kind)), new Set(PROBABILITY_NOT_STATED.filter((k) => k !== "other")));
    // The refusal for access, word for word as the rule writes it (probability/index.ts refusedReason).
    assert.equal(notStatedKind("Salesforce refused the connected user the probability set on each stage, so there's nothing to hold how often deals are won against."), "probability_refused");
    assert.equal(notStatedKind("Opportunities couldn't be read: the read was refused"), "deals_not_read");
    assert.equal(notStatedKind("Something we haven't met before."), "other");
    assert.equal(unlockOf("other", "Something we haven't met before."), undefined);
    // Telling us what a stage means is a consultant-led run's line alone: an automatic run's calibration is the org's settings (DECISIONS.md 910).
    assert.equal(unlockOf("stages_not_mapped", "The calibration doesn't say what these stages mean: Mystery."), UNLOCKS.stages_not_mapped);
    assert.equal(unlockOf("stages_not_mapped", "You haven't told us what these stages mean: Mystery."), undefined);
    for (const kind of PROBABILITY_NOT_STATED) if (!(kind in UNLOCKS) && kind !== "too_few_closed") assert.equal(unlockOf(kind, "4 closed deals with stage history is below our minimum of 5."), undefined, kind);
  });

  test("a reason the kinds don't know: other, no unlock, and held back unless its marks are current", () => {
    const made = probabilityFinding(usual, { history: "unavailable" });
    const f = { ...made, notMeasurableReason: "Something we haven't met before." };
    const input = withOurs(f);
    const c = check(input);
    assertSameAsWithout(c, check(input, automatic, noBlock), "other");
    assert.equal(c.digest!.probability!.notStated!.kind, "other");
    assert.equal(c.digest!.probability!.notStated!.unlock, undefined);
    // Its marks were made for another text, so it is withheld, and the run is not held for it.
    assert.deepEqual([c.digest!.probability!.notStated!.reason, c.probabilityWithheld, c.held], [MASK, 1, null]);
  });
});

// ─── What is withheld, and what never moves ──────────────────────────────────

describe("withheld, never guessed, and never a reason to hold (DECISIONS.md 845)", () => {
  const two = () => probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 } });

  test("a sentence whose numbers aren't the ones the facts name is withheld, and only that one", () => {
    const f = two();
    // The facts say 101 reached Negotiation; the sentence says 100. The marks are still current.
    const wrong = { ...f, facts: { ...f.facts, stage2Reached: f.facts.stage2Reached! + 1 } };
    const input = withOurs(wrong);
    const c = check(input);
    assertSameAsWithout(c, check(input, automatic, noBlock), "wrong figures");
    const p = c.digest!.probability!;
    assert.notEqual(p.stages[0]!.sentence, MASK);
    assert.ok(p.stages[0]!.figures);
    assert.deepEqual([p.stages[1]!.sentence, p.stages[1]!.figures, c.probabilityWithheld, c.held], [MASK, undefined, 1, null]);
  });

  test("a summary that can't be cut exactly is one entry, unmarked, and withheld whole", () => {
    const f = two();
    // The facts say three stages; the summary names two.
    const off = { ...f, facts: { ...f.facts, named: 3 } };
    assert.equal(cutSummary(off), null);
    const input = withOurs(off);
    const c = check(input);
    assertSameAsWithout(c, check(input, automatic, noBlock), "no cut");
    const p = c.digest!.probability!;
    assert.deepEqual([p.stages.length, p.stages[0]!.stage, p.stages[0]!.sentence, p.stages[0]!.figures, p.note], [1, A, MASK, undefined, undefined]);
    assert.deepEqual([c.probabilityWithheld, c.held], [1, null]);
    // Marks not current: the same.
    const stale = { ...f, orgWords: { ...f.orgWords!, summary: { ...f.orgWords!.summary!, textSha256: "0".repeat(64) } } };
    assert.equal(cutSummary(stale), null);
    assert.equal(check(withOurs(stale)).digest!.probability!.stages[0]!.sentence, MASK);
  });

  test("an untraced figure masks only its sentence, takes its figures, and is counted", () => {
    const input = withOurs(two());
    const report = buildReport(input);
    const c = check(input);
    const d = structuredClone(c.digest!);
    d.probability!.stages[1]!.sentence = d.probability!.stages[1]!.sentence.replace(/Of the \d+ deals/, "Of the 98765 deals");
    const settled = settleProbability(d, probabilityDataset(report, digestDataset(report, automatic.pseudonyms)));
    assert.equal(settled.withheld, 1);
    assert.equal(settled.digest.probability!.stages[0]!.sentence, c.digest!.probability!.stages[0]!.sentence);
    assert.deepEqual([settled.digest.probability!.stages[1]!.sentence, settled.digest.probability!.stages[1]!.figures], [MASK, undefined]);
  });
});

describe("only on a check made by code (DECISIONS.md 845)", () => {
  const named = probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 } });
  const pulse = (i: ReportInput, gated?: true): ReportInput => ({ ...i, run: { ...i.run, product: "pulse", ...(gated ? { gated } : {}) } });

  test("a consultant-led check's and an ungated pulse's digests are byte for byte as without the block", () => {
    for (const [what, input] of [
      ["consultant, its own finding", consultant.input],
      ["consultant, two stages named", withOurs(named, consultant)],
      ["ungated pulse, its own finding", pulse(consultant.input)],
      ["ungated pulse, two stages named", pulse(withOurs(named, consultant))],
    ] as const) {
      const [withIt, without] = [check(input, consultant), check(input, consultant, noBlock)];
      assert.equal(JSON.stringify(withIt), JSON.stringify(without), what);
      assert.equal(withIt.digest?.probability, undefined, what);
      assert.equal(withIt.probabilityWithheld, undefined, what);
    }
  });

  test("an automatic run and a gated pulse carry it; the synthetic org's own run is released with it", () => {
    for (const [what, input] of [["automatic", automatic.input], ["gated pulse", pulse(automatic.input, true)]] as const) {
      const c = check(input);
      assertSameAsWithout(c, check(input, automatic, noBlock), what);
      assert.deepEqual({ held: c.held, withheld: c.probabilityWithheld }, { held: null, withheld: 0 }, what);
      assertWellFormed(c.digest!);
      const p = c.digest!.probability!;
      assert.deepEqual(p.stages.map((s) => [s.stage, s.direction]), [[D, "set_higher"]], what);
      assert.deepEqual(p.stages[0]!.figures!.map((x) => [x.name, x.value]), [["probability", 90], ["reachedInPeriod", 248], ["open", 11], ["wonShare", 68.8], ["closed", 237], ["ways", 4]], what);
      // The note carries the run's own notes, a stage the org named among them, marked.
      assert.ok(p.note!.startsWith("This compares each setting"), what);
      assert.deepEqual((p.orgWords?.note?.orgWords ?? []).map((s) => p.note!.slice(s.start, s.end)), ["Qualified"], what);
    }
  });
});

// ─── After review (DECISIONS.md 849) ─────────────────────────────────────────

/** The run's release decision as the worker makes it, its fresh row ids apart. */
function decisionBytes(checked: CheckedDigest, input: ReportInput): string {
  const r = buildReport(input);
  checkSections(r, automatic.pseudonyms);
  const sections = Object.values(r.outputs).flatMap((o) => o.sections);
  const decided = decideRelease({ runId: "hc-2026-12-02-00000001", sections, checked, findings: input.findings, overall: { score: 60, grade: "C" }, previousScore: null, readsLost: null, now: MADE_AT });
  return JSON.stringify(decided, (k, v) => (k === "id" && typeof v === "string" && /^[0-9a-f-]{36}$/.test(v) ? "(random)" : v));
}

describe("a failure in the block never takes the digest down (DECISIONS.md 849)", () => {
  const two = () => probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 } });
  const input = withOurs(two());
  const without = check(input, automatic, noBlock);

  /** Left out, one line with a fixed word, and everything byte for byte as with no such finding: the digest, its counts, the hold, the shadow and the release. */
  function leftOut(t: { mock: { method: (o: Console, m: "warn", f: () => void) => { mock: { calls: Array<{ arguments: unknown[] }> } } } }, where: string, run: () => CheckedDigest): void {
    const warn = t.mock.method(console, "warn", () => {});
    const c = run();
    assert.deepEqual(warn.mock.calls.map((x) => x.arguments), [[`The stage probability block was left out of the digest: ${where}.`]]);
    assert.ok(c.digest, where);
    assert.equal(c.digest!.probability, undefined, where);
    assert.equal(c.held, null, where);
    assert.equal(JSON.stringify(c), JSON.stringify(without), where);
    assert.equal(decisionBytes(c, input), decisionBytes(without, input), where);
  }
  const steps = (made: ProbabilitySteps["made"], words: ProbabilitySteps["words"] = PROBABILITY_STEPS.words): ProbabilitySteps => ({ made, words });

  test("the reviewer's probe: a finding with no subjects throws in the build, and the block goes, not the digest", (t) => {
    const poisoned = (i: ReportInput): BuiltReport => ({ ...buildReport(i), probabilityInsights: [{ ...two(), subjects: null as unknown as Finding["subjects"] }] });
    leftOut(t, "made", () => check(input, automatic, poisoned));
  });

  const broken: Array<[string, (p: NonNullable<RunDigest["probability"]>) => unknown]> = [
    ["an empty text", (p) => ({ ...p, headline: { text: "" } })],
    ["an empty stage sentence", (p) => ({ ...p, stages: p.stages.map((s) => ({ ...s, sentence: "" })) })],
    ["a span that doesn't fit", (p) => ({ ...p, headline: { ...p.headline!, orgWords: { text: { orgWordsMarked: true, orgWords: [{ start: 0, end: p.headline!.text.length + 5 }] } } } })],
    ["stages without a headline", (p) => ({ ...p, headline: undefined })],
    ["a reason beside stages", (p) => ({ ...p, notStated: { kind: "other", reason: "Something." } })],
    ["a figure the schema doesn't name", (p) => ({ ...p, stages: p.stages.map((s) => ({ ...s, figures: [{ name: "inNote", value: 2 }] })) })],
  ];
  for (const [what, breakIt] of broken) {
    test(`a block made that breaks its schema, ${what}: left out before the guard`, (t) => {
      leftOut(t, "parse", () => checkedDigest({ input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, ...strictOf(automatic, input), probabilitySteps: steps((r) => breakIt(digestProbability(r)!) as ReturnType<typeof digestProbability>), ...automatic.strict }));
    });
    test(`a block marked that breaks its schema, ${what}: left out after the guard`, (t) => {
      leftOut(t, "parse", () => checkedDigest({ input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, ...strictOf(automatic, input), probabilitySteps: steps(PROBABILITY_STEPS.made, (after, r) => breakIt(probabilityWords(after, r)) as ReturnType<typeof probabilityWords>), ...automatic.strict }));
    });
  }

  test("a throw in the words step: left out", (t) => {
    leftOut(t, "words", () => checkedDigest({ input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, ...strictOf(automatic, input), probabilitySteps: steps(PROBABILITY_STEPS.made, () => { throw new TypeError("words"); }) }));
  });

  test("the synthetic org's own automatic run, its block made in full: released with it, no line logged", (t) => {
    const warn = t.mock.method(console, "warn", () => {});
    const c = check(automatic.input);
    assert.equal(warn.mock.calls.length, 0);
    assert.deepEqual([c.held, c.probabilityWithheld, c.digest!.probability!.stages.length], [null, 0, 1]);
  });
});

describe("hostile stage names and edge figures, from the review (DECISIONS.md 849)", () => {
  const TWO = { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 };
  const renames: Array<[string, string]> = [
    [D, "Prospecting Sent"],
    [D, "Prospecting is set to 20% in Salesforce. Of the 100 deals"],
    [A, "Stage 1 (20%) v2.5"],
    [D, "a.b*(c)?[x] \"q\" 'q' $1 \\d"],
    [A, "We couldn't check this within groups: x."],
    [D, "N This compares each setting with what happened to the deals that reached the stage; it doesn't say why they differ."],
    [A, " is set to 90% in Salesforce."],
    [D, "Close 1,248 on 3 March 2025"],
  ];
  for (const [from, to] of renames) {
    test(`${from} named ${JSON.stringify(to)}: each sentence under its own stage, with its own figures`, () => {
      const f = probabilityFinding(deals(100, USUAL, 50), { calibration: real, rename: [from, to], probabilities: { ...TWO, [to]: TWO[from as keyof typeof TWO] } });
      assert.ok(cutSummary(f), "the cut is exact");
      const p = served(f, to);
      assert.deepEqual(p.stages.map((s) => s.stage), from === A ? [to, D] : [A, to]);
      assert.deepEqual(p.stages.map((s) => s.figures![0]!.value), [20, 80]);
      assert.equal([...p.stages.map((s) => s.sentence), p.note].join(" "), f.summary);
      assert.equal(p.named, 2);
    });
  }

  for (const probabilities of [{ Prospecting: 0, Discovery: 50, Proposal: 50, Negotiation: 100 }, { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 50 }]) {
    test(`probabilities ${JSON.stringify(probabilities)}: served, each figure its sentence's own`, () => {
      const p = served(probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities }), JSON.stringify(probabilities));
      assert.ok(p.stages.length >= 1);
    });
  }

  test("1,248 deals with some still open: served, each figure its sentence's own", () => {
    const p = served(probabilityFinding([...deals(1248, USUAL, 624), ...openDeals(3, EARLY)], { calibration: real, probabilities: TWO }), "1248");
    assert.deepEqual(p.stages.map((s) => s.figures!.map((x) => x.value)), [[20, 1251, 3, 50, 1248], [80, 1251, 3, 50, 1248]]);
  });
});

describe("what vouches for the numbers, said plainly (DECISIONS.md 849)", () => {
  test("the live check can't catch a wrong number in the block; the sentence's own figures do, before the guard", () => {
    const input = withOurs(probabilityFinding(deals(100, USUAL, 66), { calibration: real, probabilities: SET }));
    const report = buildReport(input);
    const set = probabilityDataset(report, digestDataset(report, automatic.pseudonyms));
    const c = check(input);
    const said = c.digest!.probability!.stages[0]!.sentence;
    assert.match(said, /^Negotiation is set to 90% in Salesforce\. Of the 100 /);
    // After the build, a number changed to another the finding says passes the live check: the finding's own summary is in the set (758).
    const d = structuredClone(c.digest!);
    d.probability!.stages[0]!.sentence = said.replace("is set to 90%", "is set to 66%");
    assert.equal(settleProbability(d, set).withheld, 0);
    // The same change in the finding, its marks current, never names a figure: unmarked, so withheld, and the run not held.
    const f = buildReport(input).probabilityInsights![0]!;
    const summary = f.summary.replace("is set to 90%", "is set to 66%");
    const wrong = { ...f, summary, orgWords: { ...f.orgWords!, summary: { ...f.orgWords!.summary!, textSha256: textSha256(summary) } } };
    const w = check(withOurs(wrong));
    assert.deepEqual([w.digest!.probability!.stages[0]!.sentence, w.digest!.probability!.stages[0]!.figures, w.probabilityWithheld, w.held], [MASK, undefined, 1, null]);
  });

  test("stage history too recent: the strict shadow traces the day, in the reason and the unlock line (886, 890)", () => {
    const read = (file: string) => (existsSync(join(automaticDir, file)) ? JSON.parse(readFileSync(join(automaticDir, file), "utf8")) : {});
    const plants: Array<[Spec[], string, string]> = [
      [recent, RECENT_REASON, RECENT_UNLOCK],
      [dayBefore, "Stage history begins on 30 October 2026. That is not yet long enough to compare stages: we only count deals that have had time to close since they reached a stage, and how long that takes is not yet known. Later checks will measure deals from that day.", "We need stage history that goes back further than the time deals take to close; it begins on 30 October 2026."],
    ];
    for (const [specs, reason, unlock] of plants) {
      for (const words of ["consultant", "automatic"] as const) {
        const { finding, named } = probabilityAnalysis(specs);
        const f = words === "automatic" ? rewordFinding(finding) : finding;
        assert.equal(f.notMeasurableReason, reason, "an automatic run stores it unchanged");
        const c = checkedDigest({ input: withOurs(f), pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, named: { ...read(NAMED_VALUES_FILE), [f.id]: named[f.id] ?? {} }, notFigures: read(NOT_FIGURES_FILE) });
        assert.deepEqual([c.digest!.probability!.notStated!.kind, c.digest!.probability!.notStated!.reason, c.digest!.probability!.notStated!.unlock], ["history_too_recent", reason, unlock]);
        assert.deepEqual({ held: c.held, unmarked: c.unmarked, unmatched: c.unmatched, withheld: c.probabilityWithheld }, { held: null, unmarked: 0, unmatched: 0, withheld: 0 }, words);
        assert.ok(c.strictShadow?.ok);
        // Nothing of this rule's is untraced: the day and the lag are named by the rule that writes them.
        assert.deepEqual(c.strictShadow.ok ? c.strictShadow.shadow.figures.filter((x) => x.ruleId === PROBABILITY_RULE) : null, [], `${words}: ${reason}`);
        // Without the rule's named values, a day that isn't the run's own is left untraced: the check is looking at it.
        const bare = checkedDigest({ input: withOurs(f), pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, named: read(NAMED_VALUES_FILE), notFigures: read(NOT_FIGURES_FILE) });
        const left = bare.strictShadow?.ok ? bare.strictShadow.shadow.figures.filter((x) => x.ruleId === PROBABILITY_RULE).map((x) => x.figure) : null;
        if (specs === dayBefore) assert.ok(left?.includes("30 October 2026"), `${words}: ${JSON.stringify(left)}`);
      }
    }
  });

  test("the strict trace of the synthetic org's run, with its named values: nothing of this rule's is untraced, the period's two dates named (909)", () => {
    const read = (file: string) => (existsSync(join(automaticDir, file)) ? JSON.parse(readFileSync(join(automaticDir, file), "utf8")) : {});
    const c = checkedDigest({ input: automatic.input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, named: read(NAMED_VALUES_FILE), notFigures: read(NOT_FIGURES_FILE) });
    assert.ok(c.strictShadow?.ok);
    const ours = c.strictShadow.ok ? c.strictShadow.shadow.figures.filter((x) => x.ruleId === PROBABILITY_RULE) : [];
    // Before 909 the period's two dates were this rule's only untraced figures: "5 November 2024" and "17 September 2026", kind other.
    assert.deepEqual(ours, []);
    assert.equal(c.held, null);
  });
});

describe("the note names no figure, and \"named\" says how many stages (DECISIONS.md 849)", () => {
  test("the reviewer's probe: a note that fails is withheld whole, and no stage carries a figure from it", () => {
    const report = buildReport(automatic.input);
    const c = check(automatic.input);
    const before = c.digest!.probability!;
    assert.match(before.note!, / 2 record types/);
    assert.deepEqual(before.stages.at(-1)!.figures!.map((x) => x.value), saidNumbers(before.stages.at(-1)!.sentence, before.stages.at(-1)!.orgWords!.sentence!.orgWords));
    const d = structuredClone(c.digest!);
    d.probability!.note = d.probability!.note!.replace("2 record types", "98765 record types");
    const r = settleProbability(d, probabilityDataset(report, digestDataset(report, automatic.pseudonyms)));
    assert.equal(r.withheld, 1);
    assert.equal(r.digest.probability!.note, MASK);
    assert.deepEqual(r.digest.probability!.orgWords?.note, { orgWordsMarked: true, orgWords: [] });
    // The stages, their sentences and figures, exactly as before: nothing hung on the note.
    assert.deepEqual(r.digest.probability!.stages, before.stages);
  });

  test("a note the guard rewrote is served unmarked, so withheld whole; the stages and their figures stand", () => {
    const report = buildReport(automatic.input);
    const made = digestProbability(report)!;
    const after = probabilityWords({ ...made, note: `${made.note!} Again.` }, report);
    assert.equal(after.orgWords?.note, undefined);
    assert.deepEqual(after.stages.map((s) => s.figures), probabilityWords(made, report).stages.map((s) => s.figures));
  });

  test("when the cut fails and one unmarked entry is served, named still says how many stages the rule named", () => {
    const f = probabilityFinding(deals(100, USUAL, 50), { calibration: real, probabilities: { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 } });
    const stale = { ...f, orgWords: { ...f.orgWords!, summary: { ...f.orgWords!.summary!, textSha256: "0".repeat(64) } } };
    assert.equal(cutSummary(stale), null);
    const c = check(withOurs(stale));
    const p = c.digest!.probability!;
    assert.deepEqual([p.stages.length, p.stages[0]!.sentence, p.named, c.held], [1, MASK, 2, null]);
  });

  test("the synthetic org's block names its one stage", () => {
    assert.equal(check(automatic.input).digest!.probability!.named, 1);
  });
});
