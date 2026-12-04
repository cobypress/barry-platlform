// CONTRACT (engine decision 923; KAN-190). The same words stand at the top of the engine's test file.
//
// The sealed named wording's plaintext (version 1, unchanged) may carry two more keys beside `findings`, each optional:
//   probability: { stages?: Row[], headline?: Text, note?: Text, reason?: Text }
//     Row: { at, direction, sentence: Text, figures? }. `at` is the stage's index in the digest's probability.stages and
//     `direction` that stage's own; `figures` as the digest's stage figures (PROBABILITY_FIGURES), which the digest
//     dropped with the sentence.
//   paths: { insights?: Card[], headline?: Text & { insightId }, reason?: Text }
//     Card: { at, id, title?, summary?, recommendation?, figures? }, at least one text. `at` is the insight's index in
//     the digest's paths.insights and `id` that insight's own; `figures` as the digest's insight figures (PATH_FIGURES).
//   Text: { text, orgWords: { orgWordsMarked: true, orgWords: [{ start, end }] } }: 1 to 4000 characters, marked as the
//     digest marks its own texts, the spans non-empty, inside the text, sorted and apart. The marks are required.
// A text is there only where the guarded digest's own text at that place is the named-people sentence: a stage's
// sentence, a card's title, summary or recommendation, the block's headline (probability.headline.text,
// paths.headline.text with its insightId), probability.note, or notStated.reason. Rows and cards are in ascending `at`,
// each `at` once, 1 to 100 of them; a key that would be empty is left out. `findings` may be empty only when
// probability or paths is there. Every other key is refused, as before.
// The reader lays a text over the digest's only where the digest's text at that place is the named-people sentence and
// the row's direction (probability) or id (paths, and the headline's insightId) is the digest's; it shows it through the
// same marks rule the block applies to the digest's own text. Anything else is ignored, and the row is counted (the
// probability block, decision 922) or shown as the digest has it (paths), as before.
// NAMED_VERSION stays 1: the keys are optional and additive, so every wording stored before still reads; the console
// that reads them is released before the engine that writes them, because a console that does not know them refuses
// the whole wording as "shape".
//
// The engine half: buildNamedWording fills the two keys from the blocks as the
// engine made them before the guard, only where the guarded digest holds the
// named-people sentence, and judges each text with one difference from a
// finding's field: a span that is exactly one of the org's stage labels is read
// as a neutral word for the name check. The digest is the same with it as
// without it. Made-up data only: the synthetic org, deals built by hand, and
// users planted here.

import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { checkedDigest, type CheckedDigest } from "../checked.ts";
import { buildDigest } from "../build.ts";
import { blockText, NAMED_BLOCK_ROWS_MAX, NAMED_TEXT_MAX, NamedWording } from "../named.ts";
import { PROBABILITY_RULE } from "../../domains/historic-pipeline/probability/index.ts";
import { markSentence, spansIfCurrent } from "../../engine/org-words.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { Pseudonymiser } from "../../privacy/pseudonymiser.ts";
import { NAMED_PEOPLE_SENTENCE, PATH_FIGURES, PROBABILITY_FIGURES, type RunDigest } from "../../schemas/digest.ts";
import type { Finding } from "../../schemas/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers } from "../../testing/replay.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";
import { deals, probabilityFinding, real, strictMadeHere, USUAL } from "./probability-orgs.ts";
import { deals as pathDeals, orgWith, SKIPS, USUAL as PATH_USUAL } from "./paths-orgs.ts";

const MADE_AT = "2026-12-02T09:00:00.000Z";
const automatic = loadWithStrict((await runFromRecording({ calibration: await automaticSyntheticCalibration(), reviewMode: "automatic", transport: new AutomaticReplay() })).dir);
const consultant = loadWithStrict((await runFromRecording({ answers: loadAnswers() })).dir);
/** The digest as JSON with its run's id, which each recording makes afresh, put as one fixed word: what is hashed. */
const sha = (d: RunDigest | null | undefined): string => createHash("sha256").update(JSON.stringify(d).replaceAll(d!.runId, "RUN")).digest("hex");

/** The synthetic org's people, with these users planted beside them. */
function people(...names: string[]): Pseudonymiser {
  const p = new Pseudonymiser(automatic.pseudonyms.entries());
  names.forEach((n, i) => p.label("user", `005000000000${900 + i}AAA`, n));
  return p;
}
const DEMO_AND_PRICE = people("Demo User", "Jo Price");

/** The automatic run with this probability finding in place of its own, the org's stages these, checked as the worker checks it. */
function checked(f: Finding, pseudonyms: Pseudonymiser, stages: readonly string[] = [], wording = true): { c: CheckedDigest; input: ReportInput } {
  const cal = automatic.input.calibration;
  const known = new Set(cal.stages.map((s) => s.name));
  const input: ReportInput = {
    ...automatic.input,
    calibration: { ...cal, stages: [...cal.stages, ...stages.filter((s) => !known.has(s)).map((name) => ({ ...cal.stages[0]!, name }))] },
    findings: [...automatic.input.findings.filter((x) => x.ruleId !== PROBABILITY_RULE), f],
  };
  const here = strictMadeHere();
  const c = checkedDigest({ input, pseudonyms, inventory: null, madeAt: MADE_AT, named: { ...automatic.strict.named, ...here.named }, notFigures: { ...automatic.strict.notFigures, ...here.notFigures }, wording });
  return { c, input };
}
const TWO = { Prospecting: 20, Discovery: 50, Proposal: 50, Negotiation: 80 };
/** Two stages out of line, Prospecting (set lower) and Negotiation (set higher), one of them renamed. */
const two = (from: "Prospecting" | "Negotiation", to: string): Finding => probabilityFinding(deals(100, USUAL, 50), { calibration: real, rename: [from, to], probabilities: { ...TWO, [to]: TWO[from] } });
const rowsOf = (c: CheckedDigest) => c.named?.wording?.probability?.stages ?? [];
const sentences = (c: CheckedDigest) => c.digest!.probability!.stages.map((s) => s.sentence);

/** Every wording made here, for the console's schema to read (item 8). */
const made: NamedWording[] = [];
const keep = (c: CheckedDigest): CheckedDigest => {
  if (c.named?.wording) made.push(c.named.wording);
  return c;
};

describe("the planted cases (the brief's item 6)", () => {
  test("stage \"Demo\" with a user \"Demo User\": the digest's row is the sentence; the wording has the row as made, its marks and its figures", () => {
    const { c } = checked(two("Prospecting", "Demo"), DEMO_AND_PRICE, ["Demo"]);
    keep(c);
    assert.deepEqual(sentences(c).map((s) => s === NAMED_PEOPLE_SENTENCE), [true, false], "the guard caught Demo");
    const [row, ...rest] = rowsOf(c);
    assert.equal(rest.length, 0);
    assert.equal(row!.at, 0);
    assert.equal(row!.direction, c.digest!.probability!.stages[0]!.direction);
    assert.match(row!.sentence.text, /^Demo is set to 20% in Salesforce\. Of the 100 deals that reached it between [^,]+, 50% were won, so in that period it was set lower than what happened\./);
    assert.deepEqual(row!.sentence.orgWords, { orgWordsMarked: true, orgWords: [{ start: 0, end: 4 }] });
    assert.deepEqual(row!.figures!.map((x) => [x.name, x.value]), [["probability", 20], ["closed", 100], ["wonShare", 50]]);
    assert.equal(c.digest!.probability!.stages[0]!.figures, undefined, "the digest dropped them with the sentence");
    assert.deepEqual(Object.keys(c.named!.wording!.probability!), ["stages"]);
  });

  test("stage \"Proposal/Price Quote\" with a user surnamed Price: restored", () => {
    const { c } = checked(two("Negotiation", "Proposal/Price Quote"), DEMO_AND_PRICE, ["Proposal/Price Quote"]);
    keep(c);
    assert.deepEqual(sentences(c).map((s) => s === NAMED_PEOPLE_SENTENCE), [false, true]);
    assert.deepEqual(rowsOf(c).map((r) => [r.at, r.direction, r.sentence.text.slice(0, 29)]), [[1, "set_higher", "Proposal/Price Quote is set t"]]);
  });

  test("a real person's name outside the stage span, untokenised: the row is left out, the name nowhere in the wording", () => {
    const f = two("Prospecting", "Demo");
    const was = " We couldn't check this within groups: these deals couldn't be split by team, rep, lead source or type into groups big enough to compare.";
    const now = " We couldn't check this within groups: Jo Price couldn't split these deals by team, rep, lead source or type.";
    const at = f.summary.indexOf(was);
    assert.ok(at > 0 && at < f.summary.indexOf("Negotiation"), "in Demo's sentence");
    const summary = f.summary.slice(0, at) + now + f.summary.slice(at + was.length);
    const shift = now.length - was.length;
    const spans = spansIfCurrent(f.summary, f.orgWords!.summary)!.map((s) => (s.start > at ? { ...s, start: s.start + shift, end: s.end + shift } : s));
    const planted: Finding = { ...f, summary, orgWords: { ...f.orgWords, summary: markSentence(summary, spans)! } };
    const { c } = checked(planted, DEMO_AND_PRICE, ["Demo"]);
    keep(c);
    assert.equal(sentences(c)[0], NAMED_PEOPLE_SENTENCE);
    assert.deepEqual(rowsOf(c), []);
    assert.ok(!JSON.stringify(c.named?.wording ?? null).includes("Price"));
    assert.ok(c.named!.leftOut.name >= 1);
  });

  test("an email address or a Salesforce id in a stage label: left out, end to end", () => {
    for (const label of ["demo@example.com", "Stage 005000000000001AAA"]) {
      const { c } = checked(two("Prospecting", label), DEMO_AND_PRICE, [label]);
      keep(c);
      assert.equal(sentences(c)[0], NAMED_PEOPLE_SENTENCE, label);
      assert.deepEqual(rowsOf(c).filter((r) => r.at === 0), [], label);
      // The block's own key: the findings' named fields name the run's people, as decision 840 has them.
      const all = JSON.stringify(c.named?.wording?.probability ?? null);
      // The id is one of the synthetic org's users: the pseudonymiser took it out of the label, and no name is put back there.
      const users = DEMO_AND_PRICE.entries().filter((e) => e.token.startsWith("[[user:")).map((e) => e.name);
      assert.ok(users.length > 2);
      for (const bad of ["@", "005000000000001AAA", "[[", ...users]) assert.ok(!all.includes(bad), `${label}: ${bad}`);
    }
  });

  test("an email address, an id, a token's brackets or a control character in a span that is exactly a stage label: left out by the judgement itself", () => {
    const set = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };
    for (const label of ["demo@example.com", "005000000000001AAA", "Stage 005000000000001AAA", "Demo [[user", "Demo\u0007", "Demo‮"]) {
      const text = `${label} is set to 20% in Salesforce.`;
      const out = blockText({ text, marks: { orgWordsMarked: true, orgWords: [{ start: 0, end: label.length }] } }, { pseudonyms: DEMO_AND_PRICE, stages: new Set([label]), set, free: set });
      assert.ok("out" in out, label);
    }
    // The same text with the label a clean stage's: through.
    const ok = blockText({ text: "Demo is set to 20% in Salesforce.", marks: { orgWordsMarked: true, orgWords: [{ start: 0, end: 4 }] } }, { pseudonyms: DEMO_AND_PRICE, stages: new Set(["Demo"]), set: { figures: [{ value: 20, raw: "20%", kind: "percent", source: "f" }] as never, dates: [], identifiers: [], tokens: [], labels: [] }, free: { figures: [{ value: 20, raw: "20%", kind: "percent", source: "f" }] as never, dates: [], identifiers: [], tokens: [], labels: [] } });
    assert.ok("text" in ok, JSON.stringify(ok));
    // Unmarked: out, whatever it says.
    assert.deepEqual(blockText({ text: "Demo is set.", marks: undefined }, { pseudonyms: DEMO_AND_PRICE, stages: new Set(["Demo"]), set, free: set }), { out: "marks" });
  });

  test("a stage label that is a user's full name: restored, the admitted limit of decision 923", () => {
    // The org named a stage "Demo User", and a user is called that. Blanked as the stage it is, the rest of the
    // sentence is ours, so the row is shown to that org's own portal users, as its report already prints the stage.
    const { c } = checked(two("Prospecting", "Demo User"), DEMO_AND_PRICE, ["Demo User"]);
    keep(c);
    assert.equal(sentences(c)[0], NAMED_PEOPLE_SENTENCE);
    assert.deepEqual(rowsOf(c).map((r) => r.sentence.text.slice(0, 22)), ["Demo User is set to 20"]);
  });

  test("a stage label inside a longer org word: the longer word is not a stage label, so it is judged, and left out", () => {
    // "Demo" is a stage of the org; "Demo Prep" is the word the text marks, and is not one of its stages here.
    const { c } = checked(two("Prospecting", "Demo Prep"), DEMO_AND_PRICE, ["Demo"]);
    keep(c);
    assert.equal(sentences(c)[0], NAMED_PEOPLE_SENTENCE);
    assert.deepEqual(rowsOf(c), []);
    // With "Demo Prep" among the org's stages, it is that stage whole, and restored.
    const { c: whole } = checked(two("Prospecting", "Demo Prep"), DEMO_AND_PRICE, ["Demo", "Demo Prep"]);
    keep(whole);
    assert.deepEqual(rowsOf(whole).map((r) => r.at), [0]);
  });

  test("one stage, its headline naming it: headline and row restored", () => {
    const f = probabilityFinding(deals(100, USUAL, 66), { calibration: real, rename: ["Negotiation", "Demo"], probabilities: { Prospecting: 66, Discovery: 66, Proposal: 66, Demo: 90 } });
    const { c } = checked(f, DEMO_AND_PRICE, ["Demo"]);
    keep(c);
    const p = c.digest!.probability!;
    assert.deepEqual([p.headline!.text, p.stages.length, p.stages[0]!.sentence], [NAMED_PEOPLE_SENTENCE, 1, NAMED_PEOPLE_SENTENCE]);
    const w = c.named!.wording!.probability!;
    assert.equal(w.headline!.text, f.title);
    assert.match(w.headline!.text, /^The probability on Demo in Salesforce was higher than/);
    assert.deepEqual(w.stages!.map((r) => r.at), [0]);
  });

  test("the largest case: six stages, every one withheld, every one restored, in order", () => {
    const SIX = ["Prospecting", "Qualified", "Discovery", "Proposal", "Negotiation", "Legal Review"];
    const f = probabilityFinding(deals(100, SIX, 50), { calibration: real, probabilities: Object.fromEntries(SIX.map((s) => [s, 90])) });
    const { c } = checked(f, people("Prospecting Ann", "Qualified Bo", "Discovery Cy", "Proposal Di", "Negotiation Ed", "Legal Fay"), SIX);
    keep(c);
    assert.ok(sentences(c).length >= 6);
    assert.ok(sentences(c).every((s) => s === NAMED_PEOPLE_SENTENCE));
    const rows = rowsOf(c);
    assert.deepEqual(rows.map((r) => r.at), sentences(c).map((_, i) => i));
    assert.deepEqual(rows.map((r) => r.sentence.text.split(" is set to ")[0]).sort(), [...SIX].sort());
  });
});

describe("the paths block: a card whose stage was caught", () => {
  test("its title, summary and recommendation as made, the headline with its insight, the figures the digest dropped", async () => {
    const l = loadWithStrict((await orgWith([...pathDeals(60, PATH_USUAL, 30, 60), ...pathDeals(30, SKIPS, 25, 60)], { stages: { Discovery: "Demo" } })).dir);
    const pseudonyms = new Pseudonymiser(l.pseudonyms.entries());
    pseudonyms.label("user", "005000000000999AAA", "Demo User");
    const c = keep(checkedDigest({ input: l.input, pseudonyms, inventory: null, madeAt: MADE_AT, named: l.strict.named, notFigures: l.strict.notFigures, wording: true }));
    const p = c.digest!.paths!;
    const i = p.insights[0]!;
    assert.ok(i && i.title === NAMED_PEOPLE_SENTENCE && i.summary === NAMED_PEOPLE_SENTENCE && p.headline!.text === NAMED_PEOPLE_SENTENCE, "the guard caught Demo");
    assert.equal(i.figures, undefined);
    const w = c.named!.wording!.paths!;
    const card = w.insights![0]!;
    assert.deepEqual([card.at, card.id], [0, i.id]);
    assert.match(card.title!.text, /\bDemo\b/);
    assert.match(card.summary!.text, /\bDemo\b/);
    assert.ok(card.figures && card.figures.length > 0, "the summary's figures go with it");
    assert.deepEqual(w.headline, { ...card.title!, insightId: i.id });
    // The digest is the same made with the wording as without it.
    assert.equal(sha(c.digest), sha(checkedDigest({ input: l.input, pseudonyms, inventory: null, madeAt: MADE_AT, named: l.strict.named, notFigures: l.strict.notFigures }).digest));
  });
});

describe("the digest is byte for byte as before (the brief's item 7)", () => {
  // Hashed on the base (9a6755a9, before decision 923's engine half) with these runs, this time and these users, the
  // run's id put as one fixed word, and the same here: the digest is untouched.
  const BASE = {
    automatic: "fe2789679e322ac65151e341cdc277c72d4d87cf56e64cdc5b8c8d9064dfb901",
    consultant: "20c9e131e0f1425c53b54dde447c22de87ff2263b64745529ccc99b9186aa614",
    Demo: "a638e40f7ae01d0bbdca0b85e5d9d608296f72fb6363c23fb20f7d0ef2a2545d",
    "Proposal/Price Quote": "bedb102ac2f53c2b7652ae9c090e90f9f45ab228419ba4b7bb8aef1ae4615d63",
  };
  const on = (wording: boolean) => checkedDigest({ input: automatic.input, pseudonyms: automatic.pseudonyms, inventory: null, madeAt: MADE_AT, named: automatic.strict.named, notFigures: automatic.strict.notFigures, wording }).digest;
  test("the synthetic org's automatic run, with the wording and without it; a consultant-led run's", () => {
    assert.equal(sha(on(false)), BASE.automatic);
    assert.equal(sha(on(true)), BASE.automatic);
    assert.equal(sha(buildDigest({ report: buildReport(consultant.input), pseudonyms: consultant.pseudonyms, inventory: null, madeAt: MADE_AT })), BASE.consultant);
  });
  test("the two stages caught on our own org, with the wording and without it", () => {
    for (const [from, to] of [["Prospecting", "Demo"], ["Negotiation", "Proposal/Price Quote"]] as const) {
      // As hashed on the base: the org's stages as the run has them.
      for (const wording of [true, false]) assert.equal(sha(checked(two(from, to), DEMO_AND_PRICE, [], wording).c.digest), BASE[to], `${to} ${wording}`);
      // And with the stage among the org's, which the wording reads: the digest the same with the wording as without.
      assert.equal(sha(checked(two(from, to), DEMO_AND_PRICE, [to], true).c.digest), sha(checked(two(from, to), DEMO_AND_PRICE, [to], false).c.digest));
    }
  });
});

describe("the console's schema reads everything the engine can write (the brief's item 8)", () => {
  /** The largest wording the schema lets the engine write: every key, every row, every text at its longest. */
  function largest(): NamedWording {
    const text = (n: number) => {
      const t = `Demo${" is set to 20% in Salesforce.".repeat(Math.ceil(NAMED_TEXT_MAX / 31))}`.slice(0, n);
      return { text: t, orgWords: { orgWordsMarked: true as const, orgWords: [{ start: 0, end: 4 }] } };
    };
    const rows = Array.from({ length: NAMED_BLOCK_ROWS_MAX }, (_, at) => at);
    return NamedWording.parse({
      version: 1,
      runId: "hc-2026-12-05-00000001",
      digestMadeAt: MADE_AT,
      findings: {},
      probability: {
        stages: rows.map((at) => ({ at, direction: at % 2 ? "set_lower" : "set_higher", sentence: text(NAMED_TEXT_MAX), figures: PROBABILITY_FIGURES.map((name, k) => ({ name, value: k + 0.5 })) })),
        headline: text(NAMED_TEXT_MAX),
        note: text(NAMED_TEXT_MAX),
        reason: text(NAMED_TEXT_MAX),
      },
      paths: {
        insights: rows.map((at) => ({ at, id: `f-path-${at}`, title: text(NAMED_TEXT_MAX), summary: text(NAMED_TEXT_MAX), recommendation: text(NAMED_TEXT_MAX), figures: PATH_FIGURES.map((name, k) => ({ name, value: k })) })),
        headline: { ...text(NAMED_TEXT_MAX), insightId: "f-path-0" },
        reason: text(NAMED_TEXT_MAX),
      },
    });
  }

  const root = process.env.HC_CONSOLE_ROOT;
  const seal = root ? join(root, "lib", "health-check", "portal", "named", "seal.ts") : "";
  test("each wording made above, and the largest, parse as the console reads them", { skip: !root ? "HC_CONSOLE_ROOT isn't set: the console's schema can't be read here" : !existsSync(seal) ? `no console schema at ${seal}` : false }, async () => {
    const consoleSchema = (await import(seal)).NamedWording as { safeParse: (v: unknown) => { success: boolean; error?: unknown } };
    assert.ok(made.length >= 8, `${made.length} wordings made`);
    assert.ok(made.some((w) => w.paths) && made.some((w) => (w.probability?.stages?.length ?? 0) >= 6) && made.some((w) => w.probability?.headline));
    for (const w of [...made, largest()]) {
      const plain = JSON.parse(JSON.stringify(w));
      const read = consoleSchema.safeParse(plain);
      assert.ok(read.success, JSON.stringify(read.error)?.slice(0, 400));
    }
    // A wording of the blocks alone, with no finding named, reads too.
    const alone = { ...largest(), findings: {} };
    assert.ok(consoleSchema.safeParse(JSON.parse(JSON.stringify(alone))).success);
  });

  test("the engine refuses what the console refuses: an unknown key, a wording that names nothing, rows out of order", () => {
    const w = largest();
    assert.equal(NamedWording.safeParse({ ...w, extra: 1 }).success, false);
    assert.equal(NamedWording.safeParse({ ...w, probability: undefined, paths: undefined, findings: {} }).success, false);
    assert.equal(NamedWording.safeParse({ ...w, probability: { stages: [w.probability!.stages![1], w.probability!.stages![0]] } }).success, false);
    assert.equal(NamedWording.safeParse({ ...w, paths: { insights: [{ at: 0, id: "f" }] } }).success, false);
  });
});
