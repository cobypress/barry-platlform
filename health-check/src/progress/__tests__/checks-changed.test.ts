import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import { scoreDomains } from "../../domains/scoring.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { progressPage } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { buildMicrositePages, micrositeMisses, pageText } from "../../microsite/pages.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { money } from "../../render/format.ts";
import type { Finding } from "../../schemas/index.ts";
import { CHECKS_CHANGED, checksChangedOf, checksChangedSentence, progressListed, progressNoteWeight, type ChecksChanged, type Progress } from "../compare.ts";

// The re-check says when our checks changed (DECISIONS.md 786): the owner's approved sentence where both pairs are
// shown, the same sentence without the money or without the score where only one is, and nothing where nothing shown
// moved, the two runs' rule set versions are alike, or either isn't known. One value on Progress, read by the slide,
// the raw notes and the microsite.

const MONEY = "Some of the change in money can come from the business itself";
/** Whether `first` is printed before `then` with only markup and space between (pageText turns tags into " | "). */
const directlyAbove = (text: string, first: string, then: string): boolean => {
  const i = text.indexOf(first);
  const j = text.indexOf(then);
  return i >= 0 && j > i + first.length - 1 && /^[\s|]*$/.test(text.slice(i + first.length, j));
};
const FULL = "We've changed some of our checks since your last health check, so part of the change in the score and in the money comes from that, not from your org.";

describe("the sentence's forms (decision 786)", () => {
  test("the full sentence is the owner's, word for word, and the other two are it with a part taken out", () => {
    assert.equal(CHECKS_CHANGED.score_and_money, FULL);
    assert.equal(CHECKS_CHANGED.score, FULL.replace(" and in the money", ""));
    assert.equal(CHECKS_CHANGED.money, FULL.replace(" the score and in", ""));
    for (const s of Object.values(CHECKS_CHANGED)) assert.doesNotMatch(s, /\d/, "it holds no figure");
  });

  const pair = <T extends number | null>(before: T, after: T) => ({ before, after });
  const cases: Array<[string, Parameters<typeof checksChangedOf>[0], ChecksChanged | undefined]> = [
    // Decision 788: by what moved of what is shown, so never "the change in the score" beside a score that reads the same.
    ["both shown, only the score moved", { score: pair(60, 66), worth: pair(100, 100) }, "score"],
    ["both shown, only the money moved", { score: pair(60, 60), worth: pair(100, 120) }, "money"],
    ["both shown, both moved", { score: pair(60, 66), worth: pair(100, 120) }, "score_and_money"],
    ["both shown, nothing moved", { score: pair(60, 60), worth: pair(100, 100) }, undefined],
    ["the score alone shown (no money pair), moved", { score: pair(60, 66) }, "score"],
    ["the score alone shown, not moved", { score: pair(60, 60) }, undefined],
    ["the money alone shown (no score then), moved", { score: pair(null, 66), worth: pair(100, 120) }, "money"],
    ["the money alone shown (no score now), not moved", { score: pair(60, null), worth: pair(100, 100) }, undefined],
    ["neither shown", { score: pair(null, null) }, undefined],
    // Decision 791: money moves only at the whole units the raw notes print.
    ["both shown, the money 40p apart, the score not moved", { score: pair(66, 66), worth: pair(828_879.08, 828_879.38) }, undefined],
    ["both shown, the money 40p apart, the score moved", { score: pair(60, 66), worth: pair(828_879.08, 828_879.38) }, "score"],
    ["both shown, the money across a whole unit, the score not moved", { score: pair(66, 66), worth: pair(100.4, 100.6) }, "money"],
  ];
  for (const [name, p, form] of cases) {
    test(`${name}: ${form ?? "nothing"}`, () => {
      assert.equal(checksChangedOf(p, "2026.11-m3", "2026.11-m4"), form);
    });
  }

  test("the rule and the raw notes' formatter round alike: money has moved exactly where `money` prints two amounts (decision 791)", () => {
    const pairs: Array<[number, number]> = [[828_879.08, 828_879.38], [100.49, 100.5], [100.5, 101.49], [2.5, 3.4999], [99.5, 100.4999], [0.49, 0.5], [1_234_567.5, 1_234_567.49], [7, 7]];
    for (const [before, after] of pairs) {
      const printedApart = money(before, "GBP") !== money(after, "GBP");
      assert.equal(checksChangedOf({ score: pair(null, null), worth: { before, after } }, "2026.11-m3", "2026.11-m4") === "money", printedApart, `${before} to ${after}`);
    }
  });

  test("the slide check of order fails where the sentence follows the money line", () => {
    assert.ok(directlyAbove(`a | ${FULL} |  | ${MONEY}`, FULL, MONEY));
    assert.ok(!directlyAbove(`a | ${MONEY} |  | ${FULL}`, FULL, MONEY), "reversed");
    assert.ok(!directlyAbove(`a | ${FULL} | Other | ${MONEY}`, FULL, MONEY), "something between");
  });

  test("versions equal: nothing, whatever moved", () => {
    assert.equal(checksChangedOf({ score: pair(60, 66), worth: pair(100, 120) }, "2026.11-m4", "2026.11-m4"), undefined);
  });

  test("a version not known on either side: nothing", () => {
    for (const [then, now] of [[undefined, "2026.11-m4"], ["", "2026.11-m4"], [null, "2026.11-m4"], ["2026.11-m3", undefined]] as const) {
      assert.equal(checksChangedOf({ score: pair(60, 66), worth: pair(100, 120) }, then, now), undefined, `${then} ${now}`);
    }
  });

  test("the sentence weighs in the slide's table, so a list shows no more titles with it than without", () => {
    const base: Progress = { baselineRunId: "a", baselineAsOf: "2026-01-01", score: pair(60, 66), worth: pair(100, 120), fixed: [], remaining: [], added: [], unknown: [], areas: [], storage: null };
    assert.equal(progressNoteWeight({ ...base, checksChanged: "score" }), progressNoteWeight(base) + 1);
    assert.ok(progressListed({ ...base, checksChanged: "score" }) <= progressListed(base));
  });
});

describe("one value, printed on the slide, in the raw notes and on the microsite (decision 786)", async () => {
  const { output, run, dir } = await runFromRecording({ answers: loadAnswers() });
  const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
  const calibration = loadCalibration();
  const first: ReportInput = { run: { ...run, ruleSetVersion: "2026.11-m3" }, calibration, findings: output!.findings, metrics: output!.metrics, manualSteps: output!.manualSteps, scores: scoreDomains(run.modules, output!.findings) };
  // Ninety days on: two rules with an amount fixed, so the score and the money both move.
  const valued = [...new Set(first.findings.filter((f) => f.status === "issue" && f.value.kind !== "not_sized").map((f) => f.ruleId))].slice(0, 2);
  const later = first.findings.map((f): Finding => (valued.includes(f.ruleId) && f.status === "issue" ? { ...f, status: "passed", value: { kind: "not_sized", reason: "Passed." } } : f));
  const sized = first.findings.find((f) => f.status === "issue" && (f.value.kind === "revenue" || f.value.kind === "licence_cost"))!;
  const pennies = first.findings.map((f): Finding => (f === sized && "amount" in f.value ? ({ ...f, value: { ...f.value, amount: (f.value as { amount: number }).amount + 0.4 } } as Finding) : f));
  const recheck = (baseline: ReportInput, findings: Finding[], version = run.ruleSetVersion) =>
    buildReport({ ...first, run: { ...run, ruleSetVersion: version, id: `${run.id}-recheck`, baselineRunId: run.id }, findings, scores: scoreDomains(run.modules, findings), baseline });

  const printed = (report: ReturnType<typeof buildReport>) => {
    const slide = pageText(progressPage(renderContext(pseudonyms, calibration.currency, false), report));
    const section = report.outputs.raw_notes.sections.find((s) => s.key === "progress")!;
    const notes = report.outputs.raw_notes.versions.find((v) => v.id === section.currentVersionId)!;
    const pages = buildMicrositePages(report, pseudonyms).pages;
    const site = pageText(pages.find((p) => p.slug === "progress")!.html);
    return { slide, notes, site, pages };
  };
  const count = (text: string, s: string) => text.split(s).length - 1;

  const cases: Array<[string, () => ReturnType<typeof buildReport>, ChecksChanged | undefined]> = [
    ["both pairs shown and moved", () => recheck(first, later), "score_and_money"],
    ["the score alone shown (the earlier run's money in another currency) and moved", () => recheck({ ...first, calibration: { ...calibration, currency: calibration.currency === "USD" ? "EUR" : "USD" } }, later), "score"],
    ["the money alone shown (the earlier run not scored) and moved", () => recheck({ ...first, scores: [] }, later), "money"],
    ["nothing moved", () => recheck(first, first.findings), undefined],
    // Decision 791, the review's case: one issue's amount 40p higher, which every page prints alike.
    ["the money 40p apart and the score not moved", () => recheck(first, pennies), undefined],
    ["the versions equal", () => recheck({ ...first, run: { ...first.run, ruleSetVersion: run.ruleSetVersion } }, later), undefined],
    // A run folder's run.json has carried its version since milestone 1 (Run.parse refuses one without), so an empty one
    // stands for a run kept before versions were kept.
    ["a baseline with no version", () => recheck({ ...first, run: { ...first.run, ruleSetVersion: "" } }, later), undefined],
  ];
  for (const [name, make, form] of cases) {
    test(`${name}: ${form ? `the ${form} form` : "nothing"} on every page, and the number check passes`, () => {
      const report = make();
      const p = report.progress!;
      if (name.startsWith("the score alone")) assert.equal(p.worth, undefined, "no money pair");
      if (name.startsWith("the money alone")) assert.equal(p.score.before, null, "no score pair");
      if (name.startsWith("the money 40p")) {
        assert.equal(p.score.before, p.score.after, "the score not moved");
        assert.ok(p.worth && p.worth.before !== p.worth.after && Math.abs(p.worth.after - p.worth.before) < 0.5, `held apart by pence: ${JSON.stringify(p.worth)}`);
      }
      if (form && form !== "money") assert.notEqual(p.score.before, p.score.after, "the score moved");
      if (form && form !== "score") assert.notEqual(p.worth!.before, p.worth!.after, "the money moved");
      assert.equal(p.checksChanged, form);
      assert.equal(checksChangedSentence(p), form ? CHECKS_CHANGED[form] : null);
      const { slide, notes, site, pages } = printed(report);
      for (const [where, text] of [["slide", slide], ["raw notes", notes.body], ["microsite", site]] as const) {
        for (const f of Object.keys(CHECKS_CHANGED) as ChecksChanged[]) assert.equal(count(text, CHECKS_CHANGED[f]), f === form ? 1 : 0, `${where}: ${f}`);
      }
      if (form) {
        // On the slide and the microsite, directly above the line on money.
        assert.ok(directlyAbove(slide, CHECKS_CHANGED[form], MONEY), "slide: directly above the money line");
        if (p.worth) assert.ok(directlyAbove(site, CHECKS_CHANGED[form], MONEY), "microsite: directly above the money line");
      }
      assert.deepEqual(checkNumbers(slide, report.dataset).unmatched, [], "the slide's figures trace");
      assert.deepEqual(notes.numberCheck.unmatched, [], "the raw notes' figures trace");
      assert.deepEqual(micrositeMisses(pages, report, pseudonyms), []);
    });
  }
});
