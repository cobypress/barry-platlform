import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { DIFFICULTY_WORDS } from "../../fix/difficulty.ts";
import { micrositePages } from "../../microsite/pages.ts";
import { extractFigures } from "../../numbercheck/index.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { buildPlan } from "../../narrative/select.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import type { Finding } from "../../schemas/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { executiveHtml } from "../executive.ts";
import { fullReportHtml } from "../full-report.ts";
import { difficultySpan } from "../html.ts";
import { onePagerHtml } from "../one-pager.ts";

// DECISIONS.md 841: every list of actions a customer's document prints says each action's difficulty beside its owner,
// in the words its card prints, and nothing at all where the finding has none (714: no difficulty without hours).

const { output, run, dir } = await runFromRecording({ answers: loadAnswers() });
const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
const base: ReportInput = { run, calibration: loadCalibration(), findings: output!.findings, metrics: output!.metrics, manualSteps: output!.manualSteps };

// The plan doesn't read the difficulty, so setting it moves nothing: the first two actions of days 1 to 30 (the
// one-pager's first two) and the first two quick wins, one of each pair with a difficulty and one without.
const plan = buildPlan(buildReport(base).teamFindings);
const [withOne, without] = plan.phases[0]!.findings as [Finding, Finding];
const [quickWithOne, quickWithout] = plan.quickWins as [Finding, Finding];
const set: Record<string, Finding["difficulty"] | null> = { [withOne.id]: "needs_planning", [without.id]: null, [quickWithOne.id]: "project", [quickWithout.id]: null };
const findings = base.findings.map((f) => {
  if (!(f.id in set)) return f;
  const { difficulty: _, ...rest } = f;
  return set[f.id] ? { ...rest, difficulty: set[f.id]! } : rest;
});
const report = buildReport({ ...base, findings });
const pick = (f: Finding): Finding => report.teamFindings.find((x) => x.id === f.id)!;

const esc = (s: string): string => s.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/"/g, "&quot;").replace(/'/g, "&#39;");
/** The list item that opens with the finding's title, from a list of the given markup. */
function itemOf(html: string, list: RegExp, f: Finding): string {
  const items = [...html.matchAll(list)].flatMap((m) => m[1]!.split("<li>").slice(1).map((li) => li.split("</li>")[0]!));
  const found = items.filter((li) => li.startsWith(`<strong>${esc(f.title)}.</strong>`));
  assert.equal(found.length, 1, `${f.title}: ${found.length} items`);
  return found[0]!;
}
const wordsOf = (f: Finding): string => DIFFICULTY_WORDS[f.difficulty!];
const anyWords = new RegExp(Object.values(DIFFICULTY_WORDS).join("|"));

test("the fixture has one finding with a difficulty and one without, in each pair, and distinct titles", () => {
  assert.equal(pick(withOne).difficulty, "needs_planning");
  assert.equal(pick(without).difficulty, undefined);
  assert.equal(pick(quickWithOne).difficulty, "project");
  assert.equal(pick(quickWithout).difficulty, undefined);
  assert.equal(new Set([withOne, without, quickWithOne, quickWithout].map((f) => f.title)).size, 4);
  // The words a card prints for it are the words a list prints.
  assert.equal(difficultySpan(pick(withOne)), `<span class="difficulty">${wordsOf(pick(withOne))}</span>`);
});

/** Each list: its items, and how the owner is printed in it with and without the difficulty. */
type Case = { name: string; html: () => string; list: RegExp; owner: (f: Finding, words: string) => string; pair: [Finding, Finding] };
const span = (cls: string) => (f: Finding, words: string) => `<span class="${cls}">${esc(words ? `${words}. ${f.owner}` : f.owner)}</span>`;
const CASES: Case[] = [
  { name: "the executive summary's plan list", html: () => executiveHtml(report, pseudonyms), list: /<section class="phase">[\s\S]*?<ul>([\s\S]*?)<\/ul>/g, owner: span("owner"), pair: [withOne, without] },
  { name: "the executive summary's quick wins", html: () => executiveHtml(report, pseudonyms), list: /<section class="phase quick">[\s\S]*?<ul>([\s\S]*?)<\/ul>/g, owner: span("owner"), pair: [quickWithOne, quickWithout] },
  { name: "the full report's plan action list", html: () => fullReportHtml(report, pseudonyms), list: /<ul class="action-list[^"]*">([\s\S]*?)<\/ul>/g, owner: span("owner"), pair: [withOne, without] },
  { name: "the full report's quick wins", html: () => fullReportHtml(report, pseudonyms), list: /<div class="quick-panel">[\s\S]*?<ul class="action-list">([\s\S]*?)<\/ul>/g, owner: span("owner"), pair: [quickWithOne, quickWithout] },
  {
    name: "the one-pager's three things to do first",
    html: () => onePagerHtml(report, pseudonyms),
    list: /<ol class="do">([\s\S]*?)<\/ol>/g,
    owner: (f, words) => `<span class="owner">${esc(`${words ? `${words}. ` : ""}${f.owner}, days 1 to 30`)}</span>`,
    pair: [withOne, without],
  },
  { name: "the microsite's quick wins", html: () => micrositePages(report, pseudonyms).find((p) => p.slug === "plan")!.html, list: /<div class="good">[\s\S]*?<ul>([\s\S]*?)<\/ul>/g, owner: span("muted"), pair: [quickWithOne, quickWithout] },
  { name: "the microsite's plan list", html: () => micrositePages(report, pseudonyms).find((p) => p.slug === "plan")!.html, list: /<h2>Days 1 to 30[^<]*<\/h2><ul>([\s\S]*?)<\/ul>/g, owner: span("muted"), pair: [withOne, without] },
];

describe("difficulty beside every listed recommendation (DECISIONS.md 841)", () => {
  for (const { name, html, list, owner, pair } of CASES) {
    test(`${name}: the difficulty as its card says it, and nothing where there is none`, () => {
      const page = html();
      const [has, hasNot] = pair.map(pick) as [Finding, Finding];
      const item = itemOf(page, list, has);
      assert.ok(item.includes(owner(has, wordsOf(has))), `${name}: ${item}`);
      const bare = itemOf(page, list, hasNot);
      assert.ok(bare.includes(owner(hasNot, "")), `${name}: ${bare}`);
      // No stray separator or space where there's no difficulty.
      assert.doesNotMatch(bare, anyWords, name);
      assert.doesNotMatch(bare, /> ?\. |\.\s*\./, name);
    });
  }

  test("the documents with cards print the same words on the card", () => {
    const f = pick(withOne);
    // The full report has a card or slide for every issue; its meta line carries the span.
    const deck = fullReportHtml(report, pseudonyms);
    const card = deck.split(/<section |<article /).find((s) => s.includes(`<h3>${esc(f.title)}</h3>`) || s.includes(`<h2>${esc(f.title)}</h2>`));
    assert.ok(card?.includes(difficultySpan(f)), "the full report's card");
    const summary = executiveHtml(report, pseudonyms).split("<article ").find((s) => s.includes(`<h3>${esc(f.title)}</h3>`));
    if (summary) assert.ok(summary.includes(difficultySpan(f)), "the executive summary's card");
    const issues = micrositePages(report, pseudonyms).find((p) => p.slug === "issues")!.html;
    assert.ok(issues.includes(`<span>${wordsOf(f)}</span>`));
  });

  test("the words hold no figure the number check would read, beside an owner or not", () => {
    for (const words of Object.values(DIFFICULTY_WORDS)) {
      assert.doesNotMatch(words, /\d/);
      assert.deepEqual(extractFigures(words).figures, [], words);
      assert.deepEqual(extractFigures(`${words}. Head of sales, days 1 to 30`).figures.map((x) => x.raw), extractFigures("Head of sales, days 1 to 30").figures.map((x) => x.raw), words);
    }
  });
});
