import { test, describe, before, after } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { strFromU8, unzipSync } from "fflate";
import { buildTickets, buildWorkbook, FOR_REVIEW_NOTE, FOR_REVIEW_SHEET, loadActionLists, recordCounts } from "../../actions/index.ts";
import { buildReport, PROGRESS, type ReportInput } from "../../narrative/sections.ts";
import { buildPlan, issuesOf } from "../../narrative/select.ts";
import { EXECUTIVE_PAGES, loadRun } from "../../render/render-run.ts";
import { renderRawNotesDocx } from "../../render/raw-notes-docx.ts";
import { noLongerScored, progressPage, SCORE_MOVED_UNSCORED } from "../../render/progress.ts";
import { renderContext } from "../../render/html.ts";
import { buildDigest } from "../../digest/build.ts";
import { buildPulseResult } from "../../pulse/result.ts";
import { scoreDomains } from "../scoring.ts";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import type { Finding } from "../../schemas/index.ts";
import { currentPipelineModule, reviewRows, reviewTimes } from "../current-pipeline/index.ts";
import { CHECKS_CHANGED, unscoredMovesOf, progressColumns, progressFigures, progressNoteWeight, progressListed, progressTitles, PROGRESS_LISTED, type Progress, type RuleChange } from "../../progress/compare.ts";
import { micrositePages, pageText } from "../../microsite/pages.ts";
import { attributionNote, type Attribution } from "../../progress/attribution.ts";
import { checkNumbers } from "../../numbercheck/index.ts";
import { executiveHtml, executiveMaxPages } from "../../render/executive.ts";
import { deckRangeFor, fullReportHtml } from "../../render/full-report.ts";
import { launchBrowser, layoutOf, renderPdf } from "../../render/pdf.ts";
import { carryOver } from "../../render/carry-over.ts";
import { domainLabel } from "../../narrative/select.ts";
import type { Score } from "../../schemas/index.ts";
import type { Rule } from "../../engine/rule.ts";

// The owner's approved words, 27 November 2026 (DECISIONS.md 780): the "For review" sheet for stuck-in-stage version
// 4's deals, the note on a score that moved because a check is no longer scored, and "Not checked this time" for the
// open issues a re-check didn't look at.

const RULE = "cur.stuck-in-stage";
const LINE = /^In .+ for \d+(?:\.\d)? (?:day|days|hour|hours), where about three quarters of won deals' stays there ended within \d+(?:\.\d)? (?:day|days|hour|hours)$/;
const sheetsOf = (bytes: Uint8Array): Record<string, string> => {
  const files = unzipSync(bytes);
  const names = [...strFromU8(files["xl/workbook.xml"]!).matchAll(/<sheet name="([^"]+)" sheetId="(\d+)"/g)].map((m) => [m[1]!, m[2]!] as const);
  return Object.fromEntries(names.map(([name, id]) => [name, strFromU8(files[`xl/worksheets/sheet${id}.xml`]!)]));
};
const docText = async (report: ReturnType<typeof buildReport>, pseudonyms: Parameters<typeof renderRawNotesDocx>[1]) => strFromU8(unzipSync(new Uint8Array(await renderRawNotesDocx(report, pseudonyms)))["word/document.xml"]!).replace(/<[^>]+>/g, "");

const on = await runFromRecording({ answers: loadAnswers() });
const off = on;

// As an engine before 781 stored them: stuck-in-stage scored at version 2 (an issue on the synthetic org), the lead
// journey's two checks at their earlier versions, and its own check not run.
const olderStuck = (fs: Finding[]): Finding[] => fs.map((f) => (f.ruleId === RULE ? { ...f, ruleVersion: 2, status: "issue" as const, severity: "high" as const } : f));
const olderLeads = (fs: Finding[]): Finding[] => fs.filter((f) => f.ruleId !== "lead.source-win-rate").map((f) => (f.ruleId === "lead.response-time" ? { ...f, ruleVersion: 1 } : f.ruleId === "lead.no-first-response" ? { ...f, ruleVersion: 2 } : f));

describe("the For review sheet (decision 780)", () => {
  const lists = loadActionLists(on.dir)!;
  const loaded = loadRun(on.dir);
  const report = buildReport(loaded.input);
  const v4 = report.input.findings.find((f) => f.ruleId === RULE)!;

  test("version 4 hands its deals past the line on for review, each in the approved words, and is still a pass in no count", () => {
    assert.deepEqual([v4.ruleVersion, v4.status], [4, "passed"]);
    const review = lists.reviews!;
    assert.equal(review.length, 1);
    assert.equal(review[0]!.findingId, v4.id);
    assert.ok(review[0]!.rows.length > 0 && review[0]!.rows.length <= v4.facts.hits!);
    for (const r of review[0]!.rows) assert.match(r.line, LINE);
    assert.ok(!lists.lists.some((l) => l.ruleId === RULE), "never an issue's list");
    assert.equal(recordCounts(lists)[v4.id], undefined, "no record count, so no 'Records to fix'");
    assert.ok(!issuesOf(report.teamFindings).some((f) => f.ruleId === RULE));
    assert.ok(!buildPlan(report.teamFindings).phases.some((p) => p.findings.some((f) => f.ruleId === RULE)), "not in the plan");
  });

  test("the workbook: a sheet named exactly 'For review', with exactly the approved note, outside Issues; no ticket", () => {
    const sheets = sheetsOf(buildWorkbook(report, loaded.pseudonyms, lists).bytes);
    assert.equal(FOR_REVIEW_SHEET, "For review");
    assert.equal(FOR_REVIEW_NOTE, "Lists to look at in your pipeline reviews. Nothing on these sheets is counted as an issue.");
    assert.ok(sheets["For review"], Object.keys(sheets).join(", "));
    assert.equal(Object.keys(sheets).at(-1), "For review", "after the issues' sheets");
    assert.ok(sheets["For review"]!.includes(`<t xml:space="preserve">${FOR_REVIEW_NOTE}</t>`) || sheets["For review"]!.includes(`<t>${FOR_REVIEW_NOTE}</t>`), sheets["For review"]!.slice(0, 400));
    assert.ok(!sheets["Issues"]!.includes("waited longest"), "not on the Issues sheet");
    assert.doesNotMatch(sheets["For review"]!, /What&apos;s wrong|What's wrong|>Fix</);
    // The line's column has the owner's heading, and no column is left without one (DECISIONS.md 870).
    assert.match(sheets["For review"]!, />Time in stage</);
    assert.doesNotMatch(buildTickets(report, loaded.pseudonyms, lists), /waited longest/, "no ticket");
  });

  test("the raw notes give the sheet's name and note, never 'Records to fix', for it", async () => {
    const text = await docText(report, loaded.pseudonyms);
    const at = text.indexOf("Open deals that have waited longest in their stage");
    assert.ok(at >= 0);
    const entry = text.slice(at, at + 2000);
    assert.ok(entry.includes(`For review${FOR_REVIEW_NOTE}`) || entry.includes(`For review: ${FOR_REVIEW_NOTE}`), entry.slice(0, 900));
  });

  test("the digest carries no deal of it, and no list means no sheet", () => {
    const digest = JSON.stringify(buildDigest({ report, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: report.input.run.asOf }));
    for (const r of lists.reviews![0]!.rows) assert.ok(!digest.includes(r.id));
    assert.ok(!digest.includes(FOR_REVIEW_NOTE) && !digest.includes("stays there ended within"));
    const { reviews: _r, ...none } = lists;
    assert.equal(sheetsOf(buildWorkbook(report, loaded.pseudonyms, none).bytes)["For review"], undefined);
  });

  test("only a finding that ends as a pass keeps its list: a pass the engine can't trust (no segments) keeps none", () => {
    const review = { object: "Opportunity" as const, rows: [{ id: "006000000000001AAA", line: "In Stage for 9 days, where about three quarters of won deals' stays there ended within 3 days" }] };
    const rule = (segmented: boolean): Rule => ({ id: RULE, version: 4, domain: "current_pipeline", title: "T", evaluate: () => ({ outcome: "pass", summary: "S", evidence: on.output!.findings.find((f) => f.ruleId === RULE)!.evidence, ...(segmented ? { segmentExemptReason: "None to segment." } : {}), review }) });
    const run = (segmented: boolean) => analyseExtracts(loadExtracts(on.dir), { modules: [{ ...currentPipelineModule, rules: [rule(segmented)] }] });
    assert.equal(run(true).reviews?.length, 1);
    const untrusted = run(false);
    assert.equal(untrusted.findings.find((f) => f.ruleId === RULE)!.status, "not_measurable");
    assert.equal(untrusted.reviews, undefined);
  });

  test("version 4's summary and title, word for word as approved", () => {
    assert.equal(v4.title, "Open deals that have waited longest in their stage");
    assert.match(v4.summary, /^Open deals that have been in their stage longer than about three quarters of won deals stayed there: \d+ of \d+ \(\d+(?:\.\d)?%\)\.(?: .+?)? Some open deals are usually past this point, because the deals still open at any moment tend to be the slower ones\. Whether this share is a problem depends on what is normal for these stages, which we can't tell from it\.$/);
  });
});

describe("the score-moved note (decision 780)", () => {
  const extracts = loadExtracts(off.dir);
  const run = JSON.parse(readFileSync(join(off.dir, "run.json"), "utf8"));
  const out = analyseExtracts(extracts);
  const inputOf = (findings: Finding[]): ReportInput => ({ run, calibration: loadCalibration(), findings, metrics: out.metrics, manualSteps: out.manualSteps, scores: scoreDomains(run.modules, findings) });
  const recheck = (then: ReportInput, now: ReportInput) => buildReport({ ...now, run: { ...run, id: `${run.id}-recheck`, baselineRunId: run.id }, baseline: then });
  const page = (r: ReturnType<typeof buildReport>) => progressPage(renderContext(loadRun(off.dir).pseudonyms, "GBP", false), r).replace(/&#39;/g, "'");
  const v4 = inputOf(out.findings);
  const v2 = inputOf(olderStuck(out.findings));

  // Since 786, in a note of its own that names the area, rather than after a "Biggest moves" line that could name four.
  test("printed, word for word, in a note naming the area it is true of: scored then, shown and not scored now", () => {
    assert.equal(SCORE_MOVED_UNSCORED, "This area's score moved partly because we no longer score one of its checks.");
    const r = recheck(v2, v4);
    assert.ok(noLongerScored(r, "current_pipeline"));
    const html = page(r);
    assert.match(html, /<p class="note">Current pipeline \d+ to \d+\. This area's score moved partly because we no longer score one of its checks\.<\/p>/);
    assert.equal(html.split(SCORE_MOVED_UNSCORED).length, 2, "once");
  });

  test("never elsewhere: the check scored again, the lead journey's changed checks, a check counted for the first time, no change", () => {
    for (const [name, then, now] of [
      ["scored again", v4, v2],
      ["version 4 both times", v4, v4],
      ["version 2 both times", v2, v2],
      ["the lead journey's checks changed, and one added", inputOf(olderLeads(out.findings)), v4],
      ["the lead journey's checks back to their earlier versions", v4, inputOf(olderLeads(out.findings))],
    ] as const) {
      const r = recheck(then, now);
      assert.ok(!page(r).includes(SCORE_MOVED_UNSCORED), name);
      assert.ok(!r.progress!.areas.some((a) => noLongerScored(r, a.domain)), name);
    }
  });
});

describe("open issues a re-check didn't check: 'Not checked this time' (decision 780)", () => {
  const loaded = loadRun(off.dir);
  const first = loaded.input;
  // The later run didn't run the lead funnel at all.
  const dropped = first.findings.filter((f) => f.domain === "lead_funnel" && f.status === "issue");
  const now: Finding[] = first.findings.filter((f) => f.domain !== "lead_funnel");
  const report = buildReport({ ...first, run: { ...first.run, id: `${first.run.id}-recheck`, baselineRunId: first.run.id }, findings: now, scores: scoreDomains(first.run.modules, now), baseline: first });
  const p = report.progress!;
  const titles = [...new Set(dropped.map((f) => f.title))];

  test("listed apart, in no count of fixed, new, still open or can't tell", () => {
    assert.ok(dropped.length > 0);
    const rules = new Set(dropped.map((f) => f.ruleId));
    assert.deepEqual(new Set(p.notRunNow!.map((c) => c.ruleId)), rules);
    for (const l of [p.fixed, p.added, p.remaining, p.unknown]) assert.ok(!l.some((c) => rules.has(c.ruleId)));
  });

  test("the deck and the raw notes use the portal's approved heading, with the issues' titles", () => {
    const html = page();
    assert.match(html, new RegExp(`<h3>Not checked this time \\(${p.notRunNow!.length}\\)</h3>`));
    for (const c of p.notRunNow!.slice(0, 4)) assert.ok(html.includes(c.title.replace(/'/g, "&#39;")), c.title);
    const raw = report.outputs.raw_notes.versions.map((v) => v.body).join("\n");
    assert.match(raw, new RegExp(`Not checked this time \\(${p.notRunNow!.length}\\):\\n`));
    for (const t of titles) assert.ok(raw.includes(t), t);
    function page() {
      return progressPage(renderContext(loaded.pseudonyms, "GBP", false), report);
    }
  });

  test("the pulse counts them apart: open now is what this run found", () => {
    const c = buildPulseResult(report).counts;
    assert.equal(c.notChecked, new Set(dropped.map((f) => f.ruleId)).size);
    assert.equal(c.openNow, c.stillOpen! + c.new! + (c.firstChecked ?? 0) + (c.changed ?? 0) + (c.stricter ?? 0), "the not-checked ones aren't in open now");
    const same = buildReport({ ...first, run: { ...first.run, id: `${first.run.id}-recheck`, baselineRunId: first.run.id }, baseline: first });
    assert.equal(buildPulseResult(same).counts.notChecked, undefined, "only when there are some");
  });
});

describe("the For review deal line's units and edges (decision 782)", () => {
  const t = (deal: number, line: number) => reviewTimes(deal, line);
  const H = 1 / 24;

  test("the line rounds up and is never 0: under an hour it is 1 hour", () => {
    assert.deepEqual(t(2 * H, 0), { time: "2 hours", line: "1 hour", apart: true }, "line 0");
    assert.deepEqual(t(0.5 * H, 0), { time: "0 hours", line: "1 hour", apart: false });
    assert.deepEqual(t(3 * H, 0.2 * H), { time: "3 hours", line: "1 hour", apart: true }, "line 0.2 hours");
    assert.equal(t(5, 2.04).line, "2.1 days", "up, not to the nearest");
    assert.equal(t(30 * H, 23.2 * H).line, "24 hours");
  });

  test("the deal's time rounds down, in days once it is a day or more, even where the line is in hours", () => {
    assert.equal(t(5.06, 2).time, "5 days");
    assert.deepEqual(t(62, 5 * H), { time: "62 days", line: "5 hours", apart: true }, "never 1488 hours");
    assert.equal(t(23.9 * H, 1).time, "23 hours");
  });

  test("listed only where the two read apart as printed, in one unit", () => {
    assert.deepEqual(t(23.9 * H, 23.2 * H), { time: "23 hours", line: "24 hours", apart: false });
    assert.equal(t(3, 3).apart, false, "exactly on the line");
    assert.equal(t(5 * H, 5 * H).apart, false, "exactly on the line, in hours");
    assert.deepEqual(t(1.0, 0.96), { time: "1 day", line: "24 hours", apart: false }, "1 day against 24 hours");
    assert.deepEqual(t(1.1, 0.96), { time: "1.1 days", line: "24 hours", apart: true });
    assert.equal(t(3.15, 3.11).apart, false, "3.1 against 3.2 days: past the line, but not as printed");
    assert.equal(t(3.35, 3.11).apart, true);
  });

  test("singulars and thousands", () => {
    assert.deepEqual(t(1.05, 0.5), { time: "1 day", line: "12 hours", apart: true });
    assert.deepEqual(t(2.5 * H, 0.01), { time: "2 hours", line: "1 hour", apart: true });
    assert.equal(t(1.5, 1).line, "1 day");
    assert.deepEqual(t(1500.07, 30), { time: "1,500 days", line: "30 days", apart: true });
    assert.equal(t(1500.56, 30).time, "1,500.5 days");
    assert.equal(t(3, 1234.56).line, "1,234.6 days");
  });

  test("the sheet's rows: a deal past its line that reads alike isn't listed; one that reads apart is, in the approved words", () => {
    const deals = [{ Id: "006000000000001AAA", StageName: "Proposal" }, { Id: "006000000000002AAA", StageName: "Proposal" }];
    const days = new Map([[deals[0]!.Id, 2.04], [deals[1]!.Id, 62]]);
    const rows = reviewRows(deals, (d) => days.get(d.Id)!, () => 2);
    assert.deepEqual(rows, [{ id: "006000000000002AAA", line: "In Proposal for 62 days, where about three quarters of won deals' stays there ended within 2 days" }]);
    assert.match(rows[0]!.line, LINE);
  });
});

describe("the For review sheet's owner and line (decision 782)", () => {
  const lists = loadActionLists(on.dir)!;
  const loaded = loadRun(on.dir);
  const base = buildReport(loaded.input);
  const withConsent = (consent: boolean): typeof base => ({ ...base, input: { ...base.input, intake: { ...(base.input.intake ?? ({} as NonNullable<typeof base.input.intake>)), namedRepConsent: consent } } });
  const xml = (text: string) => text.replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
  const cells = (sheet: string) => [...sheet.matchAll(/<t(?: [^>]*)?>([^<]*)<\/t>/g)].map((m) => m[1]!.replace(/&apos;/g, "'").replace(/&quot;/g, '"').replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&amp;/g, "&"));
  const owned = lists.reviews![0]!.rows.filter((r) => r.ownerId && lists.users[r.ownerId]?.name && lists.users[r.ownerId]?.role);

  test("an owner is given by name, with consent recorded or without it (DECISIONS.md 830)", () => {
    assert.ok(owned.length > 0, "a reviewed deal with a named owner who has a role");
    const sheet = (consent: boolean) => sheetsOf(buildWorkbook(withConsent(consent), loaded.pseudonyms, lists).bytes)[FOR_REVIEW_SHEET]!;
    const without = sheet(false);
    const withIt = sheet(true);
    for (const r of owned) {
      const u = lists.users[r.ownerId!]!;
      assert.ok(cells(without).includes(u.name), `named without consent: ${u.name}`);
      assert.ok(cells(withIt).includes(u.name), `named with consent: ${u.name}`);
    }
    assert.ok(cells(without).includes("Owner") && !cells(without).includes("Owner's role"));
    assert.equal(without, withIt, "namedRepConsent decides nothing");
  });

  test("the line is scrubbed in the run folder and its words restored on the sheet", () => {
    const name = owned[0] ? lists.users[owned[0].ownerId!]!.name : Object.values(lists.users)[0]!.name;
    const raw = `In ${name} for 9 days, where about three quarters of won deals' stays there ended within 3 days`;
    const review = { object: "Opportunity" as const, rows: [{ id: "006000000000001AAA", line: raw }] };
    const rule: Rule = { id: RULE, version: 4, domain: "current_pipeline", title: "T", evaluate: () => ({ outcome: "pass", summary: "S", evidence: on.output!.findings.find((f) => f.ruleId === RULE)!.evidence, segmentExemptReason: "None to segment.", review }) };
    const analysed = analyseExtracts(loadExtracts(on.dir), { modules: [{ ...currentPipelineModule, rules: [rule] }] });
    const kept = analysed.reviews![0]!.rows[0]!.line;
    assert.ok(!kept.includes(name), `scrubbed: ${kept}`);
    const scrubbed = loaded.pseudonyms.scrub(raw);
    assert.notEqual(scrubbed, raw);
    const sheet = sheetsOf(buildWorkbook(withConsent(true), loaded.pseudonyms, { ...lists, reviews: [{ ...lists.reviews![0]!, rows: [{ id: "006000000000001AAA", name: null, ownerId: null, line: scrubbed }] }] }).bytes)[FOR_REVIEW_SHEET]!;
    assert.ok(cells(sheet).includes(raw), `restored on the sheet: ${cells(sheet).slice(-3).join(" | ")}`);
    assert.ok(!cells(sheet).includes(scrubbed));
  });
});

describe("the score-moved note's place and truth (decision 782)", () => {
  const extracts = loadExtracts(off.dir);
  const run = JSON.parse(readFileSync(join(off.dir, "run.json"), "utf8"));
  const out = analyseExtracts(extracts);
  const inputOf = (findings: Finding[]): ReportInput => ({ run, calibration: loadCalibration(), findings, metrics: out.metrics, manualSteps: out.manualSteps, scores: scoreDomains(run.modules, findings) });
  const recheck = (then: ReportInput, now: ReportInput) => buildReport({ ...now, run: { ...run, id: `${run.id}-recheck`, baselineRunId: run.id }, baseline: then });
  const pseudonyms = loadRun(off.dir).pseudonyms;
  const page = (r: ReturnType<typeof buildReport>) => progressPage(renderContext(pseudonyms, "GBP", false), r).replace(/&#39;/g, "'");
  const v4 = inputOf(out.findings);
  const v2 = inputOf(olderStuck(out.findings));
  const r = recheck(v2, v4);

  // Decision 786: the area it is true of leaves the "Biggest moves" line for a note of its own, directly after it.
  test("the area it is true of has its own note after the 'Biggest moves' line, even where its move is the biggest", () => {
    assert.deepEqual(r.progress!.unscoredMoves, ["current_pipeline"]);
    const biggest = { ...r, progress: { ...r.progress!, areas: [{ domain: "current_pipeline", before: 10, after: 90 }, { domain: "automation", before: 50, after: 60 }] } };
    const notes = [...page(biggest).matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
    const at = notes.findIndex((n) => n.startsWith("Biggest moves:"));
    assert.equal(notes[at], `Biggest moves: ${domainLabel("automation")} 50 to 60.`);
    assert.equal(notes[at + 1], `${domainLabel("current_pipeline")} 10 to 90. ${SCORE_MOVED_UNSCORED}`);
  });

  test("not where the earlier run's score of the area wasn't measured", () => {
    const unmeasured = { ...v2, scores: v2.scores!.map((s) => (s.domain === "current_pipeline" ? ({ ...s, status: "not_measurable" } as unknown as Score) : s)) };
    const u = recheck(unmeasured, v4);
    assert.ok(!noLongerScored(u, "current_pipeline"));
    assert.equal(u.progress!.unscoredMoves, undefined);
    assert.ok(!page(u).includes(SCORE_MOVED_UNSCORED));
  });

  test("the slide and the number check count the sentence alike: the titles it shows are the ones the overflow figures leave out", () => {
    const p = r.progress!;
    const listed = progressListed(p);
    assert.ok(listed < progressListed({ ...p, unscoredMoves: undefined }) || listed === 1, "the sentence takes room");
    const html = page(r);
    for (const [title, items] of [["Fixed", p.fixed], ["Still open", p.remaining], ["New since then", p.added]] as const) {
      if (!items.length) continue;
      const ul = new RegExp(`<h3>${title} \\(${items.length}\\)</h3><ul>(.*?)</ul>`).exec(html)![1]!;
      const shown = ul.split("<li>").length - 1 - (items.length > listed ? 1 : 0);
      assert.equal(shown, Math.min(listed, items.length), title);
      if (items.length > listed) {
        assert.ok(ul.includes(`And ${items.length - listed} more in the raw notes.`), title);
        assert.ok(progressFigures(p).includes(items.length - listed), title);
        assert.ok(r.dataset.figures.some((f) => f.value === items.length - listed), title);
      }
    }
  });
  // Decision 786: each area the note is true of has a note of its own; with no other area moved, no "Biggest moves" line.
  const notesOf = (html: string) => [...html.matchAll(/<p class="note">([^<]*)<\/p>/g)].map((m) => m[1]!);
  // The number check is fed as buildReport feeds it: the report's figures without its progress ones, then progressFigures
  // of the changed progress (DECISIONS.md 791's review: the report's own set already held every small whole number).
  const others = { ...r.dataset, figures: r.dataset.figures.filter((f) => f.source !== PROGRESS) };
  const fed = (p: Progress) => ({ ...others, figures: [...others.figures, ...progressFigures(p).map((value) => ({ source: PROGRESS, kind: "number" as const, value }))] });
  // Whole numbers nothing else in the run's data backs, so a pair the progress figures don't feed fails the check.
  const free = Array.from({ length: 9900 }, (_, i) => i + 101).filter((n) => !checkNumbers(String(n), others).passed).slice(0, 6);
  const slideWith = (areas: Progress["areas"], unscoredMoves: string[]) => {
    const progress = { ...r.progress!, areas, unscoredMoves };
    const report = { ...r, progress, dataset: fed(progress) };
    return { report, html: page(report), notes: notesOf(page(report)) };
  };
  const traced = (html: string, set: typeof others) => checkNumbers(pageText(html), set).unmatched.map((u) => u.raw);

  test("decision 786: two qualifying areas give two notes, each naming its area, after the 'Biggest moves' line", () => {
    const [a, b, c, d, e, f] = free as [number, number, number, number, number, number];
    const { report, html, notes } = slideWith(
      [{ domain: "current_pipeline", before: b, after: e }, { domain: "activity", before: a, after: f }, { domain: "automation", before: c, after: d }],
      ["activity", "current_pipeline"],
    );
    const at = notes.findIndex((n) => n.startsWith("Biggest moves:"));
    assert.equal(notes[at], `Biggest moves: ${domainLabel("automation")} ${c} to ${d}.`);
    // Largest move first, as the line orders them.
    assert.equal(notes[at + 1], `${domainLabel("activity")} ${a} to ${f}. ${SCORE_MOVED_UNSCORED}`);
    assert.equal(notes[at + 2], `${domainLabel("current_pipeline")} ${b} to ${e}. ${SCORE_MOVED_UNSCORED}`);
    assert.deepEqual(traced(html, report.dataset), [], "the number check passes on the slide");
    assert.ok([a, b, e, f].every((n) => traced(html, others).includes(String(n))), "and fails without the progress figures");
  });

  test("decision 786: only one area moved and it qualifies: no 'Biggest moves' line, only its note", () => {
    const [a, b] = free as [number, number];
    const { report, html, notes } = slideWith([{ domain: "current_pipeline", before: a, after: b }], ["current_pipeline"]);
    assert.ok(!notes.some((n) => n.startsWith("Biggest moves")), notes.join(" | "));
    assert.equal(notes.filter((n) => n === `${domainLabel("current_pipeline")} ${a} to ${b}. ${SCORE_MOVED_UNSCORED}`).length, 1);
    assert.deepEqual(traced(html, report.dataset), [], "the number check passes on the slide");
    assert.ok([a, b].every((n) => traced(html, others).includes(String(n))), "and fails without the progress figures");
  });

  // Review of 786: an area the note is true of but outside the four shown moves gets no note and takes no room.
  test("decision 786: a qualifying area fifth among the moves has no note and no room counted", () => {
    const stuck = (domain: string, ruleVersion: number, id: string) => ({ ...v2.findings.find((f) => f.ruleId === RULE)!, id, domain, ruleVersion });
    const earlier = { findings: [stuck("current_pipeline", 2, "f-a")], scores: [{ status: "measured", domain: "current_pipeline", findingIds: ["f-a"] }] as unknown as Score[] };
    const now = [stuck("current_pipeline", 4, "f-a")];
    const areas = [
      { domain: "activity", before: 20, after: 60 }, { domain: "automation", before: 20, after: 55 }, { domain: "security", before: 20, after: 50 },
      { domain: "adoption", before: 20, after: 45 }, { domain: "current_pipeline", before: 20, after: 22 },
    ];
    const p = { ...r.progress!, areas, unscoredMoves: undefined };
    const found = unscoredMovesOf(p, earlier, now);
    assert.deepEqual(found, [], "not among the four shown");
    const progress = { ...p, ...(found.length ? { unscoredMoves: found } : {}) };
    assert.equal(progressNoteWeight(progress), progressNoteWeight(p), "no room for it");
    assert.ok(!page({ ...r, progress }).includes(SCORE_MOVED_UNSCORED));
    // Moved up among the four, it qualifies, so the test reads the rule and not an empty earlier run.
    assert.deepEqual(unscoredMovesOf({ ...p, areas: areas.map((x) => (x.domain === "current_pipeline" ? { ...x, after: 90 } : x)) }, earlier, now), ["current_pipeline"]);
  });

  test("decision 786: unscoredMovesOf names every shown area the note is true of", () => {
    const stuck = (domain: string, ruleVersion: number, id: string) => ({ ...v2.findings.find((f) => f.ruleId === RULE)!, id, domain, ruleVersion });
    const earlier = { findings: [stuck("current_pipeline", 2, "f-a"), stuck("activity", 2, "f-b")], scores: [{ status: "measured", domain: "current_pipeline", findingIds: ["f-a"] }, { status: "measured", domain: "activity", findingIds: ["f-b"] }] as unknown as Score[] };
    const now = [stuck("current_pipeline", 4, "f-a"), stuck("activity", 4, "f-b")];
    const p = { ...r.progress!, areas: [{ domain: "current_pipeline", before: 59, after: 63 }, { domain: "activity", before: 66, after: 74 }, { domain: "automation", before: 50, after: 52 }] };
    assert.deepEqual(unscoredMovesOf(p, earlier, now), ["activity", "current_pipeline"]);
  });
});

describe("'Not checked this time' reaches the microsite and the number check (decision 782)", () => {
  const item = (i: number): RuleChange => ({ ruleId: `x.rule-${i}`, title: `A check not run this time number ${i}`, findingIds: [`x.rule-${i}`] });
  const bare: Progress = { baselineRunId: "hc-1", baselineAsOf: "2026-01-01", score: { before: null, after: null }, fixed: [], remaining: [], added: [], unknown: [], notRunNow: Array.from({ length: 37 }, (_, i) => item(i)), areas: [], storage: null };

  test("its count, its overflow and its titles are figures and text the number check holds", () => {
    assert.ok(progressFigures(bare).includes(37), "the count");
    assert.ok(progressFigures(bare).includes(37 - progressListed(bare)), "the overflow");
    for (const c of bare.notRunNow!) assert.ok(progressTitles(bare).includes(c.title));
  });

  test("the microsite's progress page lists them under the approved heading", () => {
    const loaded = loadRun(off.dir);
    const first = loaded.input;
    const now = first.findings.filter((f) => f.domain !== "lead_funnel");
    const report = buildReport({ ...first, run: { ...first.run, id: `${first.run.id}-recheck`, baselineRunId: first.run.id }, findings: now, scores: scoreDomains(first.run.modules, now), baseline: first });
    const n = report.progress!.notRunNow!.length;
    const html = micrositePages(report, loaded.pseudonyms).map((p) => p.html).join("\n");
    assert.ok(html.includes(`<h2>Not checked this time (${n})</h2>`), "heading");
    for (const c of report.progress!.notRunNow!) assert.ok(html.includes(c.title.replace(/'/g, "&#39;")), c.title);
  });
});

describe("the re-check slide fits at its fullest that a list's titles can hold (decision 782)", () => {
  const loaded = loadRun(off.dir);
  const run = JSON.parse(readFileSync(join(off.dir, "run.json"), "utf8"));
  const extracts = loadExtracts(off.dir);
  const out = analyseExtracts(extracts);
  const inputOf = (findings: Finding[]): ReportInput => ({ ...loaded.input, findings, metrics: out.metrics, manualSteps: out.manualSteps, scores: scoreDomains(run.modules, findings) });
  const report = buildReport({ ...inputOf(out.findings), run: { ...run, id: `${run.id}-recheck`, baselineRunId: run.id }, baseline: inputOf(olderStuck(out.findings)) });
  // The longest title any finding has, on every title; every list longer than it shows; every note at its longest.
  const longest = report.teamFindings.reduce((a, f) => (f.title.length > a.length ? f.title : a), "");
  const ids = report.teamFindings.filter((f) => f.status === "issue").map((f) => f.id);
  const items = (tag: string): RuleChange[] => Array.from({ length: 99 }, (_, i) => ({ ruleId: `${tag}.${i}`, title: longest, findingIds: [ids[i % ids.length]!] }));
  const areas = ["revenue_opportunities", "security", "adoption", "historic_pipeline"];
  // "sentence": the score-moved note on one area; "twoNotes": on two (786); "checks": the sentence that our checks changed (786).
  // "unscored": one of the changed checks read now at a version we show and don't score, so the plainer note (806).
  // "couldCheck": the first-time note in its longer form, one of them under a check the earlier run couldn't measure (809).
  // "attribution": the note on what moved the score (DECISIONS.md 865), at the longest of its forms the slide's pair allows:
  // T3 or T4 with the cap, each with T2 after it, every count 99 and every part two digits. With 866's cases: T4 with the
  // cap followed by what new issues took off and T2 (341 characters), new issues with no fixes, and a score that
  // stayed. With 867's zero form: T4 with the cap, the zero form and T2 (the longest, 366 characters), T3 and "stayed
  // at" each with the zero form and T2.
  type Note = "moves" | "sentence" | "twoNotes" | "unknown" | "firstTime" | "couldCheck" | "changed" | "unscored" | "stricter" | "storage" | "checks" | "attribution";
  const ATTRIBUTION_FORMS: Attribution[] = [
    { baselineRunId: "hc-1", cappedNow: false, areas: [], overall: { before: 100, after: 49, fixedPts: 99, newPts: -99, restPts: -51, fixedRules: 99, newRules: 99 } },
    { baselineRunId: "hc-1", cappedNow: true, areas: [], overall: { before: 100, after: 49, fixedPts: 0, newPts: -10, restPts: -41, fixedRules: 99, newRules: 99 } },
    { baselineRunId: "hc-1", cappedNow: false, areas: [], overall: { before: 100, after: 49, fixedPts: 0, newPts: -10, restPts: -41, fixedRules: 0, newRules: 99 } },
    { baselineRunId: "hc-1", cappedNow: false, areas: [], overall: { before: 49, after: 49, fixedPts: 50, newPts: -99, restPts: 49, fixedRules: 99, newRules: 99 } },
    // Decision 867: new issues that cost no whole point, said in the zero form after T4 with the cap, T3 and "stayed at".
    { baselineRunId: "hc-1", cappedNow: true, areas: [], overall: { before: 100, after: 49, fixedPts: 0, newPts: 0, restPts: -51, fixedRules: 99, newRules: 99 } },
    { baselineRunId: "hc-1", cappedNow: false, areas: [], overall: { before: 100, after: 49, fixedPts: 48, newPts: 0, restPts: -99, fixedRules: 99, newRules: 99 } },
    { baselineRunId: "hc-1", cappedNow: false, areas: [], overall: { before: 49, after: 49, fixedPts: 50, newPts: 0, restPts: -50, fixedRules: 99, newRules: 99 } },
  ];
  const LONGEST_ATTRIBUTION = ATTRIBUTION_FORMS.reduce((a, b) => (attributionNote(b)!.length > attributionNote(a)!.length ? b : a));
  const fullest = (lists: 3 | 4, notes: Note[]): Progress => {
    const has = new Set(notes);
    return {
      ...report.progress!,
      score: { before: 100, after: 49 },
      worth: { before: 12_345_678, after: 9_876_543 },
      fixed: items("f"), remaining: items("r"), added: items("a"),
      ...(lists === 4 ? { notRunNow: items("n") } : { notRunNow: undefined }),
      unknown: has.has("unknown") ? items("u") : [],
      newlyMeasured: has.has("firstTime") || has.has("couldCheck") ? items("m") : undefined,
      unmeasuredBefore: has.has("couldCheck") ? ["m.0"] : has.has("firstTime") ? [] : undefined,
      ruleChanged: has.has("changed") ? items("c") : undefined,
      // Every changed check a scored pass, so the note at its longest ("and they pass now"), as measured for 782 (806).
      changedUnscored: has.has("changed") ? (has.has("unscored") ? ["c.0"] : []) : undefined,
      stricter: has.has("stricter") ? items("s") : undefined,
      areas: has.has("moves") ? areas.map((domain, i) => ({ domain, before: 100, after: 10 + i })) : [],
      unscoredMoves: has.has("twoNotes") ? [areas[2]!, areas[3]!] : has.has("sentence") ? [areas[3]!] : undefined,
      checksChanged: has.has("checks") ? "score_and_money" : undefined,
      attribution: has.has("attribution") ? LONGEST_ATTRIBUTION : undefined,
      storage: has.has("storage") ? { compared: ["Data storage", "File storage"].map((label) => ({ label, then: { used: 1_234_567, max: 1_000_000 }, now: { used: 9_876_543, max: 1_000_000 }, days: 365, average: 712_345 })) } : null,
    };
  };
  let browser: Awaited<ReturnType<typeof launchBrowser>> | undefined;
  before(async () => {
    browser = await launchBrowser();
  });
  after(() => browser?.close());
  const cases: Array<[3 | 4, Note[]]> = [
    [4, ["moves", "sentence", "unknown", "changed", "storage"]],
    [4, ["storage"]],
    [4, ["moves", "sentence", "unknown"]],
    [3, ["moves", "sentence", "unknown", "firstTime", "changed", "storage"]],
    [3, ["moves", "unknown", "changed", "storage"]],
    [3, ["moves", "sentence", "unknown", "storage"]],
    // Decision 786's notes, by the table measured again with them.
    [3, ["moves", "twoNotes", "checks", "storage"]],
    [4, ["moves", "twoNotes", "checks"]],
    [3, ["checks", "unknown", "changed"]],
    // Decision 809's longer first-time note.
    [3, ["moves", "sentence", "unknown", "couldCheck", "changed", "storage"]],
  ];
  // Decision 865: each of those again with the note on what moved the score at its longest, the note beside each other
  // note alone, and sets at the last weight a title still fits, so the table is measured with it at every weight a set
  // with it can have. A set it takes to the weight where not one title fits alone (9 with three lists, 8 with four)
  // goes to the documents job's call below, which carries the slide over (783).
  const NO_TITLE_FITS = { 3: 9, 4: 8 } as const;
  const withAttribution: Array<[3 | 4, Note[]]> = [
    ...cases.map(([lists, notes]): [3 | 4, Note[]] => [lists, [...notes, "attribution"]]),
    ...([3, 4] as const).flatMap((lists) => (["moves", "unknown", "firstTime", "changed", "stricter", "storage", "checks"] as const).map((n): [3 | 4, Note[]] => [lists, [n, "attribution"]])),
    [3, ["attribution"]], [4, ["attribution"]],
    [3, ["moves", "unknown", "changed", "storage", "attribution"]], [4, ["moves", "unknown", "firstTime", "changed", "attribution"]],
    [3, ["moves", "sentence", "unknown", "changed", "checks", "attribution"]], [4, ["storage", "checks", "unknown", "attribution"]],
  ];
  const carriedWithAttribution = withAttribution.filter(([lists, notes]) => progressNoteWeight(fullest(lists, notes)) >= NO_TITLE_FITS[lists]);
  cases.push(...withAttribution.filter((c) => !carriedWithAttribution.includes(c)));
  for (const [lists, notes] of cases) {
    test(`${lists} lists, ${notes.join(", ")}: no layout problem on either deck`, async () => {
      const r = { ...report, progress: fullest(lists, notes) };
      assert.equal(progressColumns(r.progress), lists);
      assert.ok(progressListed(r.progress) <= PROGRESS_LISTED);
      for (const [deck, html] of [["executive", executiveHtml(r, loaded.pseudonyms)], ["full", fullReportHtml(r, loaded.pseudonyms)]] as const) {
        const parts = html.split(/(?=<section class="page[ "])/);
        const slide = parts.find((x) => x.includes("What has changed"))!;
        assert.ok(slide.includes(`${longest.replace(/'/g, "&#39;")}`), deck);
        const layout = await layoutOf(browser!, `${parts[0]}${slide.replace(/<\/body>[\s\S]*$/, "")}</body></html>`, { minPages: 1, maxPages: 1 });
        assert.deepEqual(layout.problems, [], `${deck}: ${JSON.stringify(layout.problems)}`);
      }
    });
  }

  // Decision 783: where not one title a list fits the slide alone, the documents job's own call (printDocuments in
  // render-run.ts: renderPdf, the whole deck, carry-over on) continues the notes on a second slide with no layout problem.
  // Decision 786: every note now possible, two score-moved notes and the sentence that our checks changed among them.
  const ALL: Note[] = ["moves", "twoNotes", "unknown", "firstTime", "changed", "stricter", "storage", "checks"];
  const BEFORE_786: Note[] = ["moves", "sentence", "unknown", "firstTime", "changed", "stricter", "storage"];
  const heaviest: Array<[3 | 4, Note[]]> = [[3, ALL], [4, ALL], [3, BEFORE_786], [4, BEFORE_786], [4, ["moves", "unknown", "changed", "stricter", "storage"]], [3, [...ALL, "unscored"]], [4, [...ALL, "unscored"]]];
  // Decision 809: every note possible with the first-time note in its longer form.
  const COULD_ALL: Note[] = ALL.map((n) => (n === "firstTime" ? "couldCheck" : n));
  heaviest.push([3, COULD_ALL], [4, COULD_ALL], [3, [...COULD_ALL, "unscored"]], [4, [...COULD_ALL, "unscored"]]);
  // Decision 865: every note possible and the note on what moved the score.
  heaviest.push([3, [...ALL, "attribution"]], [4, [...ALL, "attribution"]], [3, [...COULD_ALL, "unscored", "attribution"]], [4, [...COULD_ALL, "unscored", "attribution"]], ...carriedWithAttribution);
  const NOTE_TEXT: Record<Note, string> = {
    moves: "Biggest moves:",
    sentence: SCORE_MOVED_UNSCORED,
    twoNotes: SCORE_MOVED_UNSCORED,
    checks: CHECKS_CHANGED.score_and_money,
    unknown: "We can't tell yet for 99 more",
    firstTime: "We checked 99 more for the first time",
    couldCheck: "We could check 99 more for the first time",
    changed: "We've changed how we check 99 of the earlier issues",
    unscored: "We've changed how we check 99 of the earlier issues. We can't tell",
    stricter: "We've made 99 of our checks stricter",
    storage: "Data storage:",
    attribution: attributionNote(LONGEST_ATTRIBUTION)!.slice(0, 40),
  };
  for (const [lists, notes] of heaviest) {
    test(`decision 783: ${lists} lists, ${notes.join(", ")}: through the documents job's call, every note once, the slide continued under its heading`, async () => {
      const p = fullest(lists, notes);
      const r = { ...report, progress: p };
      const listed = progressListed(p);
      assert.equal(listed, 1, "not one more title a list fits the slide alone");
      assert.ok(progressFigures(p).includes(99 - listed));
      for (const [deck, html, range] of [
        ["executive", executiveHtml(r, loaded.pseudonyms), { min: EXECUTIVE_PAGES.min, max: executiveMaxPages(r) }],
        ["full", fullReportHtml(r, loaded.pseudonyms), deckRangeFor(r.input.run)],
      ] as const) {
        const printed = await renderPdf(browser!, html, { minPages: range.min, maxPages: range.max, carryOver: true });
        assert.deepEqual(printed.layout.problems, [], `${deck}: ${JSON.stringify(printed.layout.problems)}`);
        // The same steps renderPdf takes, on a page kept open, to read what the slide and its continuation say.
        const context = await browser!.newContext({ javaScriptEnabled: true, offline: true });
        try {
          const page = await context.newPage();
          await page.setContent(html, { waitUntil: "load" });
          await page.evaluate(() => document.fonts.ready.then(() => undefined));
          await page.emulateMedia({ media: "print" });
          await carryOver(page);
          const texts = await page.evaluate(() => [...document.querySelectorAll("section.page")].map((el) => (el as HTMLElement).innerText));
          const at = texts.findIndex((t) => t.includes("What has changed"));
          const continued = texts.slice(at + 1).filter((t) => t.includes("What has changed, continued"));
          // A set here only for the note's weight (866: 3, measured, since 2 overflows) can fit its one title on the slide
          // with nothing to carry; every note must still be on it once, below.
          if (deck === "full" && !carriedWithAttribution.some(([, n]) => n === notes)) assert.ok(continued.length >= 1, "the full report's slide is continued");
          for (const t of continued) assert.ok(t.includes("Since your last health check"), `${deck}: the eyebrow on the continued slide`);
          const slide = [texts[at]!, ...continued].join("\n");
          const count = (needle: string) => slide.split(needle).length - 1;
          for (const n of notes) assert.equal(count(NOTE_TEXT[n]), n === "twoNotes" ? 2 : 1, `${deck}: ${n} once`);
          // The longest form where every changed check is a scored pass; never "pass now" beside an unscored one (806).
          if (notes.includes("changed")) assert.equal(count("and they pass now"), notes.includes("unscored") ? 0 : 1, `${deck}: the note's form`);
          // The "Biggest moves" line names only the areas without a note of their own (786).
          if (notes.includes("twoNotes")) assert.equal(count(`${domainLabel(areas[2]!)} 100 to 12.`), 1, `${deck}: the third area in its own note`);
          if (notes.includes("storage")) assert.equal(count("File storage:"), 1, `${deck}: storage once`);
          assert.equal(count("Some of the change in money can come from the business itself"), 1, `${deck}: the money line once`);
          assert.equal(count(longest), lists * listed, `${deck}: the titles shown are progressListed's`);
          assert.equal(count(`And ${99 - listed} more in the raw notes.`), lists, `${deck}: the overflow the number check holds`);
        } finally {
          await context.close();
        }
      }
    });
  }
});
