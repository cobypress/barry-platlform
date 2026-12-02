import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { strFromU8, unzipSync } from "fflate";
import { buildTickets, buildWorkbook, loadActionLists } from "../../actions/index.ts";
import { buildDigest } from "../../digest/build.ts";
import { micrositePages } from "../../microsite/pages.ts";
import { Intake } from "../../narrative/intake.ts";
import { buildReport, namedOf, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { buildPlan, issuesOf, topIssues } from "../../narrative/select.ts";
import { chapterSlide } from "../chapter.ts";
import { renderContext } from "../html.ts";
import { escapeXml } from "../format.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import { buildPulseResult } from "../../pulse/result.ts";
import { buildScanResult } from "../../scan/result.ts";
import type { Finding } from "../../schemas/index.ts";
import { runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { executiveHtml } from "../executive.ts";
import { fullReportHtml } from "../full-report.ts";
import { onePagerHtml, ONE_PAGER_PAGES } from "../one-pager.ts";
import { executiveMaxPages } from "../executive.ts";
import { deckRangeFor } from "../full-report.ts";
import { EXECUTIVE_PAGES } from "../render-run.ts";
import { launchBrowser, renderPdf } from "../pdf.ts";
import { pageDataset, printableName } from "../page-dataset.ts";

// Decision 830: the customer's own documents print a finding's own words as
// stored, a person's token put back as the name, while everything that picks,
// orders or counts findings, the prose, and everything stored by us or sent to
// Claude stays at team level. "Team" below is the report printed as it was
// before 830: every finding's words at team level.

const { output, run, dir } = await runFromRecording({ answers: loadAnswers() });
const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
const lists = loadActionLists(dir);
const intake = Intake.parse({ customerName: "Synthetic Co", summary: "Forecasts are unreliable.", statedProblems: [], capturedBy: "Synthetic Consultant", capturedAt: "2026-10-30T09:00:00.000Z" });
const base: ReportInput = { run, calibration: loadCalibration(), findings: output!.findings, metrics: output!.metrics, manualSteps: output!.manualSteps, intake };
const people = pseudonyms.entries().filter((e) => e.token.startsWith("[[user:") && e.name.includes(" ") && e.name !== "Unknown user");
// The synthetic org's admin, whom cfg.setup-change-concentration names: "[[user:U0004]] made 90% of 30 setup changes".
const JO = pseudonyms.entries().find((e) => e.name === "Jo Ellis")!;

/** The report as printed before 830: each finding's words at team level. */
const team = (report: BuiltReport): BuiltReport => ({ ...report, namedFindings: report.teamFindings });
/** The references a page shows, in order: one per finding (or figure) it lists. */
const refs = (html: string): string[] => [...html.matchAll(/data-ref>([^<]+)</g)].map((m) => m[1]!);
const sheetsOf = (bytes: Uint8Array): string => Object.entries(unzipSync(bytes)).filter(([k]) => k.startsWith("xl/worksheets/sheet")).map(([, v]) => strFromU8(v)).join("\n");

/**
 * The synthetic org's findings with a person's token planted in the words the
 * executive summary and the one-pager print: the first sentence of the
 * recommendation of the plan's first action and of the top issue. Nothing on
 * the synthetic org puts a token there by itself.
 */
function planted(token = JO.token, extra: (f: Finding) => Partial<Finding> = () => ({})): ReportInput {
  const first = buildReport(base);
  const plan = buildPlan(first.teamFindings, first.added).phases.find((p) => p.findings.length)!.findings[0]!;
  const top = topIssues(first.teamFindings, 1, first.added)[0]!;
  const ids = new Set([plan.id, top.id]);
  return { ...base, findings: base.findings.map((f) => (ids.has(f.id) ? { ...f, recommendation: `Ask ${token} to lead this. ${f.recommendation}`, ...extra(f) } : f)) };
}

describe("the customer's documents print a person's name in a finding's own words (DECISIONS.md 830)", () => {
  const report = buildReport(planted());

  test("the full health check: the setup changes finding names the admin, where it said one person", () => {
    const named = fullReportHtml(report, pseudonyms);
    const before = fullReportHtml(team(report), pseudonyms);
    assert.ok(named.includes(`${JO.name} made 90% of 30 setup changes`));
    assert.ok(before.includes("One person made 90% of 30 setup changes"));
    assert.ok(!before.includes(JO.name));
  });

  test("the executive summary and the one-pager: the planted recommendation names the person", () => {
    for (const [doc, make] of [["executive", executiveHtml], ["one-pager", onePagerHtml]] as const) {
      const named = make(report, pseudonyms);
      const before = make(team(report), pseudonyms);
      assert.ok(named.includes(`Ask ${JO.name} to lead this.`), doc);
      assert.ok(before.includes("Ask one person to lead this."), doc);
      assert.ok(!before.includes(JO.name), doc);
      assert.doesNotMatch(named, /\[\[/, doc);
    }
  });

  test("the action lists and the tickets name the admin in the finding's words", () => {
    assert.ok(buildTickets(report, pseudonyms, lists).includes(`${JO.name} made 90% of 30 setup changes`));
    assert.ok(sheetsOf(buildWorkbook(report, pseudonyms, lists).bytes).includes(`Ask ${JO.name} to lead this.`));
  });

  test("the microsite's pages: the setup changes finding and the planted recommendation name the person (DECISIONS.md 832)", () => {
    const named = JSON.stringify(micrositePages(report, pseudonyms));
    const before = JSON.stringify(micrositePages(team(report), pseudonyms));
    assert.ok(named.includes(`${JO.name} made 90% of 30 setup changes`) && named.includes(`Ask ${JO.name} to lead this.`));
    assert.ok(before.includes("One person made 90% of 30 setup changes") && before.includes("Ask one person to lead this."));
    assert.ok(!before.includes(JO.name));
    assert.deepEqual(refs(named), refs(before), "the same references in the same order");
  });

  test("nothing but a finding's own words names anyone: printed at team level, no document names a person", () => {
    for (const make of [executiveHtml, fullReportHtml, onePagerHtml, (r: BuiltReport, p: Pseudonymiser) => JSON.stringify(micrositePages(r, p))]) {
      const html = make(team(report), pseudonyms);
      for (const p of people) assert.ok(!html.includes(p.name), p.name);
    }
  });
});

describe("what a document shows, and in what order, is unchanged: only the words of each (DECISIONS.md 830)", () => {
  for (const [label, input] of [["the synthetic org", base], ["with a planted name", planted()]] as const) {
    test(`${label}: the same references in the same order in all three PDFs`, () => {
      const report = buildReport(input);
      for (const make of [executiveHtml, fullReportHtml, onePagerHtml]) {
        const shown = refs(make(report, pseudonyms));
        assert.ok(shown.length > 0);
        assert.deepEqual(shown, refs(make(team(report), pseudonyms)));
      }
    });
  }

  test("a finding about one person still stays out of the executive top list, with its title naming them", () => {
    const first = buildReport(base);
    const top = topIssues(first.teamFindings, 1, first.added)[0]!;
    const input = { ...base, findings: base.findings.map((f) => (f.id === top.id ? { ...f, title: `${f.title} for ${JO.token}` } : f)) };
    const report = buildReport(input);
    assert.equal(report.teamFindings.find((f) => f.id === top.id)!.title, `${top.title} for a single person`);
    assert.ok(!topIssues(report.teamFindings, 5, report.added).some((f) => f.id === top.id));
    const table = executiveHtml(report, pseudonyms).split("What matters most")[1]!.split("</table>")[0]!;
    assert.ok(!table.includes(JO.name) && !table.includes("a single person"));
    assert.deepEqual(refs(executiveHtml(report, pseudonyms)), refs(executiveHtml(team(report), pseudonyms)));
  });

  test("the tickets list every issue in the same order whatever a finding's words say", () => {
    const rows = (csv: string) => csv.split(/\r\n(?=")/).slice(1).map((l) => l.split('","')[0]);
    const named = buildTickets(buildReport(planted()), pseudonyms, lists);
    const plain = buildTickets(buildReport(base), pseudonyms, lists);
    assert.deepEqual(rows(named), rows(plain));
  });
});

describe("what stays by role reads the team-level findings only (DECISIONS.md 830)", () => {
  const report = buildReport(planted());
  const madeAt = "2026-11-04T18:00:00.000Z";
  const outputs = (r: BuiltReport) => ({
    digest: JSON.stringify(buildDigest({ report: r, pseudonyms, inventory: null, madeAt })),
    pulse: JSON.stringify(buildPulseResult(r)),
    scan: JSON.stringify(buildScanResult(r)),
  });

  test("the digest, the pulse result and the scan result are byte for byte as printed at team level", () => {
    const named = outputs(report);
    const before = outputs(team(report));
    for (const key of Object.keys(named) as Array<keyof typeof named>) assert.equal(named[key], before[key], key);
  });

  test("none of them holds the name of any of the org's people, nor a person's token", () => {
    for (const [key, text] of Object.entries(outputs(report))) {
      for (const p of people) assert.ok(!text.includes(p.name), `${key}: ${p.name}`);
      assert.ok(!text.includes(JO.token), key);
    }
  });
});

describe("a 40-character name in every person slot still fits every page (DECISIONS.md 830)", () => {
  test("the executive summary, the full health check and the one-pager pass every layout and number check", async () => {
    // Every one of the org's people renamed to a different 40-character name, and the planted recommendations too.
    const long = new Pseudonymiser(pseudonyms.entries().map((e, i) => (e.token.startsWith("[[user:") ? { ...e, name: `${String.fromCharCode(65 + (i % 26))}aximilian Alexander Fitzgerald-Worthing` } : e)));
    assert.ok(long.entries().filter((e) => e.token.startsWith("[[user:")).every((e) => e.name.length === 40));
    const report = buildReport(planted());
    const dataset = pageDataset(report.dataset, long);
    const browser = await launchBrowser();
    try {
      const deck = deckRangeFor(report.input.run);
      for (const [doc, html, range] of [
        ["executive", executiveHtml(report, long), { minPages: EXECUTIVE_PAGES.min, maxPages: executiveMaxPages(report), carryOver: true }],
        ["full", fullReportHtml(report, long), { minPages: deck.min, maxPages: deck.max, carryOver: true }],
        ["one-pager", onePagerHtml(report, long), { minPages: ONE_PAGER_PAGES.min, maxPages: ONE_PAGER_PAGES.max }],
      ] as const) {
        assert.ok(/[A-Z]aximilian Alexander Fitzgerald-Worthing/.test(html), `${doc} prints a long name`);
        const { layout } = await renderPdf(browser, html, { ...range, dataset });
        assert.deepEqual(layout.problems, [], `${doc}: ${JSON.stringify(layout.problems.slice(0, 5))}`);
      }
    } finally {
      await browser.close();
    }
  });
});

describe("which names a checked document may print (DECISIONS.md 834)", () => {
  test("a name the number check reads as a figure to trace is not printable; letters, or letters-and-digits words, are", () => {
    for (const name of ["Jo Ellis", "Maximilian Alexander Fitzgerald-Worthing", "Unit4 Okafor"]) assert.equal(printableName(name), true, name);
    for (const name of ["3M Li", "24 Seven Jones", "Agent 9173 Smith", "Bo 9173 Smith"]) assert.equal(printableName(name), false, name);
  });
});

describe("a page is measured on the words it prints (DECISIONS.md 837)", () => {
  const LONG_NAME = "Maximilian Alexander Fitzgerald-Worthing";
  const long = new Pseudonymiser(pseudonyms.entries().map((e) => (e.token === JO.token ? { ...e, name: LONG_NAME } : e)));

  test("what a height reads is the finding as printed, a person's name in place of their token, other tokens left as they were", () => {
    const report = buildReport(planted());
    const r = renderContext(long, "GBP", false, new Map(), new Map(), long.customerWords(), namedOf(report, long));
    const f = report.teamFindings.find((x) => report.namedFindings.find((n) => n.id === x.id)!.recommendation.startsWith(`Ask ${JO.token}`))!;
    assert.ok(f.recommendation.startsWith("Ask one person to lead this."), "picked from the team-level list");
    assert.ok(r.measured(f).recommendation.startsWith(`Ask ${LONG_NAME} to lead this.`));
    assert.equal(r.measure("[[account:A0001]] and [[user:U9999]]"), "[[account:A0001]] and [[user:U9999]]");
  });

  test("a 40-character name in every recommendation adds no layout problem to any PDF that the team-level words don't have", async () => {
    // The reviewer's probe, recommendations only: before 837 the full health check ran two chapter slides past the page.
    const input = { ...base, findings: base.findings.map((f) => (f.recommendation ? { ...f, orgWords: undefined, recommendation: `Ask ${JO.token} to lead this. ${f.recommendation}` } : f)) };
    const report = buildReport(input);
    const dataset = pageDataset(report.dataset, long);
    const browser = await launchBrowser();
    try {
      const deck = deckRangeFor(report.input.run);
      for (const [doc, make, range] of [
        ["executive", (x: BuiltReport) => executiveHtml(x, long), { minPages: EXECUTIVE_PAGES.min, maxPages: executiveMaxPages(report), carryOver: true }],
        ["full", (x: BuiltReport) => fullReportHtml(x, long), { minPages: deck.min, maxPages: deck.max, carryOver: true }],
        ["one-pager", (x: BuiltReport) => onePagerHtml(x, long), { minPages: ONE_PAGER_PAGES.min, maxPages: ONE_PAGER_PAGES.max }],
      ] as const) {
        const html = make(report);
        assert.ok(html.includes(`Ask ${LONG_NAME} to lead this.`), doc);
        const named = await renderPdf(browser, html, { ...range, dataset });
        const before = await renderPdf(browser, make(team(report)), { ...range, dataset });
        const key = (x: { page: number; check: string }) => `${x.page}:${x.check}`;
        const extra = named.layout.problems.filter((x) => !before.layout.problems.some((y) => key(y) === key(x)));
        assert.deepEqual(extra, [], doc);
      }
    } finally {
      await browser.close();
    }
  });
});

describe("the AI readiness slide quotes its finding's title as the slide prints it (DECISIONS.md 837)", () => {
  const first = buildReport(base);
  const pillar = first.readiness.pillars.find((p) => p.quoted)!;
  const id = pillar.quoted!.findingId;
  const report = buildReport({ ...base, findings: base.findings.map((f) => (f.id === id ? { ...f, orgWords: undefined, title: `${f.title.replace(/\.$/, "")} for ${JO.token}` } : f)) });
  const reason = report.readiness.pillars.find((p) => p.key === pillar.key)!.reason;

  test("on the PDF the reason names the person, as the fix list beneath does; the reason as built stays team-level", () => {
    assert.ok(reason.endsWith("for a single person."), reason);
    const html = fullReportHtml(report, pseudonyms);
    const slide = html.split("Could an AI agent work safely here?")[1]!.split("</section>")[0]!;
    const printed = escapeXml(`${reason.slice(0, pillar.quoted!.at)}${reason.slice(pillar.quoted!.at, -"a single person.".length)}${JO.name}.`);
    assert.ok(slide.includes(printed), printed);
    assert.ok(!slide.includes("a single person"));
  });

  test("the digest's readiness reason is the team-level one, byte for byte as printed at team level", () => {
    const madeAt = "2026-11-04T18:00:00.000Z";
    const digest = JSON.stringify(buildDigest({ report, pseudonyms, inventory: null, madeAt }));
    assert.equal(digest, JSON.stringify(buildDigest({ report: team(report), pseudonyms, inventory: null, madeAt })));
    assert.ok(digest.includes(JSON.stringify(reason)), "the reason as built");
    assert.ok(!digest.includes(JO.name));
  });
});

describe("an area's first steps keep the first finding of each recommendation (DECISIONS.md 837)", () => {
  test("two issues whose team-level recommendations are the same print the first one's, named", () => {
    const first = buildReport(base);
    const domain = [...new Set(first.teamFindings.map((f) => f.domain))].find((d) => issuesOf(first.teamFindings.filter((f) => f.domain === d), first.added).length >= 2)!;
    const [a, b] = issuesOf(first.teamFindings.filter((f) => f.domain === domain), first.added);
    const other = people.find((p) => p.token !== JO.token)!;
    const words = new Map([[a!.id, `Ask ${JO.token} to lead this.`], [b!.id, `Ask ${other.token} to lead this.`]]);
    const report = buildReport({ ...base, findings: base.findings.map((f) => (words.has(f.id) ? { ...f, orgWords: undefined, recommendation: words.get(f.id)! } : f)) });
    const [x, y] = issuesOf(report.teamFindings.filter((f) => f.domain === domain), report.added);
    assert.deepEqual([x!.id, y!.id], [a!.id, b!.id], "the planted words leave the order alone");
    assert.equal(x!.recommendation, y!.recommendation, "one recommendation at team level");
    const r = renderContext(pseudonyms, "GBP", false, new Map(), new Map(), pseudonyms.customerWords(), namedOf(report, pseudonyms));
    const steps = chapterSlide(r, report, domain).split("<h3>What to do first</h3>")[1]!.split("</ul>")[0]!;
    assert.ok(steps.includes(`Ask ${JO.name} to lead this.`), steps);
    assert.ok(!steps.includes(other.name));
  });
});
