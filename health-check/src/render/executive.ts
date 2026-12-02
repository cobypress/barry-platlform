import { yearlyByFinding } from "../value/model.ts";
import { scoreCaveatLine, withAmountNotes, withEditionNote } from "./amount-notes.ts";
import { readinessLine } from "../narrative/readiness.ts";
import { byKind, hasKinds, kindCounts } from "../narrative/unmeasured.ts";
import { currentBody, namedOf, POTENTIAL_REVENUE_RULES, TOP_ISSUE_COUNT, type BuiltReport } from "../narrative/sections.ts";
import { areasOf, buildPlan, isSetupReview, isThinData, isUnpricedSaving, QUICK_WINS_HEADING, QUICK_WINS_NAME, scorecard, thinDataLine, topIssues, UNPRICED, verdictOf, type PlanPhase } from "../narrative/select.ts";
import type { CustomerWords, Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { canRelease, type Finding, type Metric } from "../schemas/index.ts";
import { deliveryOutlookChart, scorecardChart, scorecardOptions, winRateBySegment } from "./charts.ts";
import { compactMoney, longDate, monthYear } from "./format.ts";
import { chartSlot, coverScore, document, documentTitle, difficultySpan, estimateLines, ownerWithDifficulty, paginate, inDocumentOrder, paragraphs, printed, renderContext, severityChip, textLines, valueFigure, valueText, type Render } from "./html.ts";
import { noteSections, referenceMap, valueItemId } from "./references.ts";
import { withWholeNotes } from "./area-notes.ts";
import { investmentPage, MONEY_CSS, moneyPage } from "./money.ts";
import { PROGRESS_CSS, progressPage } from "./progress.ts";
import { nextStepsPage, riskPage } from "./exec-pages.ts";
import { COMPARE_CSS, compareSlide } from "./compare.ts";
import { comparisonId } from "../benchmark/compare.ts";
import { SURVEY } from "../survey/summary.ts";

// About 7 pages, A4: verdict, scorecard, pipeline, top five issues with value, 90-day plan.

const CSS = `
.page { font-size: 13.5px; line-height: 1.5; }
.footer { left: 18mm; right: 18mm; bottom: 9mm; }
.cover { justify-content: space-between; padding-bottom: 30mm; }
.cover h1 { font-size: 44px; line-height: 1.15; font-weight: 700; margin-top: 12px; }
.cover .sub { font-size: 18px; color: var(--panelMuted); }
.cover .cover-score { font-size: 20px; }
.cover .cover-score .for { font-size: 14px; }
.cover .for { font-size: 12px; color: var(--panelMuted); margin-bottom: 2px; }
h2 { font-size: 30px; line-height: 1.2; font-weight: 600; margin: 6px 0 18px; }
.lead p { font-size: 16px; line-height: 1.55; margin-bottom: 10px; }
.headline { font-size: 34px; font-weight: 700; line-height: 1.15; margin: 8px 0 18px; }
.stat b { font-size: 26px; }
.issue { background: var(--snow); border-radius: var(--radius-m); padding: 14px 16px; margin-bottom: 12px; }
.issue h3 { font-size: 15px; font-weight: 600; line-height: 1.3; margin: 6px 0; }
.issue .meta { display: flex; gap: 8px; align-items: center; color: var(--muted); font-size: 12px; flex-wrap: wrap; }
.issue .value { font-weight: 600; margin-top: 6px; }
.issue .value small { display: block; font-weight: 400; color: var(--muted); font-size: 11.5px; }
.issue .action { margin-top: 6px; }
table.grid { font-size: 12.5px; margin-top: 8px; }
h3.sub { font-size: 15px; font-weight: 600; margin: 22px 0 4px; }
.theme + .theme { margin-top: 10px; }
.beside-verdict h3.sub { margin-top: 12px; }
.phase { margin-bottom: 12px; }
.phase h3 { font-size: 15px; font-weight: 600; margin-bottom: 6px; }
.phase li { margin-bottom: 4px; line-height: 1.45; }
.phase ul { margin: 0; padding-left: 18px; }
.phase .owner { color: var(--muted); font-size: 12px; }
.phase.quick { background: var(--snow); border-radius: var(--radius-m); padding: 10px 14px; }
.ref-list { columns: 2; column-gap: 24px; font-size: 11.5px; line-height: 1.35; }
.ref-row { break-inside: avoid; margin-bottom: 5px; display: grid; grid-template-columns: 44px 1fr; }
`;

// A4 at 96dpi, less margins, heading and footer.
const ISSUE_PAGE_BUDGET = 760;
const CHARS_PER_LINE = 88;

function issueHeight(f: Finding): number {
  const value = f.value.kind === "not_sized" ? f.value.reason : f.value.assumptions.join(". ");
  return 112 + 20 * estimateLines(f.summary, CHARS_PER_LINE) + 20 * estimateLines(f.recommendation, CHARS_PER_LINE) + 17 * estimateLines(value, CHARS_PER_LINE + 12);
}

function issueCard(r: Render, f: Finding, rank: number): string {
  const value = valueText(r, f);
  return `<article class="issue"><div class="meta"><span>${rank}</span>${severityChip(f)}<span>Confidence ${f.confidence}</span>${difficultySpan(f)}<span>Owner: ${r.t(f.owner)}</span>${r.ref(f.id)}</div><h3>${r.t(r.named(f).title)}</h3><p>${r.t(r.named(f).summary)}</p><p class="action"><strong>What to do:</strong> ${r.t(r.named(f).recommendation)}</p><p class="value">${value.amount}<small>${value.note}</small></p></article>`;
}

/** A summary page holds about a dozen actions. The full report has each phase in full. */
export const EXECUTIVE_PLAN_ITEMS = 4;

// Measured in Chromium: about 95 characters and 19.6px a line in a phase, 40px
// for a phase heading and its gap, 18px for the note, and 925px between the page
// heading and the bottom padding. Lines are counted at 90 characters with each
// action's references in them, which never counted too few across 135 actions
// on the samples' plans and re-checks (DECISIONS.md 418), so the heights sit
// just above what was measured, and the page has its full 925px. The layout
// check measures the real thing.
const PLAN_CHARS = 90;
// The introduction runs the page's full 658px at 13.5px. It's set a word at a
// time, as the browser sets it: a word that doesn't fit starts the next line,
// and a word is as wide as its letters, each at the width Chromium gives it in
// Poppins at 13.5px, rounded up (`textLines` in html.ts). Characters a line can't
// do it: on long-worded prose the most that never counted a line too few was 92,
// which still counted the 184-character introduction the engine writes as three
// lines where it takes two (DECISIONS.md 436). Wrapped by width, no draft from
// every word at every length to 60 words was counted a line too few up to 658px,
// so 640 errs towards a new page. A line is 20.25px (13.5px at 1.5), counted as 20.5.
const INTRO_WIDTH = 640;
const PLAN_LINE = 19.8;
const PHASE_HEAD = 41;
const PLAN_PAGE_BUDGET = 925;
/** About the characters a reference tag takes beside an action, at 0.85em with its margin (DECISIONS.md 418). */
const REF_CHARS = 5;
/** Lines of the introduction, wrapped a word at a time by the width of its letters. */
export const introLines = (intro: string): number => textLines(intro, INTRO_WIDTH, 13.5);
/**
 * The plan's introduction's height, its 14px margin and the 18px the heading's own margin leaves above it included,
 * from its text as it prints. The 18 was left out until the work of decision 781 (no switches) showed it, when a plan the estimate filled to within 9px
 * of the page printed 2px past it.
 */
export const planIntroHeight = (intro: string): number => 18 + 14 + 20.5 * introLines(intro);
/** An action's height on the page, from its words and its references. */
type ItemHeight = (f: Finding, quick: boolean) => number;
// A quick win is a line here: its title says what to do, and the full report has the rest. The box's padding is the 20.
// Each action carries its reference, and those of the issues it also covers: at the edge of a line, they can wrap it (DECISIONS.md 418).
const planItemHeight =
  (r: Render, alsoFor: Record<string, Finding[]>): ItemHeight =>
  (f, quick) => {
    const refs = " ".repeat(REF_CHARS * (1 + (alsoFor[f.id]?.length ?? 0)));
    const unpriced = isUnpricedSaving(f) ? ` ${r.t(UNPRICED)}` : "";
    // As printed: the title and recommendation the plan shows, a person's name in place of their token (DECISIONS.md 837).
    const said = r.named(f);
    return 4 + PLAN_LINE * estimateLines(quick ? `${r.t(said.title)}.${refs}${unpriced} ${r.t(ownerWithDifficulty(f))}` : `${r.t(said.title)}.${refs} ${r.t(said.recommendation)}${unpriced} ${r.t(ownerWithDifficulty(f))}`, PLAN_CHARS);
  };
const phaseHeight = (itemHeight: ItemHeight, items: Finding[], more: boolean, quick = false): number => PHASE_HEAD + (quick ? 20 : 0) + (items.length ? items.reduce((sum, f) => sum + itemHeight(f, quick), 0) : 22) + (more ? 18 : 0);

type PlanBlock = { phase: PlanPhase; items: Finding[] };

/** The most pages the summary may take, the money and references pages included. The layout check holds it to this. */
export const EXECUTIVE_MAX_PAGES = 14;
/** A re-check's, with the 10% headroom decision 286 gave the decks: it carries a "since last time" page the first check doesn't (DECISIONS.md 353). */
export const RECHECK_EXECUTIVE_MAX_PAGES = 15;

/** The interviews' strong themes, as the Verdict page prints them, or nothing when there are none (DECISIONS.md 185). */
const peopleSaidOf = (report: Pick<BuiltReport, "outputs">): string => {
  const built = report.outputs.executive_summary;
  return built.sections.some((s) => s.key === "interviews") ? currentBody(built, "interviews") : "";
};

/**
 * Both a survey and interviews to show: together they don't fit beside the
 * verdict, so they take a page of their own after it (DECISIONS.md 442).
 */
export const hasBothVoices = (report: Pick<BuiltReport, "survey" | "outputs">): boolean => Boolean(report.survey) && peopleSaidOf(report) !== "";

/** The ceiling for this report's summary. The voices' own page raises it by one, as a re-check's "since last time" page does. */
export const executiveMaxPages = (report: Pick<BuiltReport, "progress" | "survey" | "outputs">): number => (report.progress ? RECHECK_EXECUTIVE_MAX_PAGES : EXECUTIVE_MAX_PAGES) + (hasBothVoices(report) ? 1 : 0);

type PlanPage = Array<PlanBlock | { intro: true }>;

function planPages(itemHeight: ItemHeight, blocks: PlanBlock[], introHeight: number): PlanPage[] {
  return paginate<PlanBlock | { intro: true }>([{ intro: true }, ...blocks], (b) => ("intro" in b ? introHeight : phaseHeight(itemHeight, b.items, b.phase.findings.length > b.items.length, b.phase.key === "quick")), PLAN_PAGE_BUDGET);
}

/**
 * Each phase shows up to four actions, and long recommendations move later
 * phases onto another page. Only when the plan wouldn't fit the pages left does
 * it lose actions, from the longest phase first, so it never runs into the
 * footer or past the page limit, whatever the text length.
 */
function planLayout(itemHeight: ItemHeight, phases: PlanPhase[], introHeight: number, pagesLeft: number, quickItems = EXECUTIVE_PLAN_ITEMS): PlanPage[] {
  const blocks: PlanBlock[] = phases.map((phase) => ({ phase, items: phase.findings.slice(0, phase.key === "quick" ? quickItems : EXECUTIVE_PLAN_ITEMS) }));
  const height = (b: PlanBlock): number => phaseHeight(itemHeight, b.items, true, b.phase.key === "quick");
  for (;;) {
    const pages = planPages(itemHeight, blocks, introHeight);
    const tooLong = blocks.some((b) => b.items.length > 1 && height(b) > PLAN_PAGE_BUDGET);
    if (!tooLong && pages.length <= Math.max(1, pagesLeft)) return pages;
    const longest = blocks.filter((b) => b.items.length > 1).sort((a, b) => height(b) - height(a))[0];
    if (!longest) return pages;
    longest.items.pop();
  }
}

function phaseBlock(r: Render, { phase, items }: PlanBlock, alsoFor: Record<string, Finding[]> = {}): string {
  // The title says what the action is about. A recommendation on its own often says "these deals".
  // The other issues the same action covers, by their references (DECISIONS.md 363).
  const quick = phase.key === "quick";
  const rows = items.map((f) => `<li><strong>${r.t(r.named(f).title)}.</strong>${r.ref(f.id)}${(alsoFor[f.id] ?? []).map((x) => r.ref(x.id)).join("")}${quick ? "" : ` ${r.t(r.named(f).recommendation)}`}${isUnpricedSaving(f) ? ` ${r.t(UNPRICED)}` : ""} <span class="owner">${r.t(ownerWithDifficulty(f))}</span></li>`);
  const more = phase.findings.length > items.length ? `<p class="owner">${quick ? "The full report lists the rest, with what to do for each." : "The full report lists the rest of this phase."}</p>` : "";
  const body = rows.length ? `<ul>${rows.join("")}</ul>${more}` : "<p>Nothing planned for this phase.</p>";
  if (phase.key === "quick") return `<section class="phase quick"><h3>${r.t(QUICK_WINS_HEADING)}</h3>${body}</section>`;
  return `<section class="phase"><h3>Days ${phase.from} to ${phase.to}: ${phase.title}</h3>${body}</section>`;
}

const measuredMetric = (metrics: Metric[], id: string): Extract<Metric, { status: "measured" }> | null => {
  const m = metrics.find((x) => x.id === id);
  return m?.status === "measured" ? m : null;
};

/** What's open, what it's worth weighted, what's likely to land by month, and the potential revenue in stalled deals. */
function pipelinePage(r: Render, report: BuiltReport, body: string): string {
  const { metrics, teamFindings } = report;
  const open = measuredMetric(metrics, "current.open_deals");
  const value = measuredMetric(metrics, "current.open_pipeline");
  const weighted = measuredMetric(metrics, "current.weighted_pipeline");
  const outlook = measuredMetric(metrics, "current.delivery_outlook_value");
  const stat = (figure: string, label: string): string => `<div class="stat"><b>${figure}</b><span>${label}</span></div>`;
  const stats = [
    open ? stat(String(open.value), "Open deals") : "",
    value ? stat(compactMoney(value.value, r.currency), "Open pipeline") : "",
    weighted ? stat(compactMoney(weighted.value, r.currency), "Weighted by stage") : "",
    outlook ? stat(compactMoney(outlook.value, r.currency), `Expected by ${monthYear(outlook.series.at(-1)!.date)}`) : "",
  ].join("");
  // One line per rule, in the order the rules are listed, so the page has a fixed ceiling.
  const potential = POTENTIAL_REVENUE_RULES.flatMap((id) => teamFindings.find((f) => f.ruleId === id && f.status === "issue") ?? []);
  const table = potential.length
    ? `<h3 class="sub">Potential revenue in open deals</h3><table class="grid"><thead><tr><th>Deals</th><th style="width:30%">Potential revenue</th></tr></thead><tbody>${potential.map((f) => `<tr><td>${r.t(r.named(f).title)}${r.ref(f.id)}</td><td>${valueFigure(r, f)}</td></tr>`).join("")}</tbody></table>`
    : "";
  // Said beside the lines it's about, not only in the text above the chart (night 3 reading pass).
  const overlap = potential.length > 1 ? `<p style="margin-top:6px;color:var(--muted);font-size:0.85em">${r.t("These lines overlap, so they aren't added together. What fixing this is worth counts only the largest.")}</p>` : "";
  const chart = metrics.some((m) => m.id === "current.delivery_outlook_value")
    ? `<h3 class="sub">Expected won value by month</h3><div style="margin-top:8px">${chartSlot(deliveryOutlookChart(metrics.find((m) => m.id === "current.delivery_outlook_value"), metrics.find((m) => m.id === "current.delivery_outlook_deals"), r.currency))}</div>`
    : "";
  return `<div class="eyebrow">Pipeline</div><h2>Your pipeline today</h2><div class="lead">${paragraphs(r, body)}</div>${stats ? `<div class="stat-row" style="margin-top:6px">${stats}</div>` : ""}${chart}${table}${overlap}`;
}

/**
 * The most characters the Verdict page's line naming each check may take: past it, the count and where to look, as
 * past three checks (found in the work of DECISIONS.md 781: three long titles pushed a drafted Verdict page past its foot).
 */
const UNMEASURED_LINE_CHARS = 150;

/** Which checks couldn't be measured, named, so the tile's count isn't left unexplained. Past three, or past the line's room, the count and where to look. */
function unmeasuredLine(r: Render, report: BuiltReport): string {
  const open = report.teamFindings.filter((f) => f.status === "not_measurable");
  if (open.length === 0) return "";
  const line = (title: (f: Finding) => string): string =>
    !hasKinds(open)
      ? `Not measurable: ${open.map(title).join("; ")}. The full report's appendix says why for each.`
      : `${byKind(open).map((g) => `${g.heading}: ${g.findings.map(title).join("; ")}.`).join(" ")} The full report's appendix says why for each.`;
  // Whether the titles fit is judged on the line as printed, names in it (DECISIONS.md 837).
  const fits = open.length <= 3 && line((f) => r.measured(f).title).length <= UNMEASURED_LINE_CHARS;
  const named = line((f) => r.named(f).title);
  // A thin org hears it once, here, rather than area by area (DECISIONS.md 450).
  const text = isThinData(report.teamFindings)
    ? thinDataLine(report.teamFindings, "The full report's appendix")
    : !hasKinds(open)
      ? fits
        ? named
        : "The full report's appendix names each check we couldn't measure, and why."
      : // By kind (DECISIONS.md 627): named up to three, counted past that.
        fits
        ? named
        : `Of the ${open.length} checks we couldn't measure, ${kindCounts(open)}. The full report's appendix names each, and why.`;
  return `<p style="margin-top:8px;color:var(--muted);font-size:0.85em">${r.t(text)}</p>`;
}

/** How the one score comes from the area scores, for the scorecard pages. */
export function scoreLine(report: BuiltReport, standalone = false): string {
  const o = report.overall;
  if (o.status !== "measured") return "";
  const opening = standalone ? `Your Barometer score is ${o.score} out of 100, grade ${o.grade}` : ` Together they give a Barometer score of ${o.score} out of 100, grade ${o.grade}`;
  return `${opening}: the average of the area scores, weighted by how directly each area affects revenue.${o.capped ? " A critical issue holds it there, however well the rest does." : ""}`;
}

const footer = (r: Render, n: number): string => `<div class="footer" data-chrome><span>Black Cloud Barometer${r.draft ? " | Draft, not approved for release" : ""}</span><span>${n}</span></div>`;

/** How a reference leads to the working, and every reference this summary used, in the order the notes hold them. */
function detailPage(r: Render, items: Array<{ ref: string; title: string }>): string {
  const lede = "Each issue in this summary carries a reference to the raw notes, the Word document that comes with it. There you'll find the working behind every figure: what we read from your Salesforce, the sample, the calculation and the assumptions. The full report has the same references for everything else, and the action lists (a spreadsheet and a ticket file) name each record to fix.";
  // Two narrow columns, so a summary that leans on many references still fits one page.
  const rows = items.sort((a, b) => a.ref.localeCompare(b.ref, "en", { numeric: true })).map((x) => `<p class="ref-row"><b data-ref>${x.ref}</b><span>${r.t(x.title)}</span></p>`);
  return `<div class="eyebrow">Where to find the detail</div><h2>How we worked it out</h2><p style="margin-bottom:14px">${r.t(lede)}</p><div class="ref-list">${rows.join("")}</div>`;
}

export function executiveHtml(report: BuiltReport, pseudonyms: Pseudonymiser): string {
  // Each page with an amount in a currency not known by name says so (DECISIONS.md 700).
  return withEditionNote(report, withAmountNotes(report, (made) => inDocumentOrder(pseudonyms, (words) => executiveHtmlWith(made, pseudonyms, words))));
}

function executiveHtmlWith(report: BuiltReport, pseudonyms: Pseudonymiser, words: CustomerWords): string {
  const { run, intake, calibration, scores = [], preparedBy } = report.input;
  const built = report.outputs.executive_summary;
  const refs = referenceMap(noteSections(report));
  const base = renderContext(pseudonyms, calibration.currency, !canRelease(built.sections, run.reviewMode).ok, refs, yearlyByFinding(report.value), words, namedOf(report, pseudonyms));
  // The last page lists every reference the summary used, so each tag is noted as it's printed.
  const used = new Set<string>();
  const r: Render = { ...base, ref: (id) => (used.add(id), base.ref(id)) };
  const team = report.teamFindings;
  const verdict = verdictOf(team);
  const top = topIssues(team, TOP_ISSUE_COUNT, report.added);
  const { phases: urgent, alsoFor, quickWins } = buildPlan(team, report.added);
  // Quick wins are their own box beside "Stabilise", not part of it (DECISIONS.md 366).
  const plan = quickWins.length ? [urgent[0]!, { key: "quick", title: QUICK_WINS_NAME, from: 1, to: 30, findings: quickWins }, ...urgent.slice(1)] : urgent;
  const customer = intake?.customerName ?? run.customerRef ?? "Customer";
  const notMeasurable = team.filter((f) => f.status === "not_measurable").length;
  const setupReview = isSetupReview(run);

  // Only the strong themes, and only when there are some (DECISIONS.md 185).
  const peopleSaid = peopleSaidOf(report);

  const pages: string[] = [];
  const add = (html: string, classes = ""): void => {
    pages.push(`<section class="page ${classes}" data-page="${pages.length + 1}">${html}${classes.includes("cover") ? "" : footer(r, pages.length + 1)}</section>`);
  };

  add(`<div><div class="eyebrow">Black Cloud Barometer</div><h1>${documentTitle(run)}</h1><div class="sub">Executive summary</div></div>${coverScore(report.overall)}<div>${r.draft ? '<p><span class="mark">Draft, not approved for release</span></p>' : ""}<p class="for">Prepared for</p><p>${r.t(customer)}</p>${preparedBy ? `<p>by ${r.t(preparedBy)}, Black Cloud</p>` : ""}<p>${longDate(run.asOf)}</p></div>`, "dark cover");

  // One line on AI readiness, only when its verdict is clear (DECISIONS.md 243).
  const aiLine = readinessLine(report.readiness);
  const teamSays = report.survey ? `<h3 class="sub">What your team says${report.survey.shown ? r.ref(SURVEY.responses) : ""}</h3>${paragraphs(r, currentBody(built, "team_survey"))}` : "";
  // Each theme its own paragraph, with the gap the verdict's paragraphs have, so one doesn't run into the next (DECISIONS.md 437).
  const themes = peopleSaid.split(/\n+/).filter((t) => t.trim()).map((t) => `<p class="theme">${r.t(t)}</p>`).join("");
  const peopleTold = peopleSaid ? `<h3 class="sub">What your people told us</h3>${themes}` : "";
  // The Verdict page is full on the longer samples' drafts at their targets: there the
  // heading sits 10px nearer what's above it, giving back one gap, so two themes take
  // the room they took before.
  const peopleToldBesideVerdict = peopleTold ? `<div class="beside-verdict">${peopleTold}</div>` : "";
  // Both voices don't fit beside the verdict even on the engine's own text, so
  // together they take the next page; the sources line stays with the figures it
  // speaks for (DECISIONS.md 442). One alone stays where it always was.
  const voicesApart = hasBothVoices(report);
  add(`<div class="eyebrow">Verdict</div><div class="headline">${r.t(verdict.headline)}</div><div class="lead">${paragraphs(r, currentBody(built, "verdict").replace(`${verdict.headline}.\n\n`, ""))}</div>
    <div class="stat-row" style="margin-top:18px">${report.overall.status === "measured" ? `<div class="stat"><b>${report.overall.score}</b><span>Barometer score</span></div>` : ""}<div class="stat"><b>${verdict.issues}</b><span>Issues</span></div><div class="stat"><b>${verdict.critical}</b><span>Critical</span></div><div class="stat"><b>${verdict.high}</b><span>High</span></div><div class="stat"><b>${notMeasurable}</b><span>Not measurable</span></div></div>${scoreCaveatLine(r, report)}${unmeasuredLine(r, report)}
    ${aiLine ? `<p class="small-note" style="margin-top:10px">${r.t(aiLine)}</p>` : ""}
    <h3 class="sub">What matters most</h3>
    <table class="grid"><thead><tr><th>Issue</th><th style="width:34%">Impact</th></tr></thead><tbody>${top.map((f) => `<tr><td>${r.t(r.named(f).title)}${r.ref(f.id)}</td><td>${valueText(r, f).amount}</td></tr>`).join("")}</tbody></table>
    ${top.some((f) => f.value.kind !== "not_sized") && report.value.total.expected > 0 ? `<p style="margin-top:6px;color:var(--muted);font-size:0.85em">${r.t("Each figure here is the issue's own, at its full size, and some are at risk rather than money to win. \"What fixing this is worth\" counts a share of the money ones, each sum only once.")}</p>` : ""}
    ${voicesApart ? "" : teamSays}
    ${voicesApart ? "" : peopleToldBesideVerdict}
    <p style="margin-top:18px">${sourcesLine(report.survey?.shown === true, Boolean(peopleSaid))} Where we couldn't measure something, we say so rather than estimate it.</p>`);
  if (voicesApart) add(`<div class="eyebrow">Survey and interviews</div><h2>What your people say</h2>${teamSays}${peopleTold}`);

  const progressed = progressPage(r, report);
  if (progressed) add(progressed);
  const worth = moneyPage(r, report);
  if (worth) add(worth);
  const invested = investmentPage(r, report);
  if (invested) add(invested);

  add(`<div class="eyebrow">Scorecard</div><h2>How each area stands</h2><p style="margin-bottom:14px">${r.t(currentBody(built, "scorecard") + scoreLine(report))}</p>${chartSlot(scorecardChart(withWholeNotes(report, scorecard(team, scores, areasOf(run, team)), pseudonyms), scorecardOptions(report)))}${setupReview ? "" : `<h3 class="sub">Win rate by team and kind of deal</h3><div style="margin-top:8px">${chartSlot(winRateBySegment(report.metrics.find((m) => m.id === "historic.win_rate")))}</div>`}`);

  // Only figures with something to stand against, as in the full report.
  const compared = report.comparisons.filter((c) => c.value !== null && (c.published.length > 0 || c.own.status === "measured"));
  if (compared.length && !setupReview) {
    const page = compareSlide(r, compared);
    add(page.html, page.classes ?? "");
  }

  // A set-up review reads no deals, so it has no pipeline page.
  if (!setupReview) add(pipelinePage(r, report, currentBody(built, "pipeline")));

  const ranked = top.map((f, i) => ({ f, rank: i + 1 }));
  // The first page also carries the introduction, so it has less room: counted as an item of its own (DECISIONS.md
  // 781's work: a drafted introduction at its word target pushed the cards past the page once a longer issue ranked third).
  const issuesIntroHeight = 12 + 20 * estimateLines(currentBody(built, "top_issues"), CHARS_PER_LINE);
  const issuePages = paginate<{ intro: true } | (typeof ranked)[number]>([{ intro: true }, ...ranked], (x) => ("intro" in x ? issuesIntroHeight : issueHeight(r.measured(x.f))), ISSUE_PAGE_BUDGET)
    .map((group) => group.filter((x): x is (typeof ranked)[number] => !("intro" in x)))
    .filter((group) => group.length > 0);
  if (issuePages.length === 0) add(`<div class="eyebrow">Top issues</div><h2>Top issues</h2><p>${r.t(currentBody(built, "top_issues"))}</p>`);
  issuePages.forEach((group, i) => {
    add(`<div class="eyebrow">Top issues</div><h2>${i === 0 ? `Top ${TOP_ISSUE_COUNT} issues` : `Top ${TOP_ISSUE_COUNT} issues, continued`}</h2>${i === 0 ? `<p style="margin-bottom:12px">${r.t(currentBody(built, "top_issues"))}</p>` : ""}${group.map((x) => issueCard(r, x.f, x.rank)).join("")}`);
  });

  const intro = currentBody(built, "plan_90_day");
  // The first page also carries the introduction, so it has less room. It's measured as it
  // prints: a name in place of its token, and our words for the engine's, can make it longer.
  const introHeight = planIntroHeight(printed(r.t(intro)));
  // One page is kept back for the references.
  const risk = riskPage(r, report);
  if (risk) add(risk);

  // Two pages are kept back: what happens next, and the references.
  // The quick wins' box mustn't cost the summary a page: it shows as many as fit
  // in the pages the plan takes without it, down to one (DECISIONS.md 366).
  const left = executiveMaxPages(report) - pages.length - 2;
  const itemHeight = planItemHeight(r, alsoFor);
  const without = planLayout(itemHeight, urgent, introHeight, left).length;
  // Failing that, the plan keeps its pages and a box of two, and its longest phases give up an action each until it fits.
  const fits = [EXECUTIVE_PLAN_ITEMS, 3, 2, 1].map((n) => planLayout(itemHeight, plan, introHeight, left, n)).find((layout) => layout.length <= without);
  (fits ?? planLayout(itemHeight, plan, introHeight, without, 2)).forEach((group, i) => {
    const phases = group.filter((b): b is PlanBlock => !("intro" in b));
    add(`<div class="eyebrow">90-day plan</div><h2>${i === 0 ? "What we'd do first" : "What we'd do first, continued"}</h2>${i === 0 ? `<p style="margin-bottom:14px">${r.t(intro)}</p>` : ""}${phases.map((b) => phaseBlock(r, b, alsoFor)).join("")}`);
  });

  add(nextStepsPage(r, report));

  const referenced = [...used].flatMap((id) => {
    const ref = refs.get(id);
    const found = team.find((x) => x.id === id);
    const title =
      (found && r.named(found).title) ??
      report.value.groups.find((g) => valueItemId(g.id) === id)?.label ??
      report.metrics.find((x) => x.id === id)?.label ??
      report.comparisons.find((c) => comparisonId(c.metric.key) === id)?.metric.label;
    return ref && title ? [{ ref, title }] : [];
  });
  if (referenced.length) add(detailPage(r, referenced));

  return document("Executive summary", "a4", `${CSS}\n${MONEY_CSS}\n${COMPARE_CSS}\n${PROGRESS_CSS}`, pages);
}

/** Where the executive summary's figures come from. What people told us is theirs, and labelled so. */
export function sourcesLine(survey: boolean, interviews: boolean): string {
  if (interviews) return `Every figure here comes from your Salesforce org${survey ? ", or from your team's answers to our survey" : ""}. Where a figure is what someone told us in an interview, we say so: it's their view, not a measure.`;
  return survey ? "Every figure here comes from your Salesforce org, or from your team's answers to our survey." : "Every figure here comes from your Salesforce org.";
}
