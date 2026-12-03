import { before, describe, test } from "node:test";
import assert from "node:assert/strict";
import type { HistoryRow, OpportunityExtract, OpportunityRow, StageRow } from "../../extract/opportunities.ts";
import { activityExtractor } from "../../extract/activity.ts";
import type { Sourced } from "../../extract/types.ts";
import { namedIn, notFiguresIn, withNamedValues, type NamedValues, type NotFigures } from "../../engine/named.ts";
import type { AnalysisOutput } from "../../engine/evaluate.ts";
import type { DatasetFigure, FigureSet } from "../../numbercheck/dataset.ts";
import { notFigureSpans, strictKindOf, strictUntraced, unitOf } from "../strict.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadCalibration } from "../../testing/replay.ts";
import { userId } from "../../testing/synthetic-org.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { historicPipelineModule } from "../../domains/historic-pipeline/index.ts";
import { PROBABILITY_RULE } from "../../domains/historic-pipeline/probability/index.ts";
import { automationModule } from "../../domains/automation/index.ts";
import { configurationModule } from "../../domains/configuration/index.ts";
import { dataQualityModule } from "../../domains/data-quality/index.ts";
import { technicalHealthModule } from "../../domains/technical-health/index.ts";
import { SERVICE_CLOUD_MODULES } from "../../domains/index.ts";

// The sixteen figures the strict trace (DECISIONS.md 768, in shadow) couldn't
// trace on our seeded org's automatic run, replayed one by one (DECISIONS.md
// 892, KAN-102): each sentence made by the rule's or metric's own code from
// the synthetic org's made-up data, changed only as far as the seeded org's
// finding was shaped, then read by the strict check with nothing but what that
// owner declared beside it (its named values and its word() and aside() pieces),
// as on the seeded org, where no fact held these figures. Each was untraced
// with nothing declared, and is now traced by a named value or set aside.

type Case = { n: string; owner: string; kind: string; text: string; figure: string; named: Readonly<Record<string, number>>; words: NotFigures[string] | undefined };

/** The strict set of one owner's named values alone, each as a number and in the unit its name says (strict.ts typed()). */
function namedSet(values: Readonly<Record<string, number>>): FigureSet {
  const figures: DatasetFigure[] = [];
  const dates: FigureSet["dates"] = [];
  for (const [key, value] of Object.entries(values)) {
    const unit = unitOf(key);
    if (unit === "date") {
      dates.push({ source: "own", y: Math.floor(value / 10000), m: Math.floor(value / 100) % 100, ...(value % 100 ? { d: value % 100 } : {}) });
      continue;
    }
    figures.push({ source: "own", kind: "number", value });
    if (unit === "currency") figures.push({ source: "own", kind: "currency", value });
    else if (unit?.startsWith("duration:")) figures.push({ source: "own", kind: "duration", value, unit: unit.slice("duration:".length) });
    else if (unit) figures.push({ source: "own", kind: unit as DatasetFigure["kind"], value });
  }
  return { figures, dates, identifiers: [], tokens: [], labels: [] };
}

const EMPTY: FigureSet = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };
const count = (list: readonly string[], figure: string): number => list.filter((f) => f === figure).length;

/** Untraced with nothing declared, and how many of the figure the strict check reads now. */
function replay(c: Case): { before: number; after: number; how: string } {
  const before = count(strictUntraced(c.text, [], EMPTY).unmatched, c.figure);
  const spans = notFigureSpans(c.text, c.words);
  const after = count(strictUntraced(c.text, spans, namedSet(c.named)).unmatched, c.figure);
  const aside = spans.some((s) => c.text.slice(s.start, s.end).includes(c.figure) || c.figure.includes(c.text.slice(s.start, s.end)));
  return { before, after, how: aside ? "set aside" : "traced to a named value" };
}

/** A finding's or metric's text, its owner's named values and word pieces, from an analysis. */
function fromOutput(output: AnalysisOutput, n: string, owner: string, kind: string, pick: (texts: string[]) => string | undefined, figure: string): Case {
  const f = [...output.findings, ...output.insights].find((x) => x.ruleId === owner);
  const m = [...output.metrics, ...output.insightMetrics].find((x) => x.id === owner);
  const id = f?.id ?? m?.id;
  assert.ok(id, `${n}: ${owner} made`);
  const texts = f ? [f.title, f.summary, f.recommendation, f.notMeasurableReason ?? ""] : [m!.label, m!.definition, ...m!.exclusions, ...(m!.status === "not_measurable" ? [m!.reason] : [])];
  const text = pick(texts);
  assert.ok(text, `${n}: the sentence, in ${owner}'s texts`);
  return { n, owner, kind, text, figure, named: (output.named as NamedValues | undefined)?.[id] ?? {}, words: (output.notFigures as NotFigures | undefined)?.[id] };
}

/** A rule's fixed title, with what was declared beside it when its module loaded. */
function title(n: string, owner: string, text: string, figure: string): Case {
  const { named, words } = withNamedValues(() => ({ named: namedIn([text], []) ?? {}, words: notFiguresIn([text], []) ?? undefined }));
  return { n, owner, kind: "title", text, figure, named, words };
}

const has = (s: string) => (texts: string[]) => texts.find((t) => t.includes(s));
const ruleOf = (modules: Array<{ rules: Array<{ id: string; title: string }> }>, id: string): string => modules.flatMap((m) => m.rules).find((r) => r.id === id)!.title;

// ─── The seeded org's shapes, on the synthetic org's made-up data ────────────

let extracts: Map<string, unknown>;
let all: Map<string, unknown>;
const cases: Case[] = [];

/** Deals for the stage probabilities (as probability-vs-reality.test.ts builds them): too few won for any stage to be tested. */
function fewWon(from: Map<string, unknown>): Map<string, unknown> {
  const changed = clone(from);
  const e = changed.get("opportunities") as OpportunityExtract;
  const owner = e.opportunities.status === "ok" ? e.opportunities.data[0]!.OwnerId : "005000000000000001";
  const path = ["Prospecting", "Discovery", "Proposal", "Negotiation"];
  const opportunities: OpportunityRow[] = [];
  const rows: HistoryRow[] = [];
  const stamp = (ms: number) => new Date(ms).toISOString().replace("Z", "+0000");
  for (let i = 0; i < 25; i++) {
    const id = `006${String(900_000 + i).padStart(15, "0")}`;
    const start = Date.parse("2024-11-02T09:00:00Z") + Math.floor(((i * 0.6180339887) % 1) * 680 * 86_400_000) + i * 60_000;
    const closed = start + 40 * 86_400_000;
    const won = i % 12 === 11;
    const closeDate = new Date(closed).toISOString().slice(0, 10);
    opportunities.push({ Id: id, OwnerId: owner, StageName: won ? "Closed Won" : "Closed Lost", Amount: null, CloseDate: closeDate, CreatedDate: stamp(start), IsClosed: true, IsWon: won, LastActivityDate: null, Type: null, LeadSource: null, RecordType: null, CurrencyIsoCode: null, LossReason: null });
    path.forEach((name, k) => rows.push({ Id: `008${String(rows.length + 1).padStart(15, "0")}`, OpportunityId: id, StageName: name, Amount: null, CloseDate: closeDate, CreatedDate: stamp(start + k * 60_000) }));
    rows.push({ Id: `008${String(rows.length + 1).padStart(15, "0")}`, OpportunityId: id, StageName: won ? "Closed Won" : "Closed Lost", Amount: null, CloseDate: closeDate, CreatedDate: stamp(closed) });
  }
  if (e.opportunities.status === "ok") e.opportunities = { ...e.opportunities, data: opportunities };
  if (e.history.status === "ok") e.history = { ...e.history, data: rows };
  const stages = changed.get("opportunity-stages") as Sourced<StageRow[]>;
  const set: Record<string, number> = { Prospecting: 20, Discovery: 30, Proposal: 50, Negotiation: 70 };
  if (stages.status === "ok") changed.set("opportunity-stages", { ...stages, data: stages.data.map((r) => ({ ...r, DefaultProbability: r.ApiName in set ? set[r.ApiName]! : r.DefaultProbability })) });
  return changed;
}

before(async () => {
  extracts = loadExtracts((await runFromRecording()).dir);
  all = loadExtracts((await runFromRecording({ modules: ALL_MODULES })).dir);
  const synthetic = analyseExtracts(extracts, { markPeriods: true });
  const service = analyseExtracts(all, { modules: ALL_MODULES, markPeriods: true });

  // 1, 2: as the synthetic org has them.
  cases.push(fromOutput(synthetic, "1", "sec.unused-access", "summary", has("an unused one can be given"), "one"));
  cases.push(fromOutput(synthetic, "2", "dq.duplicate-accounts", "summary", has("at least one other"), "one"));
  // 3: no team or rep falls, so the pass says the threshold.
  const steady = clone(extracts);
  (steady.get(activityExtractor.id) as { events: { data: Array<{ WhatId: string | null }> } }).events.data.forEach((e, i) => (e.WhatId = i % 4 === 0 ? null : "006000000000001AAA"));
  cases.push(fromOutput(analyseExtracts(steady, { markPeriods: true }), "3", "act.event-link-collapse", "summary", has("falling by half"), "half"));
  // 4, 5: a login history of two whole months; the same sentence is the summary and the reason.
  const short = clone(extracts);
  const logins = short.get("login-activity") as { data: { from: string; earliest: string; days: Record<string, string[]> } };
  logins.data.from = "2026-08-15";
  logins.data.earliest = "2026-08-15T09:00:00.000Z";
  for (const [id, days] of Object.entries(logins.data.days)) logins.data.days[id] = days.filter((d) => d >= "2026-08-15");
  const twoMonths = analyseExtracts(short, { markPeriods: true });
  cases.push(fromOutput(twoMonths, "4", "adp.falling-adoption", "summary", has("a trend needs"), "4"));
  cases.push({ ...fromOutput(twoMonths, "5", "adp.falling-adoption", "notMeasurableReason", has("a trend needs"), "4") });
  // 6: every rep logging evenly, so the pass says the floor.
  const even = clone(extracts);
  const tasks = (even.get(activityExtractor.id) as { tasks: { data: unknown[] } }).tasks.data;
  for (let i = 0; i < 80; i++) tasks.push({ Id: `00T14${i}`, OwnerId: userId(14), WhoId: null, WhatId: null, CreatedDate: "2026-10-20T00:00:00.000+0000", TaskSubtype: "Task" });
  const evenOut = analyseExtracts(even, { markPeriods: true });
  cases.push(fromOutput(evenOut, "6", "act.rep-activity-spread", "summary", has("No rep logs under"), "25%"));
  // 7, 9, 10, 11: the rules' own titles, as a pass or a not-measurable finding carries them.
  cases.push(title("7", "aut.multiple-triggers", ruleOf([technicalHealthModule, automationModule], "aut.multiple-triggers"), "one"));
  // 8: Salesforce's position, quoted in the summary.
  cases.push(fromOutput(synthetic, "8", "bp.ownership-skew", "summary", has("records of one object"), "one"));
  cases.push(title("9", "aut.case-routing-overlap", ruleOf(SERVICE_CLOUD_MODULES, "aut.case-routing-overlap"), "two"));
  cases.push(title("9b", "aut.case-routing-overlap", ruleOf(SERVICE_CLOUD_MODULES, "aut.case-routing-overlap"), "one"));
  cases.push(title("10", "cfg.setup-change-concentration", ruleOf([configurationModule], "cfg.setup-change-concentration"), "one"));
  cases.push(title("11", "dq.record-type-use", ruleOf([dataQualityModule], "dq.record-type-use"), "12 months"));
  // 12: no source of stale leads above the line, so the pass says it.
  const clean = clone(extracts);
  const health = clean.get("crm-health") as { staleLeadsBySource: { data: Array<{ c: number }> } };
  health.staleLeadsBySource.data.forEach((r) => (r.c = 0));
  cases.push(fromOutput(analyseExtracts(clean, { markPeriods: true }), "12", "dq.stale-leads", "summary", has("no source above"), "50%"));
  // 13, 14: the metrics' exclusion and definition.
  cases.push(fromOutput(synthetic, "13", "configuration.object_inventory", "metricExclusions", has("don't belong to one object"), "one"));
  cases.push(fromOutput(service, "14", "service.cases_created", "metricDefinition", has("each of the last twelve months"), "twelve months"));
  // 15, 16: no stage tested; the metric's builder loads the cached build first, the rule's reason is served as the block's.
  const few = analyseExtracts(fewWon(extracts), { calibration: loadCalibration(), modules: [historicPipelineModule], markPeriods: true });
  const probability = fromOutput(few, "15", PROBABILITY_RULE, strictKindOf("probability.notStated.reason"), has("with 5 won and 5 lost"), "5");
  cases.push(probability, { ...probability, n: "16" });
});

describe("the sixteen untraced figures of the seeded org's strict shadow (DECISIONS.md 892)", () => {
  test("each was untraced with nothing declared, and is now traced or set aside, its sentence as before", () => {
    const rows = cases.map((c) => ({ ...c, ...replay(c) }));
    if (process.env.STRICT_SIXTEEN_PRINT === "1") for (const r of rows) console.log(`${r.n}\t${r.owner}\t${r.kind}\t${r.figure}\t${r.before}\t${r.after}\t${r.how}\t${r.text}`);
    for (const r of rows) {
      assert.ok(r.before > 0, `${r.n} ${r.owner}: "${r.figure}" untraced with nothing declared`);
      assert.equal(r.after, 0, `${r.n} ${r.owner}: "${r.figure}" in "${r.text}"`);
    }
    assert.equal(new Set(rows.map((r) => r.n.replace(/b$/, ""))).size, 16);
  });

  test("the stage probabilities' reason has a kind of its own, and the rule's own figures are its own", () => {
    assert.equal(strictKindOf("probability.notStated.reason"), "notMeasurableReason");
    assert.equal(strictKindOf("paths.notStated.reason"), "paths");
    // Named while the metric's builder ran first, and filed again under the rule that loads the same build.
    const c = cases.find((x) => x.n === "15")!;
    assert.equal(c.named.minEachOutcome, 5);
  });
});

// The same sixteen read from the seeded org's own kept run folder (DECISIONS.md 895), beside the rebuild above: its
// checkpoints analysed again by this code, in a copy, and the digest checked as the worker checks it. Made-up data, kept
// outside the repo, so run only where HC_KEPT_RUN names the folder.
describe("the sixteen from the seeded org's kept run folder", { skip: !process.env.HC_KEPT_RUN }, () => {
  test("each sentence the code still makes there is traced or set aside: the shadow is 0", async () => {
    const { cpSync, mkdtempSync, readFileSync, writeFileSync } = await import("node:fs");
    const { tmpdir } = await import("node:os");
    const { join } = await import("node:path");
    const { analyse, allFindings, allMetrics } = await import("../../engine/evaluate.ts");
    const { modulesForRun } = await import("../../domains/index.ts");
    const { Run, Calibration, checkedByCode } = await import("../../schemas/index.ts");
    const { Pseudonymiser } = await import("../../privacy/pseudonymiser.ts");
    const { usersExtractor } = await import("../../extract/users.ts");
    const { loadRun } = await import("../../render/render-run.ts");
    const { checkedDigest } = await import("../checked.ts");
    const { NAMED_VALUES_FILE, NOT_FIGURES_FILE } = await import("../../engine/named.ts");
    const dir = join(mkdtempSync(join(tmpdir(), "hc-kept-")), "run");
    cpSync(process.env.HC_KEPT_RUN!, dir, { recursive: true });
    const read = (f: string) => JSON.parse(readFileSync(join(dir, f), "utf8"));
    const run = Run.parse(read("run.json"));
    const extracts = loadExtracts(dir);
    const users = extracts.get(usersExtractor.id) as { data?: Array<{ Id: string; Name: string; Username: string; Email: string }> } | undefined;
    const directory = new Map((users?.data ?? []).map((u) => [u.Id, { name: u.Name, aliases: [u.Username, u.Email] }]));
    const pseudonyms = new Pseudonymiser();
    for (const [id, e] of [...directory].sort(([a], [b]) => a.localeCompare(b))) pseudonyms.label("user", id, e.name, e.aliases);
    const output = analyse({ modules: modulesForRun(run.modules), extracts, calibration: Calibration.parse(read("calibration.json")), now: new Date(run.asOf), window: run.analysisWindow, answers: [], pseudonyms, userDirectory: directory, scope: run.scope, unanswered: "skip", markPeriods: checkedByCode(run) });
    const write = (f: string, v: unknown) => writeFileSync(join(dir, f), JSON.stringify(v));
    write("findings.json", allFindings(output));
    write("metrics.json", allMetrics(output));
    write(NAMED_VALUES_FILE, output.named ?? {});
    write(NOT_FIGURES_FILE, output.notFigures ?? {});
    const loaded = loadRun(dir);
    const c = checkedDigest({ input: loaded.input, pseudonyms: loaded.pseudonyms, inventory: null, madeAt: "2026-12-03T13:14:27.187Z", named: read(NAMED_VALUES_FILE), notFigures: read(NOT_FIGURES_FILE) });
    assert.ok(c.strictShadow?.ok);
    if (process.env.STRICT_SIXTEEN_PRINT === "1") console.log(`kept run: ${c.strictShadow.shadow.untraced} of ${c.strictShadow.shadow.checked}`);
    assert.deepEqual(c.strictShadow.shadow.figures, []);
    // The fourteen sentences 886 and 890 left as they were are still made there; the stage probabilities' now say the history is too recent.
    const served = JSON.stringify(c.digest);
    for (const s of ["an unused one can be given", "at least one other", "falling by half", "a trend needs 4", "No rep logs under 25%", "More than one trigger on an object", "10,000 records of one object", "Cases routed one way, not two", "Setup changes rest on one person", "none made in the last 12 months", "no source above 50%", "don't belong to one object", "each of the last twelve months"]) assert.ok(served.includes(s), s);
  });
});
