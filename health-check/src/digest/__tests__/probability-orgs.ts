import assert from "node:assert/strict";
import type { HistoryRow, OpportunityExtract, OpportunityRow, StageRow } from "../../extract/opportunities.ts";
import { PROBABILITY_FIELD } from "../../extract/opportunities.ts";
import type { Sourced } from "../../extract/types.ts";
import { historicPipelineModule } from "../../domains/historic-pipeline/index.ts";
import { PROBABILITY_RULE } from "../../domains/historic-pipeline/probability/index.ts";
import type { NamedValues, NotFigures } from "../../engine/named.ts";
import type { Calibration, Finding } from "../../schemas/index.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { AS_OF } from "../../testing/synthetic-org.ts";

// Deal histories built by hand for the digest's probability block (DECISIONS.md
// 845), analysed by the real rule (706): the synthetic org's recorded extracts
// with every opportunity and history row replaced, and the stages' probabilities
// set. The rule's own test builds its deals the same way; that file is not
// changed, so this is a copy of its builder. No real data.

const { dir } = await runFromRecording({ answers: loadAnswers() });
const extracts = loadExtracts(dir);
export const real: Calibration = { ...loadCalibration() };
export const small: Calibration = { ...loadCalibration(), minSample: 5 };
const DAY = 86_400_000;
const RUN = Date.parse(AS_OF);
const SPREAD_FROM = Date.parse("2024-11-02T09:00:00Z");
const SPREAD_DAYS = 680;

type Outcome = "won" | "lost" | "no_decision";
/** `segment` is the deal's type, lead source and record type alike. `late`: made that many days before its history starts. `closedAt` null: still open. */
export type Spec = { path: string[]; outcome: Outcome; segment?: string; late?: number; owner?: number; at?: number; enter?: number[]; closedAt?: number | null };
const CLOSED: Record<Outcome, string> = { won: "Closed Won", lost: "Closed Lost", no_decision: "Closed No Decision" };
const stamp = (ms: number): string => new Date(ms).toISOString().replace("Z", "+0000");

export const USUAL = ["Prospecting", "Discovery", "Proposal", "Negotiation"];
/** `count` deals along `path`, `won` of them won and the rest lost, the wins spread evenly through them. */
export const deals = (count: number, path: string[], won: number, extra: Partial<Spec> = {}): Spec[] =>
  Array.from({ length: count }, (_, i) => ({ path, outcome: Math.floor(((i + 1) * won) / count) > Math.floor((i * won) / count) ? "won" : "lost", ...extra }));
/** `n` deals along `path`, made at `at`, still open. */
export const openDeals = (n: number, at: number, path = USUAL): Spec[] => Array.from({ length: n }, (_, i) => ({ path, outcome: "lost", at: at + i * 60_000, enter: path.map((_, k) => at + i * 60_000 + k * 1000), closedAt: null }));
export const EARLY = Date.parse("2025-04-20T09:00:00Z");
const PROBABILITIES: Record<string, number> = { Prospecting: 20, Qualified: 25, Discovery: 30, Proposal: 50, Negotiation: 70, "Legal Review": 90 };

/** `rename`: one stage's name changed everywhere, in the deals, the stage settings and the calibration. */
export type Options = { history?: "ok" | "none" | "unavailable"; stages?: "ok" | "no probabilities" | "unavailable"; probabilities?: Record<string, number | null>; calibration?: Calibration; rename?: [string, string] };

function extractsOf(specs: Spec[], options: Options): Map<string, unknown> {
  const changed = clone(extracts);
  const e = changed.get("opportunities") as OpportunityExtract;
  const owners = e.opportunities.status === "ok" ? [...new Set(e.opportunities.data.map((o) => o.OwnerId))] : ["005000000000000001"];
  const opportunities: OpportunityRow[] = [];
  const rows: HistoryRow[] = [];
  specs.forEach((s, i) => {
    const id = `006${String(900_000 + i).padStart(15, "0")}`;
    const start = s.at ?? SPREAD_FROM + Math.floor(((i * 0.6180339887) % 1) * SPREAD_DAYS * DAY) + i * 60_000;
    const created = s.late ? SPREAD_FROM - s.late * DAY : start;
    const enter = s.enter ?? s.path.map((_, k) => start + k * 60_000);
    const closed = s.closedAt === undefined ? start + 40 * DAY : s.closedAt;
    const closeDate = new Date(closed ?? RUN + 60 * DAY).toISOString().slice(0, 10);
    const stage = closed === null ? s.path.at(-1)! : CLOSED[s.outcome];
    opportunities.push({ Id: id, OwnerId: owners[(s.owner ?? 0) % owners.length]!, StageName: stage, Amount: null, CloseDate: closeDate, CreatedDate: stamp(created), IsClosed: closed !== null, IsWon: closed !== null && s.outcome === "won", LastActivityDate: null, Type: s.segment ?? null, LeadSource: s.segment ?? null, RecordType: s.segment ?? null, CurrencyIsoCode: null, LossReason: null });
    s.path.forEach((name, k) => rows.push({ Id: `008${String(rows.length + 1).padStart(15, "0")}`, OpportunityId: id, StageName: name, Amount: null, CloseDate: closeDate, CreatedDate: stamp(enter[k]!) }));
    if (closed !== null) rows.push({ Id: `008${String(rows.length + 1).padStart(15, "0")}`, OpportunityId: id, StageName: CLOSED[s.outcome], Amount: null, CloseDate: closeDate, CreatedDate: stamp(closed) });
  });
  if (e.opportunities.status === "ok") e.opportunities = { ...e.opportunities, data: opportunities };
  if (e.history.status === "ok") {
    const history = options.history ?? "ok";
    if (history === "ok") e.history = { ...e.history, data: rows };
    if (history === "none") e.history = { ...e.history, data: [] };
    if (history === "unavailable") e.history = { status: "unavailable", reason: "the read was refused", source: e.history.source } as OpportunityExtract["history"];
  }
  const stages = changed.get("opportunity-stages") as Sourced<StageRow[]>;
  assert.equal(stages.status, "ok");
  if (stages.status === "ok") {
    const set = { ...PROBABILITIES, ...options.probabilities };
    const read = options.stages ?? "ok";
    const named = (n: string): string => (options.rename && n === options.rename[0] ? options.rename[1] : n);
    const data = stages.data.map((r) => ({ ...r, ApiName: named(r.ApiName), MasterLabel: named(r.MasterLabel), DefaultProbability: read === "ok" && named(r.ApiName) in set ? set[named(r.ApiName)]! : read === "ok" ? r.DefaultProbability : null }));
    changed.set("opportunity-stages", read === "unavailable" ? { status: "unavailable", reason: "INSUFFICIENT_ACCESS: no", source: stages.source } : { ...stages, data, ...(read === "no probabilities" ? { missingFields: [PROBABILITY_FIELD] } : {}) });
  }
  return changed;
}

/** The rule's one finding on these deals, as the engine made it, marks and all. */
export function probabilityFinding(specs: Spec[], options: Options = {}): Finding {
  return probabilityAnalysis(specs, options).finding;
}

/**
 * What the analyses made here named for their probability finding, and where its number words claim nothing, by finding id: the latest of each
 * (DECISIONS.md 768, 773). A test that puts one of these findings in a run's place gives them to the strict trace with
 * the run folder's own, as the worker gives a run's, since the trace now holds a check (909).
 */
const madeHere: { named: Record<string, NamedValues[string]>; notFigures: Record<string, NotFigures[string]> } = { named: {}, notFigures: {} };
export function strictMadeHere(): { named: NamedValues; notFigures: NotFigures } {
  return { named: { ...madeHere.named }, notFigures: { ...madeHere.notFigures } };
}

/** The same, with the values its analysis named for the strict check (DECISIONS.md 768). */
export function probabilityAnalysis(specs: Spec[], options: Options = {}): { finding: Finding; named: NamedValues } {
  const r = options.rename;
  const named = (n: string): string => (r && n === r[0] ? r[1] : n);
  const c = options.calibration ?? small;
  const calibration = r ? { ...c, stages: c.stages.map((s) => ({ ...s, name: named(s.name) })) } : c;
  const renamed = r ? specs.map((s) => ({ ...s, path: s.path.map(named) })) : specs;
  const output = analyseExtracts(extractsOf(renamed, options), { calibration, modules: [historicPipelineModule] });
  const ours = output.insights.filter((f) => f.ruleId === PROBABILITY_RULE);
  assert.equal(ours.length, 1);
  // The probability finding's alone: the rest of this small org's analysis has nothing to do with the run it is put in.
  const id = ours[0]!.id;
  if (output.named?.[id]) madeHere.named[id] = output.named[id]!;
  if (output.notFigures?.[id]) madeHere.notFigures[id] = output.notFigures[id]!;
  return { finding: ours[0]!, named: output.named ?? {} };
}
