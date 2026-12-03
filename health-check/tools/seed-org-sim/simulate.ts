// The simulation DECISIONS.md 885 asks for: `seed`, `setup`, then a `tick` a day
// against the seeding tool's fake org, and after each day the fake org's records
// turned into the extracts the engine reads and put through the engine's own
// analysis, with the run's date set to that evening. It records the day each
// open stage is first tested and first named by the stage probabilities, the day
// the path insights first raise an insight, and the days the case status paths
// and the lead journey first measure.
//
// Test code only. It lives apart from tools/seed-org because it reads the engine
// (src/), and the seeding tool itself may borrow nothing from src but
// src/testing (tools/seed-org/__tests__/boundary.test.ts). Nothing under src
// imports it. It never runs `sf`: the fake answers every call.

import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { main } from "../seed-org/cli.ts";
import { FakeOrg } from "../seed-org/__tests__/fake-sf.ts";
import { dayPlus } from "../seed-org/tick.ts";
import type { State } from "../seed-org/state.ts";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../src/testing/harness.ts";
import { loadCalibration } from "../../src/testing/replay.ts";
import { ALL_MODULES } from "../../src/domains/index.ts";
import { PROBABILITY_METRIC, PROBABILITY_RULE } from "../../src/domains/historic-pipeline/probability/index.ts";
import type { AnalysisOutput } from "../../src/engine/evaluate.ts";
import type { Calibration, Metric } from "../../src/schemas/index.ts";

export const SEED_DAY = "2026-12-03";
/** The probability Salesforce sets on each standard open stage of a new org, as hc-seed has them. */
export const PROBABILITIES = [10, 10, 20, 50, 60, 70, 75, 90];

type Rec = { sobject: string; fields: Record<string, unknown> };
type Read = { status: string; data: unknown[]; source?: unknown };

/** The fake org's records as the engine's extracts hold them, in place of the recording's. */
export function extractsOf(base: Map<string, unknown>, fake: FakeOrg, stages: { open: string[]; won: string; lost: string }): Map<string, unknown> {
  const out = structuredClone(base);
  const of = (sobject: string): [string, Rec][] => [...fake.records].filter(([, r]) => r.sobject === sobject);
  const f = (r: Rec, k: string) => (r.fields[k] ?? null) as never;

  const opps = out.get("opportunities") as { opportunities: Read; history: Read; names: Record<string, string> };
  opps.names = {};
  opps.opportunities.data = of("Opportunity").map(([Id, r]) => ({ Id, OwnerId: f(r, "OwnerId"), StageName: f(r, "StageName"), Amount: f(r, "Amount"), CloseDate: f(r, "CloseDate"), CreatedDate: f(r, "CreatedDate"), IsClosed: r.fields.IsClosed === true, IsWon: r.fields.IsWon === true, LastActivityDate: null, Type: f(r, "Type"), LeadSource: f(r, "LeadSource"), RecordType: null, CurrencyIsoCode: null, LossReason: null, AccountId: f(r, "AccountId") }));
  opps.history.data = fake.oppRows.map((h) => ({ ...h }));

  const stageRows = out.get("opportunity-stages") as Read;
  stageRows.data = [
    ...stages.open.map((s, i) => ({ ApiName: s, MasterLabel: s, IsActive: true, IsClosed: false, IsWon: false, SortOrder: i + 1, DefaultProbability: PROBABILITIES[i] ?? 50 })),
    { ApiName: stages.won, MasterLabel: stages.won, IsActive: true, IsClosed: true, IsWon: true, SortOrder: stages.open.length + 1, DefaultProbability: 100 },
    { ApiName: stages.lost, MasterLabel: stages.lost, IsActive: true, IsClosed: true, IsWon: false, SortOrder: stages.open.length + 2, DefaultProbability: 0 },
  ];

  const users = out.get("users") as Read;
  const template = users.data[0] as Record<string, unknown>;
  users.data = of("User").map(([Id, r]) => ({ ...template, Id, Name: `${f(r, "FirstName")} ${f(r, "LastName")}`, Username: f(r, "Username"), Email: f(r, "Email"), IsActive: r.fields.IsActive !== false, UserRole: { Name: r.fields.Department === "Support" ? "Support" : "Sales" } }));

  const leads = out.get("leads") as { leads: Read; statusChanges: Read; campaigns: Read; members: Read };
  leads.leads.data = of("Lead").map(([Id, r]) => ({ Id, OwnerId: f(r, "OwnerId"), LeadSource: f(r, "LeadSource"), CreatedDate: f(r, "CreatedDate"), IsConverted: r.fields.IsConverted === true, ConvertedDate: f(r, "ConvertedDate"), ConvertedOpportunityId: f(r, "ConvertedOpportunityId"), ConvertedContactId: f(r, "ConvertedContactId") }));
  leads.statusChanges.data = fake.leadHistory.map((h) => ({ ...h }));
  leads.campaigns.data = of("Campaign").map(([Id, r]) => ({ Id, Type: f(r, "Type"), ActualCost: f(r, "ActualCost") }));
  leads.members.data = of("CampaignMember").filter(([, r]) => r.fields.LeadId).map(([Id, r]) => ({ Id, CampaignId: f(r, "CampaignId"), LeadId: f(r, "LeadId") }));

  const setup = out.get("service-setup") as { statuses: Read };
  setup.statuses.data = [["New", false], ["Working", false], ["Escalated", false], ["Closed", true]].map(([s, closed]) => ({ ApiName: s, MasterLabel: s, IsClosed: closed }));
  const cases = out.get("service-cases") as { open: Read; closedCases: Read };
  const all = of("Case");
  cases.open.data = all.filter(([, r]) => r.fields.IsClosed !== true).map(([Id, r]) => ({ Id, Status: f(r, "Status"), Priority: f(r, "Priority"), Origin: f(r, "Origin"), OwnerId: f(r, "OwnerId"), CreatedDate: f(r, "CreatedDate"), ContactId: f(r, "ContactId"), AccountId: f(r, "AccountId") }));
  cases.closedCases.data = all.filter(([, r]) => r.fields.IsClosed === true).map(([Id, r]) => ({ Id, CreatedDate: f(r, "CreatedDate"), ClosedDate: f(r, "ClosedDate"), Priority: f(r, "Priority"), Origin: f(r, "Origin"), OwnerId: f(r, "OwnerId"), Type: null, Reason: null }));
  const activity = out.get("service-activity") as { statusChanges: Read };
  activity.statusChanges.data = fake.caseHistory.map((h) => ({ ...h }));
  return out;
}

/** The recording's calibration with the seeded org's stages in place of the synthetic org's. */
export function calibrationOf(stages: { open: string[]; won: string; lost: string }): Calibration {
  const base = loadCalibration();
  return { ...base, stages: [...stages.open.map((name, i) => ({ name, category: "open" as const, order: i + 1 })), { name: stages.won, category: "won" as const }, { name: stages.lost, category: "lost" as const }], users: [], scope: { ...base.scope, recordTypes: "all" } } as Calibration;
}

export type Day = {
  day: string;
  tickCalls: number;
  tested: string[];
  named: string[];
  lags: Record<string, number>;
  pathInsights: number;
  casePaths: boolean;
  leadJourney: boolean;
  leadResponse: boolean;
  why: { probability: string; paths: string; cases: string; journey: string };
};

const metricOf = (a: AnalysisOutput, id: string): Metric | undefined => [...a.metrics, ...(a.insightMetrics ?? [])].find((m) => m.id === id);
const measured = (m: Metric | undefined): boolean => m?.status === "measured";
const metricWhy = (m: Metric | undefined): string => (!m ? "absent" : m.status === "measured" ? "measured" : `${m.status}: ${String((m as { reason?: string }).reason ?? "").slice(0, 200)}`);
const reason = (a: AnalysisOutput, ruleId: string): string => {
  const f = [...a.findings, ...a.insights].filter((x) => x.ruleId === ruleId);
  return f.map((x) => `${x.status}: ${(x.notMeasurableReason ?? x.summary ?? "").slice(0, 160)}`).join(" / ");
};

/** Seeds the fake, switches Lead Status history on, then ticks `days` days and analyses each evening. */
export async function simulate(days: number): Promise<{ table: Day[]; state: State; fake: FakeOrg }> {
  const base = loadExtracts((await runFromRecording({ modules: ALL_MODULES })).dir);
  const fake = new FakeOrg();
  const dir = mkdtempSync(join(tmpdir(), "seed-org-sim-"));
  const run = (args: string[]) => {
    const lines: string[] = [];
    const code = main([...args, "--org", "hc-seed", "--state", dir], fake.runner, (l) => lines.push(l));
    if (code !== 0) throw new Error(`${args[0]} exited ${code}: ${lines.join("\n")}`);
    return lines.join("\n");
  };
  fake.clock = Date.parse(`${SEED_DAY}T12:00:00.000Z`);
  run(["seed", "--date", SEED_DAY]);
  const stages = (JSON.parse(readFileSync(join(dir, "state.json"), "utf8")) as State).model!.stages;
  const calibration = calibrationOf(stages);
  const table: Day[] = [];
  for (let n = 1; n <= days; n++) {
    const day = dayPlus(SEED_DAY, n);
    fake.clock = Date.parse(`${day}T12:00:00.000Z`);
    if (n === 1) run(["setup", "--date", day]);
    const out = run(["tick", "--date", day]);
    const tickCalls = Number(/sf calls made: (\d+)/.exec(out)?.[1] ?? -1);
    const now = new Date(`${day}T23:00:00.000Z`);
    const a = analyseExtracts(extractsOf(base, fake, stages), { calibration, now, window: { from: dayPlus(day, -730), to: day }, modules: ALL_MODULES });
    const p = metricOf(a, PROBABILITY_METRIC);
    const stats = (p?.status === "measured" ? p.stats : {}) as Record<string, number>;
    const tested: string[] = [];
    const named: string[] = [];
    const lags: Record<string, number> = {};
    stages.open.forEach((s, i) => {
      if (stats[`stage${i + 1}Tested`] === 1) tested.push(s);
      if (stats[`stage${i + 1}Named`] === 1) named.push(s);
      lags[s] = stats[`stage${i + 1}LagDays`] ?? -1;
    });
    const insights = [...a.findings, ...a.insights].filter((x) => x.ruleId === "pipe.path-insights" && x.status === "issue");
    table.push({
      day,
      tickCalls,
      tested,
      named,
      lags,
      pathInsights: insights.length,
      casePaths: measured(metricOf(a, "service.status_paths")),
      leadJourney: measured(metricOf(a, "lead.days_to_won")),
      leadResponse: [...a.findings].some((x) => x.ruleId === "lead.response-time" && x.status !== "not_measurable"),
      why: { probability: reason(a, PROBABILITY_RULE), paths: reason(a, "pipe.path-insights"), cases: metricWhy(metricOf(a, "service.status_paths")), journey: metricWhy(metricOf(a, "lead.days_to_won")) },
    });
  }
  return { table, state: JSON.parse(readFileSync(join(dir, "state.json"), "utf8")) as State, fake };
}

if (import.meta.main) {
  const { table } = await simulate(Number(process.argv[2] ?? 21));
  for (const d of table) {
    console.log(`${d.day} calls ${d.tickCalls} tested ${d.tested.length} [${d.tested.join("|")}] named [${d.named.join("|")}] lags ${JSON.stringify(Object.values(d.lags))} insights ${d.pathInsights} cases ${d.casePaths} journey ${d.leadJourney} response ${d.leadResponse}`);
    if (process.argv[3]) console.log("   ", JSON.stringify(d.why));
  }
}
