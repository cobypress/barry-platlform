import { test, describe, before } from "node:test";
import assert from "node:assert/strict";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { journeyRecords, richSpecs, withJourney, type LeadSpec } from "../../testing/lead-journey-org.ts";
import { loadCalibration } from "../../testing/replay.ts";
import { rewordText } from "../../engine/automatic-words.ts";
import { plainWords } from "../../render/format.ts";
import { readDrivers, WIN_DRIVERS } from "../historic-pipeline/drivers.ts";
import type { AnalysisOutput } from "../../engine/evaluate.ts";
import type { Metric } from "../../schemas/index.ts";

// A too-few reason names exactly the set it counted (DECISIONS.md 898). For each
// of the eleven sites, an org where the broad thing exists and the counted set
// is empty, put through the real analysis: the sentence says there are none of
// the counted set, which is true, where before it said there were none of the
// broad thing, which was false. Each case says beside it how many of the broad
// thing there are and how many of the counted set. Each sentence is checked as
// it is stored, as an automatic run stores it and as the documents print it.

const NOW = "2026-10-31";
const DAY = 86_400_000;
const daysBefore = (n: number): string => new Date(Date.parse(`${NOW}T12:00:00.000Z`) - n * DAY).toISOString().replace(".000Z", ".000+0000");

let recorded: Map<string, unknown>;
before(async () => {
  recorded = loadExtracts((await runFromRecording()).dir);
});

/** The recorded org's extracts, each a copy, with one changed. */
function withChanged<T>(key: string, change: (data: T) => void): Map<string, unknown> {
  const out = new Map([...recorded].map(([k, v]) => [k, structuredClone(v)]));
  change(out.get(key) as T);
  return out;
}

type Row = Record<string, unknown> & { Id: string };
type Sourced = { status: "ok"; data: Row[] };
const reasonOf = (a: AnalysisOutput, ruleId: string): string => {
  const f = [...a.findings, ...a.insights].filter((x) => x.ruleId === ruleId);
  assert.equal(f.length, 1, ruleId);
  assert.equal(f[0]!.status, "not_measurable", ruleId);
  return f[0]!.notMeasurableReason!;
};
const metricReason = (a: AnalysisOutput, id: string): string => {
  const m = a.metrics.find((x) => x.id === id) as Metric;
  assert.equal(m.status, "not_measurable", id);
  return (m as Extract<Metric, { status: "not_measurable" }>).reason;
};

/** The sentence as stored, as an automatic run stores it, and as the documents print it. */
function says(text: string, stored: string, automatic: string, printed: string): void {
  assert.equal(text, stored);
  assert.equal(rewordText(text), automatic);
  assert.equal(plainWords(text), printed);
}

describe("leads: all 360 made 2 days before the run, one with a response (sites 1, 2, 3)", () => {
  let a: AnalysisOutput;
  let leads: Row[];
  before(() => {
    const extracts = withChanged<{ leads: Sourced }>("leads", (d) => {
      for (const l of d.leads.data) l.CreatedDate = daysBefore(2);
    });
    leads = (extracts.get("leads") as { leads: Sourced }).leads.data;
    // A task on the first lead a day after it was made: a lead with a response.
    const activity = extracts.get("activity") as { tasks: Sourced };
    activity.tasks.data.push({ Id: "00T000000000999AAA", OwnerId: "005000000000002AAA", WhoId: leads[0]!.Id, WhatId: null, CreatedDate: daysBefore(1), TaskSubtype: "Task" });
    a = analyseExtracts(extracts);
  });

  test("the counts beside the sentences", () => {
    // Leads: 360. Made more than 7 days ago: 0. Made more than 30 days ago: 0. With a response: 1.
    assert.equal(leads.length, 360);
    assert.equal(leads.filter((l) => String(l.CreatedDate) < daysBefore(7)).length, 0);
    assert.equal(leads.filter((l) => String(l.CreatedDate) < daysBefore(30)).length, 0);
  });

  // The recorded org's Lead Status history starts in 2025, so the sentence goes on to say so; the clause is checked whole.
  const clause = (text: string, start: string): string => {
    assert.ok(text.startsWith(start), text);
    return text.slice(0, start.length);
  };

  test("1: lead.no-first-response", () => {
    const start = "There are no leads made in the last year and more than 7 days ago, which is below the calibrated minimum of 20.";
    says(clause(reasonOf(a, "lead.no-first-response"), start), start, "There are no leads made in the last year and more than 7 days ago, which is below our minimum of 20.", "There are no leads made in the last year and more than 7 days ago, which is fewer than the 20 we need for a reliable figure.");
  });

  test("2: lead.response-time and the response metric", () => {
    // One lead has a response (the task above), so "There are no leads with a response" would be false; this is true.
    const start = "There are no leads with a response, made in the last year and more than 7 days ago, which is below the calibrated minimum of 20.";
    for (const text of [reasonOf(a, "lead.response-time"), metricReason(a, "lead.median_response_hours")]) {
      says(clause(text, start), start, "There are no leads with a response, made in the last year and more than 7 days ago, which is below our minimum of 20.", "There are no leads with a response, made in the last year and more than 7 days ago, which is fewer than the 20 we need for a reliable figure.");
    }
  });

  test("3: the lead conversion rate metric, as its rule already says", () => {
    says(metricReason(a, "lead.conversion_rate"), "There are no leads old enough to judge, which is below the calibrated minimum of 20.", "There are no leads old enough to judge, which is below our minimum of 20.", "There are no leads old enough to judge, which is fewer than the 20 we need for a reliable figure.");
    assert.equal(reasonOf(a, "lead.conversion-by-source"), metricReason(a, "lead.conversion_rate"));
  });
});

test("4: won deals from leads exist, none from leads made early enough to judge", () => {
  // Every lead in the period lost; 3 leads made 5 to 7 days ago, after the period ends, became won deals.
  const specs: LeadSpec[] = richSpecs().map((s) => (s.outcome === "won" ? { ...s, outcome: "lost" as const } : s));
  specs.push(...Array.from({ length: 3 }, (_, i): LeadSpec => ({ source: "Web", made: 5 + i, convertedAfter: 0, outcome: "won", closedAfter: 1 })));
  // Won deals from leads: 3. From leads made early enough to judge: 0.
  assert.equal(specs.filter((s) => s.outcome === "won").length, 3);
  const a = analyseExtracts(withJourney(recorded, journeyRecords(specs)));
  says(metricReason(a, "lead.days_to_won"), "There are no won deals from leads made early enough to judge, which is below the calibrated minimum of 20.", "There are no won deals from leads made early enough to judge, which is below our minimum of 20.", "There are no won deals from leads made early enough to judge, which is fewer than the 20 we need for a reliable figure.");
});

test("5: 80 reports, all made 30 days before the run, none more than 90 days old", () => {
  const extracts = withChanged<Sourced>("reports", (d) => {
    for (const r of d.data) r.CreatedDate = daysBefore(30);
  });
  const reports = (extracts.get("reports") as Sourced).data;
  // Reports: 80. More than 90 days old: 0.
  assert.equal(reports.length, 80);
  assert.equal(reports.filter((r) => String(r.CreatedDate) < daysBefore(90)).length, 0);
  // Not thin to scoring, and not "our minimum": a fixed minimum of ours (879).
  says(reasonOf(analyseExtracts(extracts), "utl.unused-reports"), "There are no reports more than 90 days old, which is below the 50 needed for a usage rate to mean anything.", "There are no reports more than 90 days old, which is below the 50 needed for a usage rate to mean anything.", "There are no reports more than 90 days old, which is below the 50 needed for a usage rate to mean anything.");
});

type Opportunities = { opportunities: Sourced; history: Sourced };
const closedIn = (d: Row): boolean => d.IsClosed === true && String(d.CloseDate) >= "2024-10-31" && String(d.CloseDate) <= NOW;

describe("deals: every deal made on 1 November 2024, two years before the run (sites 6, 7)", () => {
  let a: AnalysisOutput;
  let deals: Row[];
  before(() => {
    const extracts = withChanged<Opportunities>("opportunities", (d) => {
      for (const o of d.opportunities.data) o.CreatedDate = "2024-11-01T12:00:00.000+0000";
    });
    deals = (extracts.get("opportunities") as Opportunities).opportunities.data;
    a = analyseExtracts(extracts);
  });

  test("the counts beside the sentences", () => {
    // Won deals closed in the window: some. Created in the last year: 0.
    assert.ok(deals.filter((d) => d.IsWon === true && closedIn(d)).length > 20);
    assert.equal(deals.filter((d) => String(d.CreatedDate) >= daysBefore(365)).length, 0);
  });

  test("6: activity per won deal and per lost deal", () => {
    for (const [id, category] of [["activity.per_won_deal", "won"], ["activity.per_lost_deal", "lost"]] as const) {
      says(metricReason(a, id), `There are no ${category} deals created in the last year, which is below the calibrated minimum of 20.`, `There are no ${category} deals created in the last year, which is below our minimum of 20.`, `There are no ${category} deals created in the last year, which is fewer than the 20 we need for a reliable figure.`);
    }
  });

  test("7: won against lost, the zero form of 882 kept", () => {
    says(reasonOf(a, "act.won-vs-lost-activity"), "No won and no lost deals created in the last year is below the calibrated minimum of 20 each.", "No won and no lost deals created in the last year is below our minimum of 20 each.", "No won and no lost deals created in the last year is fewer than the 20 we need for a reliable figure each.");
  });
});

test("8: closed deals exist, every one closed as no decision, so no won and lost deals", () => {
  const extracts = withChanged<Opportunities>("opportunities", (d) => {
    const closed = new Set(d.opportunities.data.filter((o) => o.IsClosed === true).map((o) => o.Id));
    for (const o of d.opportunities.data) if (closed.has(o.Id)) Object.assign(o, { StageName: "Closed No Decision", IsWon: false });
    for (const h of d.history.data) if (closed.has(String(h.OpportunityId)) && /^Closed/.test(String(h.StageName))) h.StageName = "Closed No Decision";
  });
  const deals = (extracts.get("opportunities") as Opportunities).opportunities.data;
  // Closed deals in the window: more than 20. Won or lost: 0.
  assert.ok(deals.filter(closedIn).length > 20);
  assert.equal(deals.filter((d) => d.IsClosed === true && d.StageName !== "Closed No Decision").length, 0);
  const a = analyseExtracts(extracts);
  for (const id of ["historic.win_rate", "historic.win_rate_by_value"]) {
    says(metricReason(a, id), "There are no won and lost deals, which is below the calibrated minimum of 20.", "There are no won and lost deals, which is below our minimum of 20.", "There are no won and lost deals, which is fewer than the 20 we need for a reliable figure.");
  }
  // The rate over every closed deal is measured: the broad thing exists.
  assert.equal(a.metrics.find((x) => x.id === "historic.win_rate_including_no_decision")?.status, "measured");
});

/** Each closed deal of these outcomes left with one stage history row, its close: no open stage ever recorded. */
function closedOnly(outcomes: ReadonlySet<"won" | "lost">, also: (o: Row, history: Row[]) => boolean = () => true): Map<string, unknown> {
  return withChanged<Opportunities>("opportunities", (d) => {
    const outcome = (o: Row): "won" | "lost" | null => (o.IsClosed !== true ? null : o.IsWon === true ? "won" : o.StageName === "Closed No Decision" ? null : "lost");
    const rows = new Map<string, Row[]>();
    for (const h of d.history.data) rows.set(String(h.OpportunityId), [...(rows.get(String(h.OpportunityId)) ?? []), h]);
    const chosen = new Map(d.opportunities.data.filter((o) => { const c = outcome(o); return c !== null && outcomes.has(c) && also(o, rows.get(o.Id) ?? []); }).map((o) => [o.Id, o]));
    d.history.data = d.history.data.filter((h) => !chosen.has(String(h.OpportunityId)));
    let n = 0;
    for (const o of chosen.values()) {
      n++;
      d.history.data.push({ Id: `008000000009${String(n).padStart(3, "0")}AAA`, OpportunityId: o.Id, StageName: o.StageName, Amount: o.Amount, CloseDate: o.CloseDate, CreatedDate: `${String(o.CloseDate)}T12:00:00.000+0000` });
    }
  });
}

describe("won and lost deals with no open stage in their history (site 9)", () => {
  let a: AnalysisOutput;
  let deals: Row[];
  before(() => {
    const extracts = closedOnly(new Set(["won", "lost"]));
    deals = (extracts.get("opportunities") as Opportunities).opportunities.data;
    a = analyseExtracts(extracts);
  });

  test("9: the sales cycle metrics", () => {
    // Won deals closed in the window: more than 20. With a sales cycle we can measure: 0 (each has history, none of it open).
    assert.ok(deals.filter((d) => d.IsWon === true && closedIn(d)).length > 20);
    for (const [id, outcome] of [["historic.sales_cycle_won", "won"], ["historic.sales_cycle_lost", "lost"]] as const) {
      says(metricReason(a, id), `There are no ${outcome} deals with a sales cycle we can measure, which is below the calibrated minimum of 20.`, `There are no ${outcome} deals with a sales cycle we can measure, which is below our minimum of 20.`, `There are no ${outcome} deals with a sales cycle we can measure, which is fewer than the 20 we need for a reliable figure.`);
    }
  });
});

test("10: the quarterly cycle point, in a quarter whose won deals have no open stage in their history", () => {
  // The second quarter of 2026, closed by CloseDate or by a closing row of the stage history; the other quarters as recorded, so the metric is measured.
  const inQ = (day: unknown): boolean => String(day).slice(0, 10) >= "2026-04-01" && String(day).slice(0, 10) <= "2026-06-30";
  const extracts = closedOnly(new Set(["won"]), (o, history) => inQ(o.CloseDate) || history.some((h) => /^Closed/.test(String(h.StageName)) && inQ(h.CreatedDate)));
  const a = analyseExtracts(extracts);
  const point = (id: string) => {
    const m = a.metrics.find((x) => x.id === id)!;
    assert.equal(m.status, "measured", id);
    return (m as Extract<Metric, { status: "measured" }>).series.find((p) => p.date === "2026-04-01")!;
  };
  // Won deals that quarter: more than 0. With a sales cycle we can measure: 0.
  assert.ok(point("historic.quarterly_won").n > 0);
  const p = point("historic.quarterly_median_cycle");
  assert.equal(p.n, 0);
  says(p.notMeasurableReason!, "There are no won deals with a sales cycle we can measure, which is below the calibrated minimum of 20", "There are no won deals with a sales cycle we can measure, which is below our minimum of 20", "There are no won deals with a sales cycle we can measure, which is fewer than the 20 we need for a reliable figure");
});

test("11: the win drivers' long-cycle factor, with won deals but none with stage history", () => {
  const extracts = closedOnly(new Set(["won"]));
  const deals = (extracts.get("opportunities") as Opportunities).opportunities.data;
  // Won deals closed in the window: more than 20. With stage history (an open stage recorded): 0.
  assert.ok(deals.filter((d) => d.IsWon === true && closedIn(d)).length > 20);
  const m = analyseExtracts(extracts).metrics.find((x) => x.id === WIN_DRIVERS)!;
  const clause = "There are no won deals with stage history, which is below the calibrated minimum of 20, too few to say how long a won deal usually takes.";
  // The other factors can still be compared with the lost deals alone, so the metric is measured and the long factor holds its reason.
  if (m.status === "measured") assert.equal(readDrivers(m).find((d) => d.key === "long")!.reason, clause);
  else assert.ok(m.reason.includes(`Took longer than 75% of won deals: ${clause}`), m.reason);
  says(clause, clause, "There are no won deals with stage history, which is below our minimum of 20, too few to say how long a won deal usually takes.", "There are no won deals with stage history, which is fewer than the 20 we need for a reliable figure, too few to say how long a won deal usually takes.");
});

// The second part of 898: the pass and issue sentences of the same rules name the set their share is of, in the words of their too-few reasons.
test("the shares of the same rules are of the set the too-few reasons name", () => {
  const a = analyseExtracts(recorded);
  const summary = (ruleId: string): string => [...a.findings, ...a.insights].find((f) => f.ruleId === ruleId)!.summary!;
  assert.match(summary("lead.conversion-by-source"), /^[\d.]+% of leads old enough to judge convert /);
  assert.match(summary("lead.no-first-response"), /^Leads made in the last year and more than 7 days ago with no logged response: \d+ of \d+ /);
  assert.match(summary("utl.unused-reports"), /^(\d+ of \d+ reports more than 90 days old \(|[\d.]+% of reports more than 90 days old haven't)/);
  assert.match(summary("act.deals-without-activity"), /^(Won and lost deals created in the last year with no task|Affected: \d+ of \d+ won and lost deals created in the last year )/);
});

// A window under a year (DECISIONS.md 898, after review): a consultant's calibration may set one, and the leads read
// and the deals closed in it are cut by it, so the nouns say its months. The org below has the broad thing in months
// 7 to 12 before the run, which a noun saying "in the last year" would claim, and none of the counted set.
describe("a 6-month window (sites 1, 2, 6, 7 and the same rules' shares)", () => {
  const WINDOW = { from: "2026-04-30", to: NOW };
  const options = () => ({ calibration: { ...loadCalibration(), analysisWindowMonths: 6 }, window: WINDOW });

  test("1, 2: leads made 9 months ago are not read; those read are 2 days old", () => {
    const extracts = withChanged<{ leads: Sourced }>("leads", (d) => {
      d.leads.data.forEach((l, i) => (l.CreatedDate = i < 300 ? daysBefore(270) : daysBefore(2)));
    });
    const all = (extracts.get("leads") as { leads: Sourced }).leads.data;
    // Leads made in months 7 to 12: 300. Read, as the extract reads from the window's start: 60. Of those, more than 7 days old: 0.
    assert.equal(all.filter((l) => String(l.CreatedDate) === daysBefore(270)).length, 300);
    (extracts.get("leads") as { leads: Sourced }).leads.data = all.filter((l) => String(l.CreatedDate).slice(0, 10) >= WINDOW.from);
    const read = (extracts.get("leads") as { leads: Sourced }).leads.data;
    assert.equal(read.length, 60);
    assert.equal(read.filter((l) => String(l.CreatedDate) < daysBefore(7)).length, 0);
    const activity = extracts.get("activity") as { tasks: Sourced };
    activity.tasks.data.push({ Id: "00T000000000999AAA", OwnerId: "005000000000002AAA", WhoId: read[0]!.Id, WhatId: null, CreatedDate: daysBefore(1), TaskSubtype: "Task" });
    const a = analyseExtracts(extracts, options());
    const first = reasonOf(a, "lead.no-first-response");
    assert.ok(first.startsWith("There are no leads made in the last 6 months and more than 7 days ago, which is below the calibrated minimum of 20."), first);
    assert.equal(rewordText(first).split(".")[0], "There are no leads made in the last 6 months and more than 7 days ago, which is below our minimum of 20");
    assert.equal(plainWords(first).split(".")[0], "There are no leads made in the last 6 months and more than 7 days ago, which is fewer than the 20 we need for a reliable figure");
    for (const text of [reasonOf(a, "lead.response-time"), metricReason(a, "lead.median_response_hours")]) {
      assert.ok(text.startsWith("There are no leads with a response, made in the last 6 months and more than 7 days ago, which is below the calibrated minimum of 20."), text);
    }
  });

  test("6, 7: won and lost deals created in the last year, all closed 9 months ago", () => {
    const extracts = withChanged<Opportunities>("opportunities", (d) => {
      const closed = new Set(d.opportunities.data.filter((o) => o.IsClosed === true).map((o) => o.Id));
      for (const o of d.opportunities.data) {
        o.CreatedDate = "2025-11-15T12:00:00.000+0000";
        if (closed.has(o.Id)) o.CloseDate = "2026-02-01";
      }
      // No history: each closes on its CloseDate.
      d.history.data = d.history.data.filter((h) => !closed.has(String(h.OpportunityId)));
    });
    const deals = (extracts.get("opportunities") as Opportunities).opportunities.data;
    // Won deals created in the last year: more than 20. Closed in the last 6 months: 0.
    assert.ok(deals.filter((d) => d.IsWon === true && String(d.CreatedDate) >= daysBefore(365)).length > 20);
    assert.equal(deals.filter((d) => d.IsClosed === true && String(d.CloseDate) >= WINDOW.from).length, 0);
    const a = analyseExtracts(extracts, options());
    for (const [id, category] of [["activity.per_won_deal", "won"], ["activity.per_lost_deal", "lost"]] as const) {
      says(metricReason(a, id), `There are no ${category} deals created in the last year and closed in the last 6 months, which is below the calibrated minimum of 20.`, `There are no ${category} deals created in the last year and closed in the last 6 months, which is below our minimum of 20.`, `There are no ${category} deals created in the last year and closed in the last 6 months, which is fewer than the 20 we need for a reliable figure.`);
    }
    says(reasonOf(a, "act.won-vs-lost-activity"), "No won and no lost deals created in the last year and closed in the last 6 months is below the calibrated minimum of 20 each.", "No won and no lost deals created in the last year and closed in the last 6 months is below our minimum of 20 each.", "No won and no lost deals created in the last year and closed in the last 6 months is fewer than the 20 we need for a reliable figure each.");
    const f = [...a.findings, ...a.insights].find((x) => x.ruleId === "act.deals-without-activity")!;
    assert.equal(f.summary, "There are no won and lost deals created in the last year and closed in the last 6 months to check.");
  });

  test("the shares, on the recorded org read with a 6-month window", () => {
    const a = analyseExtracts(recorded, options());
    const summary = (ruleId: string): string => [...a.findings, ...a.insights].find((f) => f.ruleId === ruleId)!.summary!;
    assert.match(summary("lead.no-first-response"), /^Leads made in the last 6 months and more than 7 days ago with no logged response: \d+ of \d+ /);
    assert.match(summary("act.deals-without-activity"), /^(Won and lost deals created in the last year and closed in the last 6 months with no task|Affected: \d+ of \d+ won and lost deals created in the last year and closed in the last 6 months )/);
  });

  test("24 months, as every automatic run: the year, byte for byte", () => {
    const a = analyseExtracts(recorded);
    assert.match([...a.findings, ...a.insights].find((f) => f.ruleId === "lead.no-first-response")!.summary!, /^Leads made in the last year and more than 7 days ago with no logged response: /);
    assert.ok(!JSON.stringify([...a.findings, ...a.metrics]).includes("months and more than"));
    assert.ok(!JSON.stringify([...a.findings, ...a.metrics]).includes("closed in the last"));
  });
});
