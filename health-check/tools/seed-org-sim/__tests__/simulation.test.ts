// DECISIONS.md 885's simulation: the seeding tool's seed, setup and a tick a day
// on its fake org, each evening put through the engine's own analysis. The days
// asserted here are the ones tools/seed-org/README.md states.

import { test } from "node:test";
import assert from "node:assert/strict";
import { simulate, type Day } from "../simulate.ts";
import { CALL_LIMIT } from "../../seed-org/tick.ts";

const DAYS = 32;

/** The tick number (1 is the first day after the seed) on which `hit` first holds. */
const first = (table: Day[], hit: (d: Day) => boolean): number | null => {
  const i = table.findIndex(hit);
  return i < 0 ? null : i + 1;
};

test(`seed, then ${DAYS} daily ticks: the days each history-based check first has something to read`, { timeout: 600_000 }, async () => {
  const { table, fake } = await simulate(DAYS);
  const stages = Object.keys(table[0]!.lags);
  const rows = stages.map((s) => ({ stage: s, tested: first(table, (d) => d.tested.includes(s)), named: first(table, (d) => d.named.includes(s)) }));
  const days = {
    probabilityNamed: first(table, (d) => d.named.length > 0),
    pathInsight: first(table, (d) => d.pathInsights > 0),
    casePaths: first(table, (d) => d.casePaths),
    leadJourney: first(table, (d) => d.leadJourney),
    leadResponse: first(table, (d) => d.leadResponse),
  };
  // The table the README states, printed so a change to the tool shows its effect.
  console.log("stage | first tested (tick) | first named (tick)");
  for (const r of rows) console.log(`${r.stage} | ${r.tested ?? "-"} | ${r.named ?? "-"}`);
  console.log(JSON.stringify({ ...days, maxCalls: Math.max(...table.map((d) => d.tickCalls)) }));

  // Every tick stays inside its API budget.
  for (const d of table) assert.ok(d.tickCalls > 0 && d.tickCalls < CALL_LIMIT, `${d.day}: ${d.tickCalls} calls`);
  // Every open stage is tested within three ticks of the seed.
  for (const r of rows) assert.ok(r.tested !== null && r.tested <= 3, `${r.stage} first tested on tick ${r.tested}`);
  // The decision's bar: stage probability and path insights both within a week of daily ticks.
  assert.ok(days.probabilityNamed !== null && days.probabilityNamed <= 7, `probability first named on tick ${days.probabilityNamed}`);
  assert.ok(days.pathInsight !== null && days.pathInsight <= 7, `path insight first on tick ${days.pathInsight}`);
  // The case status paths wait for their own 14-day least lag; the lead journey for its 30-day one.
  assert.ok(days.casePaths !== null && days.casePaths <= 16, `case paths first measured on tick ${days.casePaths}`);
  assert.ok(days.leadJourney !== null && days.leadJourney <= DAYS, `lead journey first measured on tick ${days.leadJourney}`);
  // With Lead Status history switched on by setup, the response checks have changes to read.
  assert.ok(days.leadResponse !== null && days.leadResponse <= 7, `lead response first measured on tick ${days.leadResponse}`);
  assert.ok(fake.leadHistory.length > 0);
});
