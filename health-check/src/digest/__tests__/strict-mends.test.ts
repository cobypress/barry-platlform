import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { RUN_DATES, strictDataset, strictUntraced } from "../strict.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import type { BuiltReport } from "../../narrative/sections.ts";
import type { NamedValues } from "../../engine/named.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { activityExtractor } from "../../extract/activity.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { userId } from "../../testing/synthetic-org.ts";

// Figures a real org's check couldn't trace under the strict trace, now named
// where their sentences are written (DECISIONS.md 909, as 848 named the
// probability dates): the sentence the customer reads is unchanged, and each
// figure traces to the finding's or metric's own values. Each test builds the
// state on the synthetic org and traces the sentence as the strict trace does.

const extracts = loadExtracts((await runFromRecording()).dir);
const EMPTY = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };

/** One finding's or metric's text, traced as the strict trace traces it: against its own computed values and names alone. */
function untraced(owner: { finding?: Finding; metric?: Metric }, text: string, spans: Array<{ start: number; end: number }>, named: NamedValues): string[] {
  const findings = owner.finding ? [owner.finding] : [];
  const metrics = owner.metric ? [owner.metric] : [];
  const report = { teamFindings: findings, metrics, input: { findings, metrics, manualSteps: [], calibration: { currency: "GBP" } } } as unknown as BuiltReport;
  const id = owner.finding?.id ?? owner.metric!.id;
  return strictUntraced(text, spans, scopeDataset(strictDataset(report, EMPTY, named), [id, RUN_DATES])).unmatched;
}

describe("act.event-link-collapse: one rep's fall, said beside an overall share that looks fine", () => {
  test("the rep's before and after shares trace to the finding's own values", () => {
    const changed = clone(extracts);
    const a = changed.get(activityExtractor.id) as { events: { data: Array<{ OwnerId: string; StartDateTime: string; WhatId: string | null }> } };
    for (const e of a.events.data) e.WhatId = e.OwnerId === userId(3) && e.StartDateTime.slice(0, 7) >= "2026-07" ? null : "006000000000001AAA";
    const out = analyseExtracts(changed);
    const f = out.findings.find((x) => x.ruleId === "act.event-link-collapse")!;
    const m = /looks fine at ([\d.]+)%, but it has fallen by at least half for .+, from ([\d.]+)% to ([\d.]+)%\.$/.exec(f.summary);
    assert.ok(m, f.summary);
    // Before 909's mend the two per-person shares were untraced ("15%", "0%" on the real org).
    assert.deepEqual(untraced({ finding: f }, f.summary, f.orgWords!.summary!.spans, out.named ?? {}), []);
    assert.equal(out.named![f.id]!["fallerPriorShare@percent"], Number(m[2]));
    assert.equal(out.named![f.id]!["fallerRecentShare@percent"], Number(m[3]));
  });
});

describe("historic.lost_value_by_stage: too many lost deals with no amount", () => {
  test("the count with no amount traces to the metric's own values, beside the count of lost deals", () => {
    const changed = clone(extracts);
    const opps = changed.get("opportunities") as { opportunities: { data: Array<{ Amount: number | null }> } };
    opps.opportunities.data.forEach((o, i) => i % 2 === 0 && (o.Amount = null));
    const out = analyseExtracts(changed);
    const metric = out.metrics.find((x) => x.id === "historic.lost_value_by_stage")!;
    assert.equal(metric.status, "not_measurable");
    const reason = (metric as Extract<Metric, { status: "not_measurable" }>).reason;
    const m = /^(\d+) of (\d+) lost deals have no amount, so the value lost would mislead\.$/.exec(reason);
    assert.ok(m, reason);
    assert.notEqual(m[1], m[2], "the two counts differ, so one can't stand in for the other");
    // Before the mend the first count was untraced ("189" of "703" on the real org).
    assert.deepEqual(untraced({ metric }, reason, metric.orgWords?.reason?.spans ?? [], out.named ?? {}), []);
    assert.equal(out.named![metric.id]!.noAmount, Number(m[1]));
  });
});
