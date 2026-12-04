import { test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { SALES_CLOUD_MODULES } from "../../domains/index.ts";
import { runHealthCheck } from "../../engine/run.ts";
import { checkedDigest } from "../../digest/checked.ts";
import { buildReport } from "../../narrative/sections.ts";
import { executiveHtml } from "../../render/executive.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { loadRun } from "../../render/render-run.ts";
import { pageText } from "../../worker/portal-documents.ts";
import { loadExtracts, tempDir } from "../../testing/harness.ts";
import { loadCalibration, syntheticProvider } from "../../testing/replay.ts";
import { Simulator, SYNTHETIC_RECORDS } from "../../testing/simulator.ts";
import * as org from "../../testing/synthetic-org.ts";
import type { OpportunityExtract } from "../opportunities.ts";

// DECISIONS.md 916: one deal's Amount past what any org holds (the reviewer's 2e15) is read as no amount,
// as a blank one is, and said; the other deals' figures print as before, never "not measured".

const NOTE = "1 deal has an Amount too large to be a real figure, so we count it as having no amount.";
const open = (org.pipeline.opportunities as Array<{ Id: string; IsClosed: boolean; Amount: number | null }>).filter((o) => !o.IsClosed);
const junk = open[0]!;
junk.Amount = 2e15;
const res = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(org.AS_OF), transport: new Simulator(), connectedUser: org.CONNECTED_USER, log: () => {} });
const read = <T>(file: string): T => JSON.parse(readFileSync(join(res.dir, file), "utf8")) as T;

test("the deal's Amount is read as none, the deal marked, and counted", () => {
  const extract = loadExtracts(res.dir).get("opportunities") as OpportunityExtract;
  const deal = extract.opportunities.status === "ok" ? extract.opportunities.data.find((o) => o.Id === junk.Id) : undefined;
  assert.equal(deal?.Amount, null);
  assert.equal(deal?.AmountTooLarge, true);
  assert.equal(extract.amountsTooLarge, 1);
});

test("the figures that sum amounts print the other deals' figures, with the note", () => {
  const { input, pseudonyms } = loadRun(res.dir);
  const report = buildReport(input);
  for (const html of [fullReportHtml(report, pseudonyms), executiveHtml(report, pseudonyms)]) {
    const text = pageText(html);
    assert.doesNotMatch(text, /not measured/i);
    assert.match(text, /You have \d+ open deals worth £[\d.,]+[km]?/);
  }
  const metric = input.metrics.find((m) => m.id === "current.open_pipeline")!;
  assert.equal(metric.status, "measured");
  assert.ok(metric.assumptions.some((a) => a === NOTE), metric.assumptions.join(" | "));
  assert.ok(input.findings.find((f) => f.ruleId === "cur.coverage")!.summary.endsWith(NOTE));
});

test("the missing-amount list says why, and the note's figure traces", () => {
  const lists = read<{ lists: Array<{ ruleId: string; rows: Array<{ id: string; problem: string }> }> }>("action-lists.json").lists;
  const row = lists.find((l) => l.ruleId === "dq.open-opps-missing-amount")!.rows.find((r) => r.id === junk.Id);
  assert.equal(row?.problem, "Amount is too large to be a real figure");
  const { input, pseudonyms } = loadRun(res.dir);
  const named = read<Record<string, Record<string, number>>>("named-values.json");
  const checked = checkedDigest({ input, pseudonyms, inventory: null, madeAt: "2026-11-24T09:00:00.000Z", named });
  assert.equal(checked.unmatched, 0);
  const shadow = checked.strictShadow;
  assert.ok(shadow?.ok);
  assert.deepEqual(shadow.shadow.figures.filter((f) => f.figure === "1"), []);
});

test("a deal wound back to a history entry whose Amount was too large has no amount, and is marked", async () => {
  // A won deal changed since the run's date: its last entry by then held 3e15, so the wind-back takes that
  // entry's Amount, read as none, and its marker; the deal's own Amount read now is a real one.
  const pipeline = structuredClone(org.pipeline) as typeof org.pipeline;
  const T = Date.parse(org.AS_OF);
  const rowsOf = (id: string) => pipeline.history.filter((h) => h.OpportunityId === id && Date.parse(h.CreatedDate) <= T).sort((a, b) => a.CreatedDate.localeCompare(b.CreatedDate));
  const deal = pipeline.opportunities.find((o) => o.IsWon && o.Id !== junk.Id && typeof o.Amount === "number" && rowsOf(o.Id).length > 0)!;
  const last = rowsOf(deal.Id).at(-1)!;
  last.Amount = 3e15;
  pipeline.history.push({ ...last, Id: org.sfId("008", 950_001), Amount: deal.Amount, CreatedDate: new Date(T + 6 * 3_600_000).toISOString().replace("Z", "+0000") });
  const wound = await runHealthCheck({ provider: syntheticProvider, calibration: loadCalibration(), modules: SALES_CLOUD_MODULES, outDir: tempDir(), now: new Date(org.AS_OF), transport: new Simulator({ records: { ...SYNTHETIC_RECORDS, pipeline } }), connectedUser: org.CONNECTED_USER, log: () => {} });
  const extract = loadExtracts(wound.dir).get("opportunities") as OpportunityExtract;
  assert.ok((extract.sinceTheRun?.woundBack ?? 0) > 0, "the deal was wound back");
  const read = extract.opportunities.status === "ok" ? extract.opportunities.data.find((o) => o.Id === deal.Id) : undefined;
  assert.equal(read?.Amount, null);
  assert.equal(read?.AmountTooLarge, true);
  assert.ok((extract.amountsTooLarge ?? 0) >= 1);
});
