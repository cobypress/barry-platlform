import { test, describe, before } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { withPipeline } from "../../testing/steady-pipeline.ts";
import { loadCalibration } from "../../testing/replay.ts";
import { scoreDomains } from "../scoring.ts";
import { benchmarkFigures } from "../../benchmark/export.ts";
import { buildReport, type ReportInput } from "../../narrative/sections.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import { chapterSlide } from "../../render/chapter.ts";
import { fullReportHtml } from "../../render/full-report.ts";
import { renderContext } from "../../render/html.ts";
import { renderRawNotes } from "../../notes/raw-notes.ts";
import { ruleChangeOf } from "../../digest/build.ts";
import type { Finding } from "../../schemas/index.ts";

// Stuck-in-stage version 4 in the counts (DECISIONS.md 779; the check since 781): never counted as a check or a pass,
// carrying neither old-line verdict in the digest; and, with no feature switches, every area's score goes into the
// benchmark under the rule-set version (781).

const RULE = "cur.stuck-in-stage";
let extracts: Map<string, unknown>;
let dir: string;
before(async () => {
  const r = await runFromRecording();
  dir = r.dir;
  extracts = loadExtracts(r.dir);
});

describe("version 4 in the counts (decision 779)", () => {
  const built = (older: boolean) => {
    const out = analyseExtracts(extracts);
    // As an engine before 781 stored it: version 2, scored, an issue on the synthetic org.
    const findings = older ? out.findings.map((f): Finding => (f.ruleId === RULE ? { ...f, ruleVersion: 2, status: "issue", severity: "high" } : f)) : out.findings;
    const run = JSON.parse(readFileSync(join(dir, "run.json"), "utf8"));
    const input: ReportInput = { run, calibration: loadCalibration(), findings, metrics: out.metrics, manualSteps: out.manualSteps, scores: scoreDomains(run.modules, findings) };
    return { report: buildReport(input), out: { ...out, findings }, run };
  };

  test("the chapter's checks and passes, the overview's passes and the raw notes' passes leave it out", () => {
    const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
    const [older, now] = [built(true), built(false)];
    const tiles = (b: ReturnType<typeof built>) => {
      const slide = chapterSlide(renderContext(pseudonyms, "GBP", false), b.report, "current_pipeline");
      return Object.fromEntries([...slide.matchAll(/<b>(\d+)<\/b><span>(Checks?|Passed|Issues?)<\/span>/g)].map((m) => [m[2]!.replace(/s$/, ""), Number(m[1])]));
    };
    const [a, b] = [tiles(older), tiles(now)];
    assert.equal(b.Check, a.Check! - 1, "one check fewer: version 4 is shown, not counted");
    assert.equal(b.Passed, a.Passed, "and never a pass");
    assert.equal(b.Issue, a.Issue! - 1);
    const passedTile = (x: ReturnType<typeof built>) => Number(/<b>(\d+)<\/b><span>Passed<\/span><\/div><\/div>/.exec(fullReportHtml(x.report, pseudonyms))![1]);
    assert.equal(passedTile(now), passedTile(older));
    const rawCount = (x: ReturnType<typeof built>) => Number(/(\d+) checks passed/.exec(renderRawNotes({ run: x.run, calibration: loadCalibration(), findings: x.out.findings, metrics: x.out.metrics, manualSteps: x.out.manualSteps, pseudonyms }))![1]);
    assert.equal(rawCount(now), rawCount(older));
  });

  test("the digest gives a version 4 pass neither issueUnder nor passedUnder", () => {
    const v4 = built(false).out.findings.find((f) => f.ruleId === RULE)!;
    assert.equal(v4.ruleVersion, 4);
    assert.deepEqual(ruleChangeOf(v4, { ownCalls: 0, carried: {} }), { ruleVersion: 4 });
    const v3pass = { ...v4, ruleVersion: 3, facts: { ...v4.facts, wonLineRate: 0 } } as Finding;
    assert.ok("issueUnder" in ruleChangeOf(v3pass, { ownCalls: 0, carried: {} }), "a stored version 3 pass still carries it");
  });
});

describe("the benchmark (decision 781)", () => {
  test("every area's score goes in: no feature switch can make a run score an area another way", () => {
    const out = analyseExtracts(extracts);
    const domains = [...new Set(out.findings.map((f) => f.domain))];
    const scores = scoreDomains(domains, out.findings);
    const { figures } = benchmarkFigures({ metrics: out.metrics, findings: out.findings, scores });
    for (const s of scores.filter((x) => x.status === "measured")) assert.ok(figures.some((f) => f.metricKey === `score.${s.domain}`), s.domain);
  });
});

describe("stuck-in-stage with no open deal to compare (decision 779)", () => {
  test("says so in plain words", () => {
    const opps = extracts.get("opportunities") as { opportunities: { data: Array<{ Id: string; IsClosed: boolean }> }; history: { data: Array<{ OpportunityId: string }> } };
    const open = new Set(opps.opportunities.data.filter((o) => !o.IsClosed).map((o) => o.Id));
    const noEntries = withPipeline(extracts, { opportunities: opps.opportunities.data, history: opps.history.data.filter((h) => !open.has(h.OpportunityId)) });
    const f = analyseExtracts(noEntries).findings.find((x) => x.ruleId === RULE)!;
    assert.equal(f.status, "passed");
    assert.equal(f.summary, "There are no open deals we can compare with won deals in their stage.");
  });
});
