import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { ALL_MODULES } from "../../domains/index.ts";
import { LINT_GROUPS, LINT_RULE_IDS } from "../../domains/technical-health/lint.ts";
import { codeLintExtractor, type CodeLintData } from "../../extract/code-lint.ts";
import { bound, notRun, rulesSeen, tallyOf, type LintFinding, type ToolRun } from "../../extract/lint/findings.ts";
import { PMD_RULES, PMD_VERSION } from "../../extract/lint/pmd.ts";
import { NO_JAVASCRIPT } from "../../extract/lint/eslint.ts";
import { micrositeMisses, micrositePages } from "../../microsite/pages.ts";
import { buildReport, currentBody, type BuiltReport, type ReportInput } from "../../narrative/sections.ts";
import { scorecard, verdictOf } from "../../narrative/select.ts";
import { Pseudonymiser, type PseudonymEntry } from "../../privacy/pseudonymiser.ts";
import type { Finding } from "../../schemas/index.ts";
import { analyseExtracts, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadAnswers, loadCalibration } from "../../testing/replay.ts";
import { checkSections } from "../../worker/release.ts";
import { scopeDataset, SOURCE } from "../index.ts";

// DECISIONS.md 864: the verdict counts issues without the code checker's six groups (673), and an org whose code
// has lint issues printed a count the number check didn't know, so every automatic check of it was held
// (`section_failed`). Here the six groups are issues, raised as PMD's priority 1 raises them, and the scored
// counts are chosen so that each is a number nothing else in the summary's sources holds: only the verdict's
// own registration can trace it.

const { run, dir } = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES });
const pseudonyms = new Pseudonymiser(JSON.parse(readFileSync(join(dir, "pseudonym-map.json"), "utf8")) as PseudonymEntry[]);
const extracts = loadExtracts(dir);

const CLASSES = ["ZephyrBillingPlanted", "QuokkaExportPlanted", "MarlinQueuePlanted", "OcelotSyncPlanted"];
/** A PMD run as runPmd gives it: each group's first rule, at priority 1, in four classes, so each group is raised. */
function pmd(): ToolRun {
  const all: LintFinding[] = LINT_GROUPS.flatMap((g) => CLASSES.map((component) => ({ tool: "pmd", toolVersion: PMD_VERSION, rule: g.rules[0]!, category: null, severity: 1, kind: "class" as const, component, line: 3, column: 1 })));
  const kept = bound(all);
  const read = { classes: 40, triggers: 4, lines: 5_000 };
  return { status: "ran", tool: "pmd", toolVersion: PMD_VERSION, checked: read.classes + read.triggers, skipped: { tooLarge: 0, unparsable: 0, unreadable: 0, failed: 0, timeLimit: 0 }, found: kept.found, stored: kept.stored, components: kept.components, findings: kept.findings, rules: rulesSeen(kept.findings, PMD_RULES), tally: tallyOf(all), read, outsideRules: 0, malformed: 0, limits: [] };
}
const lint: CodeLintData = { pmd: pmd(), eslint: notRun("eslint", NO_JAVASCRIPT) };

// Scored issues moved into technical health and made high, so that area's scored high count is one no other
// summary figure holds; the first is made critical, so the verdict prints both severities.
const AREA = "technical_health";
const MOVED = 14;

function planted(): ReportInput {
  const out = analyseExtracts(new Map([...extracts, [codeLintExtractor.id, lint]]), { modules: ALL_MODULES, answers: loadAnswers() });
  const movable = out.findings.filter((f) => f.status === "issue" && f.domain !== AREA && !LINT_RULE_IDS.includes(f.ruleId) && (f.severity === "high" || f.severity === "critical"));
  const moved = new Map(movable.slice(0, MOVED).map((f, i) => [f.id, { domain: AREA, severity: i === 0 ? ("critical" as const) : ("high" as const) }]));
  const findings: Finding[] = out.findings.map((f) => (moved.has(f.id) ? { ...f, ...moved.get(f.id)! } : f));
  return { run, calibration: loadCalibration(), findings, metrics: out.metrics, manualSteps: out.manualSteps };
}

const SUMMARY_SCOPE = [SOURCE.run, SOURCE.summary, SOURCE.structure];
/** How many figures of the summary's sources hold this value, of any kind. */
const held = (report: BuiltReport, value: number): number => scopeDataset(report.dataset, SUMMARY_SCOPE).figures.filter((f) => f.value === value).length;

/** Every section of every output whose current text fails the number check, as written. */
const failing = (report: BuiltReport): string[] =>
  Object.values(report.outputs).flatMap((o) => o.sections.filter((s) => !o.versions.find((v) => v.id === s.currentVersionId)!.numberCheck.passed).map((s) => s.id));

describe("the verdict's own counts (decision 864)", () => {
  const report = buildReport(planted());
  const team = report.teamFindings;
  const issues = team.filter((f) => f.status === "issue");
  const verdict = verdictOf(team);
  const area = scorecard(team, []).find((r) => r.domain === AREA)!;

  test("the plant: the six groups are issues, some raised to high, and the verdict leaves them out", () => {
    const six = issues.filter((f) => LINT_RULE_IDS.includes(f.ruleId));
    assert.equal(six.length, 6);
    assert.ok(six.filter((f) => f.severity === "high").length >= 2, "raised to high, as the run that was held had");
    assert.equal(verdict.issues, issues.length - 6);
    assert.ok(verdict.critical > 0 && verdict.high > 0);
    assert.notEqual(verdict.high, issues.filter((f) => f.severity === "high").length);
    assert.notEqual(area.high, issues.filter((f) => f.domain === AREA && (f.severity === "high" || f.severity === "critical")).length);
    assert.equal(area.high, MOVED);
  });

  test("the scored count, the scored high count and the area's scored high count are each held once in the summary's sources: by the verdict's registration alone", () => {
    for (const [name, value] of [["issues", verdict.issues], ["high", verdict.high], [`${AREA} high`, area.high]] as const) {
      assert.equal(held(report, value), 1, `${name} (${value}) is held ${held(report, value)} times`);
    }
  });

  test("the verdict and the overview print the scored counts", () => {
    const counts = `${verdict.critical} critical and ${verdict.high} high`;
    assert.match(currentBody(report.outputs.executive_summary, "verdict"), new RegExp(`found ${verdict.issues} issues: ${counts}\\.`));
    assert.match(currentBody(report.outputs.full_health_check, "overview"), new RegExp(`We found ${verdict.issues} issues: ${counts}\\.`));
  });

  test("every engine-built section of all three outputs passes the number check, as written and as the page prints it", () => {
    assert.deepEqual(failing(report), []);
    assert.deepEqual(checkSections(buildReport(planted()), pseudonyms), { fellBack: 0, failed: 0 });
  });

  test("the microsite's pages trace every figure, the scorecard's high count among them", () => {
    assert.deepEqual(micrositeMisses(micrositePages(report, pseudonyms), report, pseudonyms), []);
  });
});
