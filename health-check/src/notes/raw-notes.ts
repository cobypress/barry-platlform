import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { factsText, type FactsSummary } from "../facts/summary.ts";
import { calibrationConfirmation, type Calibration, type Evidence, type Finding, type ManualStep, type Metric, type Run, type Score } from "../schemas/index.ts";
import { domainLabel } from "../narrative/select.ts";
import { passedOnMerit } from "../domains/scoring.ts";
import { byKind, hasKinds, kindCounts } from "../narrative/unmeasured.ts";
import { automationOf, INVENTORY_COLUMNS, inventoryRows, OBJECT_INVENTORY } from "../domains/configuration/inventory.ts";
import { RETRIEVED_STANDARD_OBJECTS } from "../extract/automation.ts";

// The Markdown forerunner of the Word raw notes. It stays in the run's folder and
// is never uploaded: the Word raw notes are what go to the customer's folder
// (DECISIONS.md 425). Tokens become names here, as they do in the Word version.

const SEVERITY_ORDER = ["critical", "high", "medium", "low", "info"];

function evidenceLine(e: Evidence): string {
  const source =
    e.kind === "soql"
      ? `${e.api === "tooling" ? "Tooling query" : "Query"}: \`${e.query}\``
      : e.kind === "manual"
        ? `Manual step ${e.manualStepId} (${e.status}${e.answeredBy ? `, by ${e.answeredBy} on ${e.answeredAt?.slice(0, 10)}` : ""})`
        : e.kind === "metadata"
          ? `Metadata: \`${e.path}\``
          : e.kind === "rest"
            ? `API: \`${e.path}\``
            : `Engine: ${e.path}`;
  const parts = [
    e.count === null ? "count: not available" : `count: ${e.count}`,
    e.dateRange ? `period: ${e.dateRange.from} to ${e.dateRange.to}` : "period: not date bound",
    e.exclusions.length ? `excludes: ${e.exclusions.join("; ")}` : "excludes: nothing",
    ...(e.note ? [e.note] : []),
  ];
  return `- ${source}\n  - ${parts.join(" | ")}`;
}

function valueLine(f: Finding): string {
  if (f.value.kind === "not_sized") return `Not sized. ${f.value.reason}`;
  return `${f.value.amount} ${f.value.unit} ${f.value.period} (${f.value.kind}). Assumptions: ${f.value.assumptions.join("; ")}.`;
}

function findingBlock(f: Finding): string {
  const lines = [`### ${f.title}`, "", `\`${f.ruleId}\` version ${f.ruleVersion} | Finding ${f.id}`, ""];
  if (f.status === "issue") {
    lines.push(`**Severity:** ${f.severity} | **Confidence:** ${f.confidence} | **Effort:** ${f.effort.size} | **Owner:** ${f.owner}`, "");
  }
  lines.push(f.summary, "");
  if (f.recommendation) lines.push(`**Recommendation (${f.recommendationType}):** ${f.recommendation}`, "");
  if (f.status === "issue") lines.push(`**Value:** ${valueLine(f)}`, "");
  if (f.dependencies.length) lines.push(`**Dependencies:** ${f.dependencies.join("; ")}`, "");
  if (f.subjects.length) lines.push(`**Applies to:** ${f.subjects.map((s) => s.label).join(", ")}`, "");
  if (f.segmentsChecked.length) lines.push(`**Segments checked:** ${f.segmentsChecked.map((s) => `${s.dimension} (${s.segments})`).join(", ")}`, "");
  if (f.segmentExemptReason) lines.push(`**Not segmented because:** ${f.segmentExemptReason}`, "");
  lines.push("**Evidence:**", ...f.evidence.map(evidenceLine), "");
  if (f.guards.length) {
    lines.push("**Guards:**", "", "| Subject | Guard | Result | Detail |", "| --- | --- | --- | --- |");
    for (const g of f.guards) lines.push(`| ${g.subject} | ${g.guardId} | ${g.status} | ${g.detail.replace(/\|/g, "/")} |`);
    lines.push("");
  }
  return lines.join("\n");
}

/** Every object, where the full report shows only the busiest. */
function inventoryTable(m: Metric): string[] {
  const rows = inventoryRows(m);
  if (rows.length === 0) return [];
  return [
    `| Object | ${INVENTORY_COLUMNS.map((c) => c.heading).join(" | ")} |`,
    `| --- | ${INVENTORY_COLUMNS.map(() => "---").join(" | ")} |`,
    ...rows.map((row) => `| ${row.object} | ${INVENTORY_COLUMNS.map((c) => row.counts[c.key] ?? `Not read (${row.reasons[c.key] ?? "unknown"})`).join(" | ")} |`),
    "",
  ];
}

/** One line for the summary: where the complexity is, in a sentence. */
export function inventoryLine(m: Metric | undefined): string | null {
  if (!m) return null;
  if (m.status === "not_measurable") return `Object inventory: not measurable. ${m.reason}`;
  const [busiest] = inventoryRows(m);
  const top = busiest && automationOf(busiest) > 0 ? ` The busiest is ${busiest.object}, with ${automationOf(busiest)} rules, flows and triggers.` : "";
  return `Object inventory: ${m.value} objects counted, carrying ${m.stats.automation} rules, flows and triggers, of which ${m.stats.undocumented} have no description.${top}`;
}

const listed = (items: readonly string[]): string => (items.length <= 1 ? (items[0] ?? "") : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);

/**
 * When the wider retrieve failed and only the four standard objects were read
 * (DECISIONS.md 425): which objects' rules weren't read, and Salesforce's reason.
 * Null when there was no fallback, so those notes print as they always have.
 * This markdown stays in the run folder; the Word version goes to the customer
 * and uses retrieveFallbackForCustomer, which leaves the reason out.
 */
export function retrieveFallbackLine(run: Pick<Run, "retrieveFallback">): string | null {
  const fallback = run.retrieveFallback;
  if (!fallback) return null;
  return `Validation rules on ${listed(fallback.named)} weren't read: the wider retrieve failed (${fallback.reason}), so the engine read the four standard objects it always names, ${listed(RETRIEVED_STANDARD_OBJECTS)}.`;
}

/**
 * The same fact for the Word raw notes, which go to the customer's folder: what
 * wasn't covered, without Salesforce's error text, which is unreviewed and of no
 * use to them (DECISIONS.md 425). Null when there was no fallback.
 */
export function retrieveFallbackForCustomer(run: Pick<Run, "retrieveFallback">): string | null {
  const fallback = run.retrieveFallback;
  if (!fallback) return null;
  return `We didn't read the validation rules on ${listed(fallback.named)}: Salesforce refused the wider read, so the validation rules we checked are those on your custom objects and ${listed(RETRIEVED_STANDARD_OBJECTS)}.`;
}

function metricBlock(m: Metric): string {
  if (m.status === "not_measurable") {
    return [`### ${m.label}`, "", `**Not measurable.** ${m.reason}`, "", `*Definition:* ${m.definition}`, ""].join("\n");
  }
  const unit = m.unit === "percent" ? "%" : m.unit === "days" ? " days" : m.unit === "hours" ? (m.value === 1 ? " hour" : " hours") : "";
  // A measure doesn't say what its sample counts, so only the inventory names it (DECISIONS.md 449).
  const sample = m.id === OBJECT_INVENTORY ? `${m.n} objects` : `${m.n}`;
  const lines = [`### ${m.label}: ${m.value}${unit}`, "", `*Definition:* ${m.definition}`, "", `**Sample:** ${sample}${m.dateRange ? `, ${m.dateRange.from} to ${m.dateRange.to}` : ""}`, ""];
  if (Object.keys(m.stats).length) lines.push(`**Detail:** ${Object.entries(m.stats).map(([k, v]) => `${k} ${v}`).join(", ")}`, "");
  if (m.exclusions.length) lines.push(`**Excludes:** ${m.exclusions.join("; ")}`, "");
  if (m.assumptions.length) lines.push(`**Assumptions:** ${m.assumptions.join("; ")}`, "");
  if (m.id === OBJECT_INVENTORY) lines.push(...inventoryTable(m));
  else if (m.segments.length) {
    lines.push("| Segment | Key | Sample | Value |", "| --- | --- | --- | --- |");
    for (const s of m.segments) lines.push(`| ${s.dimension} | ${s.key} | ${s.n} | ${s.value ?? s.notMeasurableReason ?? "not measurable"} |`);
    lines.push("");
  }
  if (m.series.length) {
    lines.push("| Month end | Value | Sample |", "| --- | --- | --- |");
    for (const p of m.series) lines.push(`| ${p.date} | ${p.value ?? p.notMeasurableReason} | ${p.n} |`);
    lines.push("");
  }
  return lines.join("\n");
}

function manualBlock(s: ManualStep): string {
  return [
    `### ${s.title} (${s.status})`,
    "",
    `**Why it matters:** ${s.whyItMatters}`,
    "",
    `**Where to go:** ${s.whereToGo}`,
    "",
    `**What to capture:** ${s.whatToCapture}`,
    "",
    `**If skipped:** ${s.ifSkipped}`,
    "",
  ].join("\n");
}

const scoreLine = (s: Score): string => `| ${domainLabel(s.domain)} | ${s.status === "measured" ? s.score : `Not measurable. ${s.reason}`} |`;

export function renderRawNotes(input: { run: Run; calibration: Calibration; findings: Finding[]; metrics: Metric[]; manualSteps: ManualStep[]; pseudonyms: Pseudonymiser; scores?: Score[]; facts?: FactsSummary | null }): string {
  const { run, calibration, findings, metrics, manualSteps, pseudonyms, scores = [], facts = null } = input;
  const issues = findings.filter((f) => f.status === "issue").sort((a, b) => SEVERITY_ORDER.indexOf(a.severity) - SEVERITY_ORDER.indexOf(b.severity) || a.id.localeCompare(b.id));
  const passed = findings.filter((f) => f.status === "passed");
  const notMeasurable = findings.filter((f) => f.status === "not_measurable");
  const stopped = run.status === "stopped_budget";

  const body = [
    "# Black Cloud Barometer: raw notes",
    "",
    `Run ${run.id} | As of ${run.asOf.slice(0, 10)} | Rule set ${run.ruleSetVersion} | API version ${run.apiVersion}`,
    "",
    "These notes are the working record behind the reports: every check we ran, what it found and how to reproduce it.",
    "",
    "## Summary",
    "",
    `- ${issues.length} issues, ${passed.filter(passedOnMerit).length} checks passed, ${notMeasurable.length} not measurable${hasKinds(notMeasurable) ? `: ${kindCounts(notMeasurable)}` : ""}`,
    `- ${manualSteps.filter((s) => s.status === "pending").length} manual steps outstanding`,
    `- ${metrics.filter((m) => m.status === "measured").length} of ${metrics.length} pipeline metrics measured`,
    ...[inventoryLine(metrics.find((m) => m.id === OBJECT_INVENTORY))].flatMap((line) => (line ? [`- ${line}`] : [])),
    `- API calls: ${run.budget.callsMade} used, stopping at ${Math.round(run.budget.stopAtShare * 100)}% of the org's daily limit`,
    ...(stopped ? [`- **This run is incomplete:** ${run.budget.stoppedReason}`] : []),
    "",
    ...(scores.length ? ["## Scorecard", "", "Every check counted is worth the same maximum. A pass earns all of it, and an issue loses more the more severe it is. Checks we couldn't measure don't count either way.", "", "| Domain | Score |", "| --- | --- |", ...scores.map(scoreLine), ""] : []),
    "## Assumptions",
    "",
    `- Analysis window: ${run.analysisWindow.from} to ${run.analysisWindow.to}`,
    `- ${calibrationConfirmation(calibration)}`,
    `- Record types in scope: ${calibration.scope.recordTypes === "all" ? "all" : calibration.scope.recordTypes.join(", ")}`,
    `- Stage meanings: ${calibration.stages.map((s) => `${s.name} (${s.category})`).join(", ")}`,
    `- A user counts as dormant after ${calibration.dormantDays} days without logging in`,
    `- A figure needs at least ${calibration.minSample} deals behind it`,
    ...(facts ? factsText(facts, (ruleId) => findings.find((f) => f.ruleId === ruleId)?.title).map((line) => `- ${line}`) : []),
    "",
    "## Manual steps",
    "",
    ...(manualSteps.length ? manualSteps.map(manualBlock) : ["None raised.", ""]),
    "## Issues",
    "",
    ...(issues.length ? issues.map(findingBlock) : ["None found.", ""]),
    "## Pipeline metrics",
    "",
    ...metrics.map(metricBlock),
    "## Not measurable",
    "",
    "We report these rather than estimate them.",
    "",
    ...[retrieveFallbackLine(run)].flatMap((line) => (line ? [line, ""] : [])),
    // By kind (DECISIONS.md 627), under a bold line, as each finding already has its own heading.
    ...(notMeasurable.length ? (hasKinds(notMeasurable) ? byKind(notMeasurable).flatMap((g) => [`**${g.heading}**`, "", ...g.findings.map(findingBlock)]) : notMeasurable.map(findingBlock)) : ["Nothing.", ""]),
    "## Checks passed",
    "",
    ...(passed.length ? passed.map(findingBlock) : ["None.", ""]),
  ].join("\n");
  return pseudonyms.restore(body);
}
