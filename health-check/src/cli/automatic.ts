import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { automaticCalibration } from "../connect/auto-calibration.ts";
import { readOrgCurrency } from "../connect/org-currency.ts";
import { readOrgStages, type OrgStage } from "../connect/org-stages.ts";
import { ACCOUNT_ENGAGEMENT_MODULE, ALL_MODULES, CPQ_MODULE, modulesForRun, SALES_CLOUD_MODULES, SERVICE_MODULE } from "../domains/index.ts";
import type { DomainModule } from "../domains/types.ts";
import type { CodeLintTools } from "../extract/code-lint.ts";
import { USER_LOOKUP } from "../extract/record-types.ts";
import { runHealthCheck, type RunOptions } from "../engine/run.ts";
import { ApiBudget } from "../salesforce/budget.ts";
import { SalesforceClient } from "../salesforce/client.ts";
import type { ConnectionProvider } from "../salesforce/connection.ts";
import type { Transport } from "../salesforce/transport.ts";
import { RunScope, type Calibration, type Finding } from "../schemas/index.ts";
import { HOLD_CAUSE_WORDS } from "../worker/connect-job.ts";
import { inventoryOf } from "../worker/inventory.ts";
import { decideRelease, type FlagCounts, type HoldReason, unmatchedFigures } from "../worker/release.ts";
import { checkedDigests, lossLooksLikeOutage, sectionsAfterEngine } from "../worker/run-job.ts";
import type { StrictShadowAtRun } from "../worker/strict-at-run.ts";
import { runOverall } from "../worker/types.ts";
import { strictTraceLine } from "../digest/strict.ts";

// `hc run --org <alias> --automatic` (DECISIONS.md 873): a check run the way an
// automatic one runs, on this machine, to say whether code would release it.
// The calibration from the org's stages and currency, read as the connect job
// reads them and built by the same function; the engine as the worker runs an
// automatic health check; then the worker's own steps after the engine, called
// here, never copied: sections in our own wording (no Claude), their check, the
// digest, the strict trace and the decision. Nothing is written but the run
// folder: no store, no queue, no Drive, nothing sealed, no portal wording.
//
// Not the worker: there is no earlier released run to compare a score with, so
// score_moved is never checked, and the store's previous losses aren't read, so
// a reads_lost hold doesn't say whether they repeat.

export const AUTOMATIC_RESULT_FILE = "automatic-result.json";
/** The checked digest, masks in it, as the portal would serve it: tokens, never names. For a person to read what a customer would. */
export const AUTOMATIC_DIGEST_FILE = "automatic-digest.json";

export type AutomaticOptions = {
  provider: ConnectionProvider;
  /** Who connected as the `sf` login knows them: its username. The id is looked up from it (DECISIONS.md 875). */
  connectedUser: { username?: string };
  /** As the worker resolves a run's modules (modulesForRun); the engine takes out what the scope doesn't read. */
  modules: DomainModule[];
  /** Complete unless said: essentials is the set-up review, as the console's runs can be. */
  scope?: RunScope;
  outDir: string;
  codeLint: CodeLintTools;
  stopAtShare?: number;
  apiVersion?: string;
  /** Tests only: the org's answers, the clock and the run's id. */
  transport?: Transport;
  now?: () => Date;
  runId?: string;
  log: (line: string) => void;
};

export type SectionResult = { output: string; key: string; status: string; unmatched?: { stored: string[]; printed: Array<{ raw: string; reason: string }> } };

export type AutomaticResult =
  | { kind: "calibration_held"; heldReason: string; cause: string; reason: string; counts: { stages: number; won: number }; calls: number }
  | { kind: "stopped_budget"; runId: string; dir: string; reason: string; calls: number }
  | {
      kind: "decided";
      runId: string;
      dir: string;
      decision: "release" | "hold";
      /** The hold's reason and counts, and every other check that failed. */
      held: { reason: HoldReason; counts: FlagCounts; also: Array<{ kind: HoldReason; counts: FlagCounts }> } | null;
      sections: SectionResult[];
      digest: { made: boolean; masks: number; unmatched: number; unmarked: number; held: string | null; readinessWithheld: number; strict: number; strictFailed: number };
      strictShadow: StrictShadowAtRun | null;
      /** Why a trace that was worked out has no record (909 review): the record's reason, never the trace's. */
      strictShadowNotKept?: string;
      score: { score: number; grade: string } | null;
      /** Findings by status, as decideRelease reads them; the path insights apart (DECISIONS.md 703). */
      findings: Record<string, number>;
      insights: Record<string, number>;
      notMeasurable: Array<{ ruleId: string; reasons: string[] }>;
      calibration: Calibration;
      /** Whether the engine was told who connected: false when the user couldn't be looked up, so connected-app use is unavailable. Never the id. */
      connectedUserTold: boolean;
      calls: { calibration: number; run: number };
    };

/**
 * The modules a run with these areas has, as the worker resolves the console's
 * module ids for it (modulesForRun): the Sales Cloud areas, and Service Cloud,
 * CPQ and Account Engagement where asked.
 */
export function automaticModules(areas: { service?: boolean; cpq?: boolean; pardot?: boolean }): DomainModule[] {
  const ids = [...SALES_CLOUD_MODULES.map((m) => m.id), ...(areas.service ? [SERVICE_MODULE] : []), ...(areas.cpq ? [CPQ_MODULE] : []), ...(areas.pardot ? [ACCOUNT_ENGAGEMENT_MODULE] : [])];
  return modulesForRun(ids, ALL_MODULES);
}

/** A budget share the worker's environment would take (src/worker/env.ts): more than 0 and at most 1. */
export const BUDGET_SHARE_REFUSED = "The budget share must be more than 0 and at most 1, as the worker's HC_API_BUDGET_SHARE must.";
export const budgetShareOk = (share: number): boolean => share > 0 && share <= 1;

/** The scope as given, or null for one we don't have. */
export const scopeOf = (given: string | undefined): RunScope | null => {
  const parsed = RunScope.safeParse(given ?? "complete");
  return parsed.success ? parsed.data : null;
};

/**
 * Runs it. Throws only as `hc run` does (a connection that can't be opened, an
 * engine error); every outcome a customer's check could have is a result.
 */
export async function runAutomatic(o: AutomaticOptions): Promise<AutomaticResult> {
  const now = o.now ?? (() => new Date());
  const log = o.log;
  // The connect job's reads, through a client of its own as the connect job opens one (connect-job.ts).
  const budget = new ApiBudget({ stopAtShare: 0.5 });
  const client = await SalesforceClient.connect(o.provider, { budget, transport: o.transport, apiVersion: o.apiVersion, sleep: o.transport ? async () => {} : undefined });
  let stages: OrgStage[] | null = null;
  await readOrgStages(
    client,
    async (read) => {
      stages = read;
      return true;
    },
    { log, now: () => now().toISOString() },
  );
  const currency = await readOrgCurrency(client, { log });
  // No customer answers on the command line: no currency named in the portal, no closed stages answered.
  const built = automaticCalibration(stages, { orgId: client.orgId, at: now().toISOString(), currency });
  if (!built.ok) return { kind: "calibration_held", heldReason: built.heldReason, cause: HOLD_CAUSE_WORDS[built.cause], reason: built.reason, counts: built.counts, calls: budget.callsMade };
  const calibration = built.calibration;
  const connectedUser = await connectedUserOf(client, o.connectedUser.username, log);

  // As the worker runs an automatic health check (run-job.ts): its review mode, the inventory and code lint, one delivery that is the last.
  const result = await runHealthCheck({
    provider: o.provider,
    calibration,
    modules: o.modules,
    outDir: o.outDir,
    now: now(),
    ...(o.runId ? { runId: o.runId } : {}),
    answers: [],
    product: "barometer",
    scope: o.scope ?? "complete",
    reviewMode: "automatic",
    codeLint: o.codeLint,
    connectedUser,
    inventory: true,
    lastDelivery: true,
    stopAtShare: o.stopAtShare,
    transport: o.transport,
    apiVersion: o.apiVersion,
    log,
  });
  const { run, dir } = result;
  if (run.status === "stopped_budget") return { kind: "stopped_budget", runId: run.id, dir, reason: run.budget.stoppedReason ?? "Stopped at the API budget", calls: budget.callsMade + run.budget.callsMade };
  const output = result.output!;

  // The worker's steps after the engine, by the same functions.
  const { reportInput, pseudonyms, report, outputs } = await sectionsAfterEngine({ runId: run.id, dir, product: "barometer", automatic: true, awaiting: run.status === "awaiting_manual", narrative: undefined, apexSummaries: false, now, log });
  const inventory = inventoryOf(dir, log, { runId: run.id, madeAt: run.asOf, scope: run.scope });
  const { checkedOne, shadowRecord, shadowNotKept } = checkedDigests({ runId: run.id, dir, reportInput, pseudonyms, inventory, automatic: true, gatedPulse: false, wording: false, now, log });
  const checked = checkedOne!;
  const sections = outputs.flatMap((x) => x.sections);
  const lost = (run.readsRefused ?? []).filter((r) => r.lost === true);
  const overall = runOverall(report.overall);
  const decision = decideRelease({ runId: run.id, sections, checked, findings: output.findings, overall, previousScore: null, readsLost: lossLooksLikeOutage(lost) ? { lost: lost.length } : null, now: now().toISOString() });

  const byStatus = (list: Finding[]): Record<string, number> => {
    const counts: Record<string, number> = {};
    for (const f of list) counts[f.status] = (counts[f.status] ?? 0) + 1;
    return counts;
  };
  const decided: AutomaticResult = {
    kind: "decided",
    runId: run.id,
    dir,
    decision: decision.kind,
    held: decision.kind === "hold" ? { reason: decision.reason, counts: decision.counts, also: decision.also } : null,
    sections: sections.map((s) => ({ output: s.output, key: s.key, status: s.status, ...(s.status === "checked" ? {} : { unmatched: unmatchedOf(unmatchedFigures(report, s, pseudonyms)) }) })),
    digest: { made: checked.digest !== null, masks: checked.masks, unmatched: checked.unmatched, unmarked: checked.unmarked, held: checked.held, readinessWithheld: checked.readinessWithheld, strict: checked.strict, strictFailed: checked.strictFailed },
    strictShadow: shadowRecord,
    ...(shadowNotKept ? { strictShadowNotKept: shadowNotKept } : {}),
    score: overall,
    findings: byStatus(output.findings),
    insights: byStatus(output.insights),
    notMeasurable: notMeasurableRules(output.findings, (t) => pseudonyms.scrub(t)),
    calibration,
    connectedUserTold: connectedUser.id !== undefined,
    calls: { calibration: budget.callsMade, run: run.budget.callsMade },
  };
  if (checked.digest) writeFileSync(join(dir, AUTOMATIC_DIGEST_FILE), `${JSON.stringify(checked.digest, null, 2)}\n`, { mode: 0o600 });
  writeFileSync(join(dir, AUTOMATIC_RESULT_FILE), `${JSON.stringify(decided, null, 2)}\n`, { mode: 0o600 });
  return decided;
}

/**
 * Who connected, as the worker tells the engine: by id (DECISIONS.md 875). The
 * `sf` login holds no id, so it is looked up once with the record-type step's
 * own query, through the same client and allowlist entry. No row, or a read
 * that fails: said in one line, never with the user's id or username or
 * Salesforce's text, and the run goes on with the username alone, as before.
 */
export async function connectedUserOf(client: SalesforceClient, username: string | undefined, log: (line: string) => void): Promise<{ id?: string; username?: string }> {
  const carryOn = (why: string): { username?: string } => {
    log(`The connected user ${why}, so the run goes on ${username ? "with their username alone" : "without them"} and isn't told who connected: connected-app use will be unavailable.`);
    return username ? { username } : {};
  };
  if (!username) return carryOn("has no username in the sf login");
  let rows: Array<{ Id?: unknown }>;
  try {
    rows = (await client.query<{ Id?: unknown }>(USER_LOOKUP(username))).records;
  } catch (err) {
    return carryOn(`couldn't be looked up by their username (${err instanceof Error ? err.name : "error"})`);
  }
  const id = rows.length === 1 && typeof rows[0]!.Id === "string" ? rows[0]!.Id : null;
  if (!id) return carryOn(rows.length === 0 ? "wasn't found by their username" : "couldn't be told apart by their username");
  // As the worker's is: the id alone.
  return { id };
}

const unmatchedOf = (u: ReturnType<typeof unmatchedFigures>): SectionResult["unmatched"] => (u.version ? { stored: u.stored, printed: u.printed } : { stored: ["(the section's current text isn't one the run holds)"], printed: [] });

/** Each rule with a finding that came back not measurable, and its reasons, our own words, scrubbed of any name. */
export function notMeasurableRules(findings: Finding[], scrub: (text: string) => string): Array<{ ruleId: string; reasons: string[] }> {
  const by = new Map<string, Set<string>>();
  for (const f of findings) {
    if (f.status !== "not_measurable") continue;
    const reasons = by.get(f.ruleId) ?? new Set<string>();
    reasons.add(scrub(f.notMeasurableReason ?? "(no reason given)"));
    by.set(f.ruleId, reasons);
  }
  return [...by].sort(([a], [b]) => a.localeCompare(b)).map(([ruleId, reasons]) => ({ ruleId, reasons: [...reasons] }));
}

/** The result as the command prints it. Tokens stay tokens: nothing here is put back to a name. */
export function automaticLines(r: AutomaticResult): string[] {
  if (r.kind === "calibration_held") return [`Held: ${r.heldReason}. ${r.reason}`, `  (${r.cause}; ${r.counts.stages} stages read, ${r.counts.won} won.) The check was not run.`];
  if (r.kind === "stopped_budget") return [`Stopped at the API budget: ${r.reason}`, `An automatic run is never carried on by itself. Written to ${r.dir}`];
  const lines: string[] = [];
  lines.push(r.decision === "release" ? `Run ${r.runId}: released. Every check passed.` : `Run ${r.runId}: held, ${r.held!.reason} ${JSON.stringify(r.held!.counts)}.`);
  for (const a of r.held?.also ?? []) lines.push(`  Also failed: ${a.kind} ${JSON.stringify(a.counts)}.`);
  lines.push(`Score: ${r.score ? `${r.score.score} (${r.score.grade})` : "not measured"}.`);
  const counted = (c: Record<string, number>): string => Object.entries(c).map(([k, n]) => `${n} ${k}`).join(", ") || "none";
  lines.push(`Findings: ${counted(r.findings)}. Path insights: ${counted(r.insights)}.`);
  const failed = r.sections.filter((s) => s.status !== "checked");
  lines.push(`Sections: ${r.sections.length - failed.length} of ${r.sections.length} passed their check.`);
  for (const s of failed) {
    lines.push(`  ${s.output}:${s.key} is ${s.status}.`);
    for (const raw of s.unmatched?.stored ?? []) lines.push(`    unmatched as stored: ${raw}`);
    for (const u of s.unmatched?.printed ?? []) lines.push(`    unmatched as printed: ${u.raw} (${u.reason})`);
  }
  const d = r.digest;
  lines.push(`Digest: ${d.made ? `made; ${d.masks} masked, ${d.unmatched} unmatched, ${d.unmarked} unmarked, ${d.readinessWithheld} AI readiness texts withheld${d.held ? `; held: ${d.held}` : ""}` : "none could be made"}.`);
  // The strict trace (DECISIONS.md 909): what it couldn't trace, by kind, and whether it held the check.
  const s = r.strictShadow;
  if (!s && r.strictShadowNotKept) lines.push(`Strict trace: its record couldn't be kept (${r.strictShadowNotKept}); the check was decided as above.`);
  else if (!s) lines.push("Strict trace: none.");
  else if ("failed" in s) lines.push(`Strict trace: couldn't be worked out (${s.failed}); held: yes.`);
  else lines.push(strictTraceLine(s, Object.entries(s.byKind).map(([k, v]) => `${k} ${v!.untraced} of ${v!.checked}`)));
  lines.push(`Not measurable: ${r.notMeasurable.length} rules.`);
  for (const n of r.notMeasurable) lines.push(`  ${n.ruleId}: ${n.reasons.join(" | ")}`);
  if (!r.connectedUserTold) lines.push("The run wasn't told who connected, so connected-app use is unavailable.");
  lines.push(`API calls: ${r.calls.calibration} for the calibration and the connected user, ${r.calls.run} for the run.`);
  lines.push(`Written to ${join(r.dir, AUTOMATIC_RESULT_FILE)}${r.digest.made ? `, the digest to ${AUTOMATIC_DIGEST_FILE}` : ""}`);
  return lines;
}
