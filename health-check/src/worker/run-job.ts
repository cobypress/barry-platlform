import { allFindings, allMetrics } from "../engine/evaluate.ts";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { ALL_MODULES, knownModuleIds, modulesForRun } from "../domains/index.ts";
import { MAX_REFUSED, runHealthCheck, type StepTiming } from "../engine/run.ts";
import { applyNarrative, type Rejection } from "../narrative/apply.ts";
import type { NarrativeClient } from "../narrative/client.ts";
import { classifyError, NoApiAccessError, runStoppedWords, SalesforceError } from "../salesforce/client.ts";
import { buildReport, surveyMetricsOf, type BuiltReport, type ReportInput } from "../narrative/sections.ts";
import type { Pseudonymiser } from "../privacy/pseudonymiser.ts";
import { BASELINE_OVERRIDES_FILE, BASELINE_READ_FILE, INTERVIEWS_FILE, keepRuleChanges, keepSurveyMetrics, loadRun, OUTPUT_FILES, SURVEY_FILE, writeBaselineRead, writeRows } from "../render/render-run.ts";
import { BASELINE_ROWS_UNREAD, baselineRefusedSummary } from "../render/render-released.ts";
import { INTERVIEW_VERSION } from "../interviews/questions.ts";
import { OAuthConnectionProvider, ReconnectionNeeded } from "../salesforce/oauth-provider.ts";
import { buildScanResult } from "../scan/result.ts";
import { buildPulseResult, type PulseResult } from "../pulse/result.ts";
import { servedPulseTitle } from "../pulse/served.ts";
import { buildDigest } from "../digest/build.ts";
import type { RunDigest } from "../schemas/digest.ts";
import type { ReportSection, Run } from "../schemas/index.ts";
import { deleteRunFolder } from "../retention/purge.ts";
import type { StoredConnection } from "../salesforce/token-store.ts";
import { safeReason, type Attempt, type JobOutcome, type WorkerDeps } from "./deps.ts";
import { appFor, appNotSetUp, needsReconnection } from "./apps.ts";
import { withJobLock } from "./lock.ts";
import { automaticRefusal } from "./automatic.ts";
import { atRunRow } from "./at-run.ts";
import { recalibrateForRunAgain, type Recalibrated } from "./connect-job.ts";
import { CalibrationUnsettled, nameCurrencyBeforeRun } from "./name-currency.ts";
import { setStagesBeforeRun } from "./stage-answer.ts";
import { checkedDigest, digestDataset, type CheckedDigest } from "../digest/checked.ts";
import { buildNamedWording } from "../digest/named.ts";
import { sealedWording } from "./portal-wording.ts";
import { linesOf, shadowSummary, STRICT_SHADOW_FILE } from "../digest/strict.ts";
import { shadowFailedWord } from "../digest/strict-ids.ts";
import { StrictShadowAtRun } from "./strict-at-run.ts";
import { NAMED_VALUES_FILE, NOT_FIGURES_FILE, type NamedValues, type NotFigures } from "../engine/named.ts";
import { checkSections, decidePulse, decideRelease, lossesOf, SHOWABLE_PULSE_HOLDS, type PulseDecision, sameAsLast, SERVER_FAULT_CODES, type ReleaseDecision, type RunLosses, type SameAsLast } from "./release.ts";
import { letGoAfterRun, type SeenRun } from "./scan-release.ts";
import { progressOf, RunClosedError, runOverall, DELIVERY_OUTCOMES, type RunJobInput } from "./types.ts";
import { withoutComments } from "../survey/questions.ts";
import { SURVEY_METRIC_IDS } from "../survey/summary.ts";
import { FACTS_FILE } from "../extract/facts.ts";
import { inventoryOf } from "./inventory.ts";
import { COMPLEXITY_FILE } from "../complexity/read.ts";
import { heldCounts } from "../complexity/held.ts";
import { Complexity } from "../schemas/complexity.ts";
import { APEX_SOURCE_FILE } from "../extract/apex-source.ts";
import { HandbookSummaries, summariseApex, SUMMARIES_FILE, SUMMARIES_PARTIAL_FILE } from "../handbook/summaries.ts";
import type { SummariesToSave } from "../handbook/summary-row.ts";
import { FactsFile, factsReport, type FactsReport } from "../facts/summary.ts";
import { ASSUMPTIONS } from "../facts/assumptions.ts";
import { Timestamp } from "../schemas/common.ts";
import { z } from "zod";

// A run job: the engine's extract and analysis for one console run, through
// the customer's stored OAuth connection. The run folder is named after the
// console's run id, so a job delivered again (a crash, a retry, the console
// asking twice) resumes through the engine's own checkpoints: finished steps
// are reused, and the results replace what the store held rather than adding.

const RUN_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,99}$/;

/** States in which the run is the console's, not the worker's. */
const CLOSED = new Set(["in_review", "released"]);

export const SECTIONS_FILE = "report-sections.json";

/**
 * In the worker, a connection name is approved by the console's records, not by
 * HC_APPROVED_ORG_ALIASES: it exists only because a customer's admin authorised
 * it through a consultant's link, and the run names it. What the alias list
 * guards against, a typo reaching the wrong org, is checked instead by matching
 * the stored connection's org to the run's org before anything is read.
 */
export const approvedFromConsole = (name: string): NodeJS.ProcessEnv => ({ HC_APPROVED_ORG_ALIASES: name }) as NodeJS.ProcessEnv;

export const ORG_SETTINGS_ON_CONSULTANT_RUN = "The calibration was read from the org's own settings and no person has confirmed it, so a consultant-led run can't start. Confirm the calibration first.";

/** Whether this is an automatic run a hold is waiting on. */
const heldFor = (input: RunJobInput): boolean => input.run.reviewMode === "automatic" && typeof input.heldReason === "string";
const heldOutcome = (runId: string, input: RunJobInput): JobOutcome => ({ outcome: "skipped", detail: `Run ${runId} is held (${input.heldReason}), so it waits for a person and nothing was read` });

function problemWith(input: RunJobInput, deps: WorkerDeps, pulseOfAutomatic = false): string | null {
  // First, before anything else is checked or loaded: an automatic run reads nothing it isn't allowed to (DECISIONS.md 688).
  const automatic = automaticRefusal(input.run, deps.automatic);
  if (automatic) return automatic;
  if (!input.calibration) return "The calibration hasn't been confirmed, so the run can't start.";
  // Only an automatic run may start from a calibration nobody confirmed (DECISIONS.md 692): a run a person reviews
  // must rest on a calibration a person confirmed. A monthly pulse of an automatic customer is the one other (746):
  // no person reviews a pulse, its calibration is its automatic check's copy, and it reads only where the switch
  // would let that check read.
  if (input.calibration.source === "org_settings" && input.run.reviewMode !== "automatic") {
    if (!pulseOfAutomatic) return ORG_SETTINGS_ON_CONSULTANT_RUN;
    const refused = automaticRefusal({ reviewMode: "automatic" }, deps.automatic);
    if (refused) return refused;
  }
  if (input.run.connectionKind !== "oauth") return "This run is set to use a CLI login. The worker only reads through a connection a customer's admin authorised.";
  if (!input.connectionName) return "No connection is named for this run. Send the customer a connect link first.";
  const known = knownModuleIds(deps.modules ?? ALL_MODULES);
  const unknown = input.run.modules.filter((m) => !known.has(m));
  if (unknown.length) return `The worker doesn't know these modules: ${unknown.join(", ")}.`;
  return null;
}

/**
 * Claude drafts each section that has a brief, so the console gets prose a
 * consultant would write rather than the engine's fill-in text. The findings
 * matter more than the prose, so nothing here fails the run: if drafting breaks,
 * the sections are the engine's own text, as they are without a key. Why any
 * section kept the engine's text goes in the run folder, for a person to read.
 */
async function draftSections(runId: string, dir: string, input: ReportInput, client: NarrativeClient, pseudonyms: Pseudonymiser, now: Date, log: (line: string) => void): Promise<BuiltReport> {
  const write = (rejections: Rejection[]): void => writeFileSync(join(dir, OUTPUT_FILES.rejections), `${JSON.stringify(rejections, null, 2)}\n`, { mode: 0o600 });
  const report = buildReport(input);
  let rejections: Rejection[];
  try {
    rejections = await applyNarrative(report, client, pseudonyms, now);
  } catch (err) {
    // Part-way through, some sections may hold drafts and others not. Start again from the engine's text.
    const reason = safeReason(err);
    log(`Drafting stopped for ${runId}, so its sections are the engine's own text: ${reason}`);
    write([{ sectionId: runId, reasons: [`Drafting stopped, so every section is the engine's own text: ${reason}`], unavailable: true }]);
    return buildReport(input);
  }
  write(rejections);
  const drafted = Object.values(report.outputs).flatMap((o) => o.versions).filter((v) => v.source === "claude_draft").length;
  const rejected = rejections.filter((r) => !r.unavailable).length;
  log(`Claude drafted ${drafted} of ${report.briefs.size} sections for ${runId}.${rejected ? ` ${rejected} kept the engine's text and need a person (${OUTPUT_FILES.rejections}).` : ""}`);
  const outage = rejections.find((r) => r.unavailable);
  if (outage) log(`Claude couldn't be reached while drafting ${runId}, so the sections not yet drafted are the engine's own text: ${outage.reasons.join(" ")}`);
  return report;
}

/** The most baselines a pulse's chain is followed through: twelve months of pulses, with room to spare. */
const MAX_PULSE_CHAIN = 40;

/**
 * Whether a pulse's baselines lead back to an automatic check of the same org
 * (DECISIONS.md 746): the console makes a pulse from the latest released check
 * or finished pulse, so the chain is pulses, all of one org, ending at a
 * Barometer check whose mode is automatic. Anything else (a consultant-led
 * check, another org, a run that's gone, a loop or a chain too long) is false.
 * Throws on a store fault.
 */
export async function pulseOfAutomaticCheck(run: Pick<Run, "id" | "orgId" | "baselineRunId">, deps: Pick<WorkerDeps, "store">): Promise<boolean> {
  const org = run.orgId.slice(0, 15);
  const seen = new Set<string>([run.id]);
  let next = run.baselineRunId;
  for (let i = 0; next && i < MAX_PULSE_CHAIN && !seen.has(next); i++) {
    seen.add(next);
    const base = await deps.store.runLineage(next);
    if (!base || base.orgId.slice(0, 15) !== org) return false;
    if (base.product === "barometer") return base.reviewMode === "automatic";
    if (base.product !== "pulse") return false;
    next = base.baselineRunId;
  }
  return false;
}

/** What a run job may ask beyond its run: `again`, a person's "Run again" of an automatic run (DECISIONS.md 698). */
export type RunJobOptions = { again?: string };

/**
 * A person's "Run again" (DECISIONS.md 698): the console adds the run job under
 * the id `run-<runId>-again-<ms>`, the time of the press in milliseconds (1 to
 * 16 digits, no leading zero), and nothing more in its data. The time, or null
 * for any other id: the first run's fixed `run-<runId>`, a scan's or a
 * consultant-led run's `run-<runId>-<ms>`, or none.
 */
export function runAgainToken(runId: string, jobId: string | undefined): string | null {
  if (!jobId || !jobId.startsWith(`run-${runId}-again-`)) return null;
  const token = jobId.slice(`run-${runId}-again-`.length);
  return /^[1-9][0-9]{0,15}$/.test(token) ? token : null;
}

/** The run folder's record of which "Run again" started it afresh, so a retry of that same job resumes rather than starting again. */
export const AGAIN_FILE = "again.json";

export async function processRunJob(runId: string, deps: WorkerDeps, attempt: Attempt, options: RunJobOptions = {}): Promise<JobOutcome> {
  if (!RUN_ID.test(runId)) return { outcome: "failed", detail: "The run id isn't one the worker can use as a folder name" };
  // A lock left by a process that's gone is taken over, and said once (DECISIONS.md 792).
  return withJobLock(deps.locksDir, `run-${runId}`, () => runThenLetGo(runId, deps, attempt, options), { ...deps.lock, ...(deps.log ? { log: deps.log } : {}) });
}

/**
 * Whether reads lost on a run look like Salesforce being down rather than a
 * property of the org (DECISIONS.md 702): a server fault or an unreadable
 * answer on the Metadata API, or lost reads in more than one step. One read
 * that is lost every time (a retrieve that runs out of time on a large org, an
 * expired cursor, one count of a composite call) is the org's, costs its check
 * and is released, as a refusal is.
 */
export function lossLooksLikeOutage(lost: ReadonlyArray<{ step: string; code: string }>): boolean {
  return lost.some((r) => SERVER_FAULT_CODES.includes(r.code)) || new Set(lost.map((r) => r.step)).size > 1;
}

/**
 * Whether a reads_lost hold repeats the org's previous run's losses (DECISIONS.md 723): `{ sameAsLast }` when known,
 * `{}` otherwise. The previous run is the org's, never an earlier attempt of this run. It only informs the person the
 * hold goes to, so a database fault here is logged and leaves it out, never costing the hold.
 */
async function sameAsLastOf(deps: Pick<WorkerDeps, "store">, runId: string, orgId15: string, losses: RunLosses | null, log: (line: string) => void): Promise<{ sameAsLast?: SameAsLast }> {
  try {
    const previous = await deps.store.previousRunLosses(runId, orgId15);
    const same = sameAsLast(losses, previous?.losses);
    if (previous) log(`Run ${runId}'s previous run of the org is ${previous.runId}: ${same === 1 ? "it lost reads in the same steps" : same === 0 ? "it lost different reads" : "whether it lost the same reads isn't known"}.`);
    return same === undefined ? {} : { sameAsLast: same };
  } catch (err) {
    log(`Run ${runId}'s previous run of the org couldn't be read, so the hold doesn't say whether it lost the same reads (${err instanceof Error ? err.name : "unknown"}).`);
    return {};
  }
}

/** The press time of the "Run again" that last started this folder afresh, or null: none, or a mark that isn't one, which any press is newer than. */
function againOf(dir: string): string | null {
  try {
    const read = JSON.parse(readFileSync(join(dir, AGAIN_FILE), "utf8")) as { again?: unknown };
    return typeof read.again === "string" && /^[1-9][0-9]{0,15}$/.test(read.again) ? read.again : null;
  } catch {
    return null;
  }
}

/** The answer an older "Run again" gets once a newer press has started the run afresh: nothing read, nothing removed. */
export const AGAIN_SUPERSEDED = "A newer Run again has started this run afresh, so this older one read nothing and left its folder as it was.";

/**
 * Where staff read why an automatic run stopped at its API budget (DECISIONS.md 710, 715): a step beside its
 * stopped_budget flag. True of every cause: run.budget.stoppedReason says which, and the console's words follow it.
 */
export const BUDGET_STOPPED_STEP = "budget-stopped";
export const BUDGET_STOPPED = "This automatic run stopped at an API limit before it finished, and nothing carries it on by itself. A person needs to look at why before it is run again.";

/** Whether this is an automatic run stopped at its budget and the job isn't a person's Run again: it waits, and nothing is read. */
const budgetStopped = (input: RunJobInput, options: RunJobOptions): boolean => input.run.reviewMode === "automatic" && input.run.status === "stopped_budget" && options.again === undefined;
export const BUDGET_STOP_WAITS = (runId: string): string => `Automatic run ${runId} stopped at its API budget, so it waits for a person to run it again and nothing was read`;

/** The answer a "Run again" gets when the console hasn't set the run back first: nothing read, nothing removed. */
export const AGAIN_NOT_RESET = "Run again starts an automatic run afresh only once it's set back to extracting with no hold, so nothing was read and its folder is as it was.";

/**
 * A free scan gives the org's access back however its run ends (DECISIONS.md
 * 652), inside the run's lock, once the job has an outcome: done, failed,
 * stopped at the budget, or skipped as closed or gone. An error going back to
 * the queue keeps the connection while another delivery will come, since that
 * one resumes through it; on the last delivery nothing will, so it lets go
 * first. Only a run the console says is a scan is ever let go.
 */
async function runThenLetGo(runId: string, deps: WorkerDeps, attempt: Attempt, options: RunJobOptions = {}): Promise<JobOutcome> {
  const seen: Seen = {};
  let outcome: JobOutcome;
  try {
    outcome = await runLocked(runId, deps, attempt, seen, options);
  } catch (err) {
    if (attempt.final) await letGoAfterRun(runId, seen, deps);
    await noteDelivery(runId, seen, deps, attempt, "error");
    throw err;
  }
  // A free scan gives back its org's access first: it never waits behind the run times' write.
  await letGoAfterRun(runId, seen, deps);
  await noteDelivery(runId, seen, deps, attempt, outcome.outcome);
  return outcome;
}

/**
 * The worker's switches and build on the run's row (DECISIONS.md 774), raced
 * against the same timer as the delivery's row. A courtesy: never throws, and a
 * store without the column says so itself and the run goes on.
 */
async function noteWorker(runId: string, at: string, deps: WorkerDeps): Promise<void> {
  if (!deps.atRun || !deps.store.recordRunWorker) return;
  const log = deps.log ?? (() => {});
  let timer: ReturnType<typeof setTimeout> | undefined;
  const limit = deps.deliveryWriteMs ?? DELIVERY_WRITE_MS;
  const timedOut = new Promise<"timeout">((resolve) => {
    timer = setTimeout(() => resolve("timeout"), limit);
  });
  try {
    const write = deps.store.recordRunWorker(runId, atRunRow(deps.atRun, at));
    write.catch(() => {});
    if ((await Promise.race([write, timedOut])) === "timeout") log(`Run ${runId}'s record of this worker's switches and build wasn't saved within ${limit / 1000} seconds, so the run went on without it.`);
  } catch {
    // Only our own words: the error's text could name a value.
    log(`Run ${runId}'s record of this worker's switches and build couldn't be saved, so the run went on without it.`);
  } finally {
    clearTimeout(timer);
  }
}

/** The longest the run times' write may hold the run's lock and the queue's slot (DECISIONS.md 722). */
export const DELIVERY_WRITE_MS = 5_000;

/** What a delivery saw of its run, and, once it took the run, when it did and each step it read (DECISIONS.md 722). */
type Seen = SeenRun & { delivery?: { startedAt: string; steps: StepTiming[] } };

/**
 * The delivery's row for the console's run times (DECISIONS.md 722): only a
 * delivery that took the run, since one that skipped before its claim did no
 * work. A courtesy: never throws, and a store without the table says so once.
 */
async function noteDelivery(runId: string, seen: Seen, deps: WorkerDeps, attempt: Attempt, ended: JobOutcome["outcome"] | "error"): Promise<void> {
  // A run job ends in one of these; a connect job's words never reach here.
  const outcome = DELIVERY_OUTCOMES.find((o) => o === ended);
  if (!seen.delivery || !deps.store.recordDelivery || !outcome) return;
  const now = (deps.now ?? (() => new Date()))();
  const log = deps.log ?? (() => {});
  // Raced against a timer: a hung connection never holds the run's lock or the queue's slot.
  let timer: ReturnType<typeof setTimeout> | undefined;
  const limit = deps.deliveryWriteMs ?? DELIVERY_WRITE_MS;
  const timedOut = new Promise<"timeout">((resolve) => {
    timer = setTimeout(() => resolve("timeout"), limit);
  });
  try {
    const write = deps.store.recordDelivery({
      runId,
      startedAt: seen.delivery.startedAt,
      endedAt: now.toISOString(),
      outcome,
      final: attempt.final === true,
      again: runAgainToken(runId, attempt.jobId) !== null,
      steps: seen.delivery.steps,
    });
    // A write that fails after the timer has gone is no one's to hear.
    write.catch(() => {});
    if ((await Promise.race([write, timedOut])) === "timeout") log(`Run ${runId}'s delivery times weren't recorded within ${limit / 1000} seconds, so the job went on without them.`);
  } catch (err) {
    log(`Run ${runId}'s delivery times couldn't be recorded: ${safeReason(err)}`);
  } finally {
    clearTimeout(timer);
  }
}

async function runLocked(runId: string, deps: WorkerDeps, attempt: Attempt, seen: Seen, options: RunJobOptions = {}): Promise<JobOutcome> {
  const log = deps.log ?? (() => {});
  const now = () => (deps.now ?? (() => new Date()))();
  const first = await deps.store.loadRunJob(runId);
  if (!first) return { outcome: "skipped", detail: `No run ${runId}` };
  Object.assign(seen, { product: first.run.product, connectionName: first.connectionName });
  if (CLOSED.has(first.run.status)) return { outcome: "skipped", detail: `Run ${runId} is ${first.run.status.replace("_", " ")}, so there's nothing for the worker to do` };
  // A failed automatic run is a person's to run again (DECISIONS.md 693): a stray second message never runs or releases it.
  if (first.run.reviewMode === "automatic" && first.run.status === "failed") return { outcome: "skipped", detail: `Automatic run ${runId} failed, so it waits for a person to run it again and nothing was read` };
  // A held automatic run waits for a named person, always: code never reads it again or releases it (DECISIONS.md 693).
  if (heldFor(first)) return heldOutcome(runId, first);
  // Nothing carries an automatic run on after its budget stop (DECISIONS.md 710, 715): a duplicate or a delivery made
  // again never resumes it, only a person's Run again, which the console sets back to extracting first.
  if (budgetStopped(first, options)) return { outcome: "skipped", detail: BUDGET_STOP_WAITS(runId) };
  // A person's "Run again" of an automatic run reads the org afresh (DECISIONS.md 698): its folder is cleared and
  // nothing is resumed, so a run held for what it read is read again. Only a run the console has set back to
  // extracting, with its hold cleared (both checked above and again below), and only once per "Run again": a retry
  // of the same job finds its own mark and resumes. Any other run, and a consultant-led run's, resumes as before.
  // An automatic customer's pulse (DECISIONS.md 746): one the customer can already see is never read or decided again,
  // so nothing a delivery or a press does can take a shown month away; one held for a person is read afresh on Run again.
  let gatedFirst = false;
  // The last delivery that couldn't tell is failed after its claim, so it's heard (a failed pulse reaches its consultant), never left silent.
  let unknownPulse: string | null = null;
  if (first.run.product === "pulse" && first.calibration?.source === "org_settings") {
    let shown = false;
    try {
      gatedFirst = first.run.reviewMode === "automatic" || (await pulseOfAutomaticCheck(first.run, deps));
      const state = gatedFirst ? await deps.store.pulseState(runId) : null;
      shown = state !== null && state.hasResult && state.openFlags.length === 0;
    } catch (err) {
      // Can't tell whether the customer sees it: tried again while the queue will, then left as it is.
      if (!attempt.final) throw new Error(safeReason(err));
      unknownPulse = `Pulse ${runId}'s baselines or state couldn't be read, so it wasn't run: ${safeReason(err)}`;
    }
    if (shown) return { outcome: "skipped", detail: `Pulse ${runId} is already shown to the customer, so this delivery read and changed nothing` };
  }
  const againable = first.run.reviewMode === "automatic" || (options.again !== undefined && gatedFirst);
  const again = options.again !== undefined && againable ? options.again : undefined;
  if (options.again !== undefined && again === undefined) log(`Run ${runId} isn't automatic, so "Run again" resumes it as any delivery does.`);
  // Presses are ordered by their time: the folder's mark is the latest press that started it afresh. The same press
  // resumes; a newer one starts afresh; an older one (a retry still due after a newer press) is skipped, so two
  // presses never clear each other's work in turn.
  const mark = again === undefined ? null : againOf(join(deps.runsDir, runId));
  if (again !== undefined && mark !== null && BigInt(mark) > BigInt(again)) {
    log(`Run ${runId}: a newer "Run again" owns this run, so this older one read nothing and left its folder as it was.`);
    return { outcome: "skipped", detail: `Run ${runId}: ${AGAIN_SUPERSEDED}` };
  }
  const fresh = again !== undefined && mark !== again;
  if (fresh && first.run.status !== "extracting") return { outcome: "skipped", detail: `Run ${runId}: ${AGAIN_NOT_RESET}` };

  // The run is this delivery's before anything is written, to the folder or the
  // store, a failure's included: the console's move to review, landing after the
  // read above, refuses the claim here rather than the save once the folder is
  // rewritten (DECISIONS.md 537, 538, 540). A job that claims goes on to work or
  // to fail; it skips only for a run gone since, or a save the store still
  // refuses (538 (4)). Any other error from the claim goes back to the queue.
  try {
    await deps.store.claimRun(runId);
  } catch (err) {
    if (err instanceof RunClosedError) return { outcome: "skipped", detail: err.message };
    throw err;
  }
  // From here the delivery is working on the run: its time counts (DECISIONS.md 722).
  seen.delivery = { startedAt: now().toISOString(), steps: [] };
  // Which switches and build ran it, for staff (DECISIONS.md 774): never a reason for the run to stop or wait.
  await noteWorker(runId, seen.delivery.startedAt, deps);
  const steps = seen.delivery.steps;

  const fail = async (reason: string): Promise<JobOutcome> => {
    // Failed for good: nothing will resume to use the Apex code kept for Claude's summaries (DECISIONS.md 491).
    forgetApexSource(join(deps.runsDir, runId), runId, log);
    // Tried twice: a blip in the store here would leave the queue's neutral reason in place of the true one (DECISIONS.md 702).
    try {
      await deps.store.recordRunFailure(runId, reason, now().toISOString());
    } catch (err) {
      if (err instanceof RunClosedError) throw err;
      log(`Run ${runId}'s failure couldn't be recorded (${safeReason(err)}), so it's tried once more.`);
      await deps.store.recordRunFailure(runId, reason, now().toISOString());
    }
    return { outcome: "failed", detail: reason };
  };
  // Only "has a result and no open flag", positively known, is a skip; a store that can't say fails the last delivery (746).
  if (unknownPulse) return fail(unknownPulse);

  // Read again now the run is this delivery's, and worked only from this
  // reading: an answer the console saved just before the claim is in it, and
  // none is saved after (DECISIONS.md 542, 545). A status changed since the
  // first reading doesn't matter, as the claim has settled it. A run gone in
  // between has nothing left to fail, so it's skipped with nothing written.
  // The claim may have turned awaiting manual steps to analysing, so an error
  // here is handled as the engine's are: back to the queue, or on the last
  // attempt the run fails rather than stay analysing with no reason (548). No
  // token is loaded yet, so there's no secret to take out of the text.
  let second: RunJobInput | null;
  try {
    second = await deps.store.loadRunJob(runId);
  } catch (err) {
    const reason = safeReason(err);
    if (!attempt.final) throw new Error(reason);
    return fail(`The run stopped with an error: ${reason}`);
  }
  if (!second) return { outcome: "skipped", detail: `No run ${runId}` };
  let input = second;
  Object.assign(seen, { product: input.run.product, connectionName: input.connectionName });
  // Held between the two readings (a second connect, a person): still nothing read.
  if (heldFor(input)) return heldOutcome(runId, input);
  if (budgetStopped(input, options)) return { outcome: "skipped", detail: BUDGET_STOP_WAITS(runId) };

  // A person's "Run again" of an automatic run with no calibration (DECISIONS.md 700): one held before 700
  // because its currency couldn't be read. Its org is read again through its stored connection and the
  // calibration built and saved as at connect, before the folder is cleared; none built, it is held again
  // with the true cause. Only for a new press, with the switch on and a connection to read through:
  // anything else goes on to the checks below, which refuse a run with no calibration as before.
  let recalibrated = false;
  if (fresh && input.run.reviewMode === "automatic" && !input.calibration && !automaticRefusal(input.run, deps.automatic) && input.connectionName && input.run.connectionKind === "oauth") {
    let rebuilt: Recalibrated;
    try {
      rebuilt = await recalibrateForRunAgain(runId, input.connectionName, input.run.orgId, deps, log);
    } catch (err) {
      const reason = safeReason(err);
      if (!attempt.final) throw new Error(reason);
      return fail(`The run's org couldn't be read again to calibrate it: ${reason}`);
    }
    if (rebuilt.kind === "held") return { outcome: "skipped", detail: `Run ${runId}: ${rebuilt.detail}` };
    if (rebuilt.kind === "unsaved") return fail(rebuilt.detail);
    // As the store now has it: a delivery that saved one meanwhile is the one kept.
    const saved = await deps.store.loadRunJob(runId).catch(() => null);
    input = saved?.calibration ? saved : { ...input, calibration: rebuilt.calibration };
    recalibrated = true;
  }

  // A pulse with a calibration no person confirmed: whether its baselines go back to an automatic check of its org (746).
  let pulseOfAutomatic = false;
  if (input.run.product === "pulse" && input.calibration?.source === "org_settings" && input.run.reviewMode !== "automatic") {
    try {
      pulseOfAutomatic = await pulseOfAutomaticCheck(input.run, deps);
    } catch (err) {
      // A store that can't say: tried again while the queue will, then refused as before.
      if (!attempt.final) throw new Error(safeReason(err));
      log(`Pulse ${runId}'s baselines couldn't be read, so its calibration from the org's settings is refused as before: ${safeReason(err)}`);
    }
  }
  const problem = problemWith(input, deps, pulseOfAutomatic);
  // A pulse whose results an automatic customer reads with no consultant on the account: shown only through the
  // automatic check's own gate (746). Every other pulse is shown as before.
  const gatedPulse = input.run.product === "pulse" && (input.run.reviewMode === "automatic" || pulseOfAutomatic);
  if (problem) return fail(problem);
  const name = input.connectionName!;

  let stored: StoredConnection;
  try {
    stored = await deps.tokens.load(name);
  } catch (err) {
    return fail(`The connection "${name}" couldn't be loaded: ${safeReason(err)}`);
  }
  if (stored.orgId.slice(0, 15) !== input.run.orgId.slice(0, 15)) {
    return fail(`The connection "${name}" is for a different org from this run, so nothing was read.`);
  }

  const dir = join(deps.runsDir, runId);
  if (fresh) {
    // The last guard before the folder goes: still extracting and unheld as this delivery read it after its claim.
    if (input.run.status !== "extracting" || heldFor(input)) return { outcome: "skipped", detail: `Run ${runId}: ${AGAIN_NOT_RESET}` };
    rmSync(dir, { recursive: true, force: true });
    mkdirSync(dir, { recursive: true, mode: 0o700 });
    writeFileSync(join(dir, AGAIN_FILE), `${JSON.stringify({ again })}\n`, { mode: 0o600 });
    log(`Run ${runId} is run again from the start: its folder was cleared and the org is read afresh.`);
  }
  const resume = existsSync(join(dir, "run.json")) ? runId : undefined;
  const modules = modulesForRun(input.run.modules, deps.modules ?? ALL_MODULES);
  // The app the connection was made with, and no other (DECISIONS.md 616). One the worker no
  // longer has fails now, before anything is sent: no retry could bring it back.
  const app = stored.grant === "web-server" ? appFor(stored.clientId, deps) : deps.oauthClient;
  if (!app) return fail(appNotSetUp(name));
  // A saved automatic calibration with no currency from Salesforce (DECISIONS.md 745): on a start that reads the
  // org afresh (a resumed folder keeps the calibration it started with), the org's settings are read once and only
  // an answer they give that 740 accepts names it, before anything uses it. One built by this delivery's Run again
  // has just had that read, so its folder is only marked. Never throws, and anything else leaves the calibration as it was.
  if (!resume && input.run.reviewMode === "automatic") {
    const own = new OAuthConnectionProvider(name, { store: deps.tokens, client: app, transport: deps.oauthTransport, env: approvedFromConsole(name), log });
    try {
      input = { ...input, calibration: await nameCurrencyBeforeRun({ runId, input, stored, provider: own, dir, deps, log, readThisStart: recalibrated, final: attempt.final === true }) };
    } catch (err) {
      // Only a delivery the queue makes again, before anything records a calibration (745, fix round).
      if (!(err instanceof CalibrationUnsettled)) throw err;
      log(err.message);
      throw new Error(err.message);
    }
  }
  // Its closed stages likewise (DECISIONS.md 756): the customer's newest answer, and the name rule, put into a calibration the machine built, on a start that reads the org afresh. Reads no Salesforce.
  if (!resume && input.run.reviewMode === "automatic") {
    try {
      input = { ...input, calibration: await setStagesBeforeRun({ runId, input, deps, log, final: attempt.final === true }) };
    } catch (err) {
      if (!(err instanceof CalibrationUnsettled)) throw err;
      log(err.message);
      throw new Error(err.message);
    }
  }
  const provider = new OAuthConnectionProvider(name, { store: deps.tokens, client: app, transport: deps.oauthTransport, env: approvedFromConsole(name), log });
  const secrets = [stored.accessToken, stored.refreshToken];
  // A health check or essentials run only, with Claude to ask: a scan and a
  // pulse never keep code, and nor does a worker that can't send it anywhere (DECISIONS.md 492).
  const apexSummaries = deps.apexSummaries === true && deps.narrative !== undefined && input.run.product === "barometer";

  let result: Awaited<ReturnType<typeof runHealthCheck>>;
  try {
    result = await runHealthCheck({
      provider,
      calibration: input.calibration!,
      modules,
      outDir: deps.runsDir,
      now: now(),
      resume,
      runId,
      answers: input.answers,
      createdBy: input.run.createdBy,
      customerRef: input.run.customerRef,
      scope: input.run.scope,
      product: input.run.product,
      // The folder's run.json says how the run is reviewed, so its documents read the true mode (DECISIONS.md 692).
      reviewMode: input.run.reviewMode,
      ...(gatedPulse ? { gated: true } : {}),
      baselineRunId: input.run.baselineRunId,
      keepApexSource: apexSummaries,
      // A health check runs PMD and ESLint beside our scan, and only stores what they find; a scan and a pulse don't (DECISIONS.md 670).
      ...(input.run.product === "barometer" ? { codeLint: deps.codeLint ?? { pmd: null } } : {}),
      // Who connected, from the token loaded above on every delivery, resumes too (DECISIONS.md 498).
      connectedUser: { id: stored.userId },
      // Every run the worker makes reads the org's inventory (DECISIONS.md 605).
      inventory: true,
      // The last delivery: a transient fault of one read then costs that read (DECISIONS.md 702).
      lastDelivery: attempt.final === true,
      onStepTimed: (timing) => steps.push(timing),
      stopAtShare: deps.stopAtShare,
      transport: deps.dataTransport,
      apiVersion: deps.apiVersion,
      log,
      // Progress is a courtesy: a database blip mustn't stop an extract that's
      // spending the customer's API calls. The final write is the one that counts.
      onProgress: async (run) => {
        // A finished status goes in only with the results, in one write, so the
        // console never shows a run in review with nothing to review.
        const progress = progressOf(run);
        if (progress.status === "awaiting_manual" || progress.status === "in_review") progress.status = "analysing";
        // A step that failed on a delivery the queue will make again isn't the run failing: only the last
        // delivery's failure is recorded as one. Shown as failed now, an automatic run would never be
        // delivered again, so a passing fault would end it for good (DECISIONS.md 693, 702).
        if (progress.status === "failed" && !attempt.final) progress.status = "extracting";
        // The engine only learns whether the org is a sandbox at the end, so until then the console's word stands.
        progress.isSandbox = input.run.isSandbox;
        try {
          await deps.store.saveRunProgress(runId, progress, dir);
        } catch (err) {
          log(`Couldn't record progress for ${runId}: ${safeReason(err, secrets)}`);
        }
      },
    });
  } catch (err) {
    // Salesforce has ended the connection: only the admin signing in again helps, so no retry (DECISIONS.md 617).
    // A session Salesforce still refuses after the refresh is lost too, whatever status it came with (DECISIONS.md 702).
    if (err instanceof ReconnectionNeeded || provider.lostAccess || classifyError(err) === "auth_lost") return fail(needsReconnection(name));
    // No API for this org or user: no retry can help, and it's said plainly (DECISIONS.md 702).
    if (err instanceof NoApiAccessError) return fail(err.message);
    // Salesforce's code and message stay in the log; what the console shows is plain words (DECISIONS.md 702).
    const words = runStoppedWords(err);
    if (words && err instanceof SalesforceError) log(`Run ${runId} stopped on ${err.code.replace(/[^A-Za-z0-9_]/g, "").slice(0, 60)} (HTTP ${err.status}).`);
    const reason = words ?? safeReason(err, secrets);
    // The engine resumes from its checkpoints, so another delivery is cheap and safe.
    if (!attempt.final) throw new Error(reason);
    return fail(`The run stopped with an error: ${reason}`);
  }

  // Refused part way through: the reads after it came back unread, so these results aren't the org's.
  if (provider.lostAccess) return fail(needsReconnection(name));

  if (result.run.status === "stopped_budget") {
    // Nothing carries an automatic run on after its budget: its stopped_budget flag tells a person, raised once while
    // open, after the step that says so in words true of every cause (DECISIONS.md 710, 715).
    if (input.run.reviewMode === "automatic") {
      const progress = progressOf(result.run);
      progress.steps.push({ id: BUDGET_STOPPED_STEP, version: 1, status: "done", calls: 0, finishedAt: now().toISOString(), error: BUDGET_STOPPED });
      try {
        await deps.store.saveRunProgress(runId, progress, dir);
      } catch (err) {
        log(`Couldn't record that ${runId} stopped at its budget: ${safeReason(err, secrets)}`);
      }
      try {
        if (!(await deps.store.flagBudgetStop(runId, now().toISOString()))) log(`The stopped_budget flag for ${runId} wrote no row: it is open already, or the console doesn't have the run as automatic and stopped at its budget.`);
      } catch (err) {
        log(`Couldn't raise the stopped_budget flag for ${runId}: ${safeReason(err, secrets)}`);
      }
      log(`Automatic run ${runId} stopped at its API budget, and nothing carries it on by itself.`);
    }
    return { outcome: "stopped_budget", detail: result.run.budget.stoppedReason ?? "Stopped at the API budget" };
  }

  // An automatic run whose lost reads look like Salesforce being down (lossLooksLikeOutage) isn't released by
  // code: it is held `reads_lost` with its results saved and checked as any held run's, every time, a Run again
  // too, and a person chooses Show to customer or Run again (DECISIONS.md 715). One read lost every time, and any
  // refusal (edition, permission, Salesforce saying no), costs only its check. A consultant-led run goes to review.
  // Lost reads come only from the last delivery: before it, a read Salesforce didn't answer is thrown and read again.
  const lost = (result.run.readsRefused ?? []).filter((r) => r.lost === true);
  // Not gated on this delivery being the last: a read is marked lost only on a last delivery, and a later job that
  // resumes the folder (one whose last delivery couldn't save or record its failure) holds it as that one would have.
  const automaticBarometer = input.run.reviewMode === "automatic" && input.run.product === "barometer";
  // What this run lost, stored with its results for the org's next run; null where run.json's cap hides some (DECISIONS.md 723).
  const losses: RunLosses | null = automaticBarometer ? lossesOf(result.run.readsRefused, MAX_REFUSED) : null;
  const readsLost = automaticBarometer && lossLooksLikeOutage(lost) ? { lost: lost.length, ...(await sameAsLastOf(deps, runId, input.run.orgId.slice(0, 15), losses, log)) } : null;
  const pulseReadsLost = gatedPulse && lossLooksLikeOutage(lost) ? { lost: lost.length } : null;
  if (readsLost) log(`Automatic run ${runId} lost ${lost.length} read${lost.length === 1 ? "" : "s"} to Salesforce not answering (${[...new Set(lost.map((r) => r.step))].join(", ")}), so it isn't released and waits for a person.`);

  // An automatic run's release or hold, once decided (DECISIONS.md 693).
  let decision: ReleaseDecision | null = null;
  let pulseDecision: PulseDecision | null = null;
  try {
    // The engine's intake and the sections the console reviews. Building sections
    // needs no browser. They start as the engine's own text, as `hc render`
    // writes it, and with a key Claude then drafts the ones that have a brief.
    if (input.intake) writeFileSync(join(dir, "intake.json"), `${JSON.stringify(input.intake, null, 2)}\n`, { mode: 0o600 });
    // The survey as it stands now is the one the sections are built and reviewed
    // from, so the documents print what was approved. Comments never reach the folder.
    if (input.survey) writeFileSync(join(dir, SURVEY_FILE), `${JSON.stringify(withoutComments(input.survey), null, 2)}\n`, { mode: 0o600 });
    // The interviews as they stand now, likewise. One deleted since an earlier delivery goes from the folder too.
    if (input.interviews?.length) writeFileSync(join(dir, INTERVIEWS_FILE), `${JSON.stringify({ version: INTERVIEW_VERSION, interviews: input.interviews }, null, 2)}\n`, { mode: 0o600 });
    else rmSync(join(dir, INTERVIEWS_FILE), { force: true });
    // A re-check is drafted from its earlier health check's corrections as they
    // stand now, and keeps them, so its documents are built from the same rows
    // whatever is made again later (DECISIONS.md 528). None, or no baseline: the
    // file goes, so a re-draft always matches its drafts. It records too whether
    // it read the earlier health check at all, so its documents compare with it
    // only if the drafts do (534). Written before the sections file and the
    // console's save, in that order: a run reaches review only by a delivery
    // whose writes all happened, and every delivery drafts again, so a half-done
    // one never stands (DECISIONS.md 529). A scan and a pulse are never reviewed
    // or printed, so neither keeps any.
    const automatic = input.run.reviewMode === "automatic" && input.run.product === "barometer";
    const { reportInput, pseudonyms, report, outputs, surveyMetrics } = await sectionsAfterEngine({ runId, dir, product: input.run.product, automatic, awaiting: result.run.status === "awaiting_manual", narrative: deps.narrative, apexSummaries, now, log });
    const facts = factsOf(dir, log);
    // Only with the switch on, as it stands now: off, the console's table is never named.
    const handbookSummaries = apexSummaries ? summariesOf(dir, runId, log) : null;
    // Always a row, so the console never has to guess why there's none (DECISIONS.md 618).
    const inventory = inventoryOf(dir, log, { runId, madeAt: result.run.asOf, scope: result.run.scope });
    const complexity = complexityOf(dir, log);
    // A pulse's digest, from the report its result is made from, with its results (DECISIONS.md 632). A check's waits for its documents.
    // An automatic run's, checked, masked or held, written with its release (DECISIONS.md 693): its portal has nothing else to show.
    // The portal's named wording only with a key to seal it under (DECISIONS.md 840): it never changes the digest or the decision.
    const { checkedOne, checkedPulse, shadowRecord } = checkedDigests({ runId, dir, reportInput, pseudonyms, inventory, automatic, gatedPulse, wording: Boolean(deps.micrositeKey), now, log, ...(deps.strictTrace ? { strict: deps.strictTrace } : {}) });
    // And the strict trace's ids and counts on the run's row, for staff (DECISIONS.md 812, 909): after the file, never on a consultant-led run.
    await noteStrictShadow(runId, shadowRecord, deps);
    const digest = input.run.product === "pulse" ? (checkedPulse ? checkedPulse.digest : digestOf(runId, () => buildDigest({ report, pseudonyms, inventory, madeAt: now().toISOString() }), log)) : (checkedOne?.digest ?? null);
    // Sealed here and nowhere else; an ungated pulse's made beside its digest, with marks as its digest has them (840).
    const namedWording = sealedWording(runId, digest, deps.micrositeKey, () => (checkedOne ?? checkedPulse)?.named ?? (checkedOne || checkedPulse || !digest ? null : buildNamedWording({ report, digest, pseudonyms, set: digestDataset(report, pseudonyms), marksRequired: false })), log);
    // The plaintext goes once sealed: nothing after this reads it.
    for (const c of [checkedOne, checkedPulse]) if (c) delete c.named;
    const sections = outputs.flatMap((o) => o.sections);
    // The engine's own, without any survey metric: those go apart, in a savepoint of their own.
    const metrics = allMetrics(result.output!).filter((m) => !SURVEY_METRIC_IDS.includes(m.id));
    for (const line of danglingCitations(runId, sections, { ...result.output!, metrics: [...metrics, ...surveyMetrics] })) log(line);
    const overall = runOverall(report.overall);
    // Released by code or held for a person, decided here and written in the save's one transaction (DECISIONS.md 693).
    decision = checkedOne
      ? decideRelease({ runId, sections, checked: checkedOne, findings: result.output!.findings, overall, previousScore: await deps.store.lastReleasedScore(runId, input.run.orgId.slice(0, 15), input.run.product), readsLost, now: now().toISOString() })
      : null;
    if (checkedPulse) {
      const overallNow = runOverall(report.overall);
      // The "before" from the baseline's folder, or, where that isn't on this worker, from the score the store keeps for it (746).
      let before = report.progress?.score.before ?? null;
      if (!report.progress && input.run.baselineRunId) {
        before = await deps.store.runOverallScore(input.run.baselineRunId).catch(() => null);
        if (before === null) log(`Pulse ${runId}'s baseline has no score we can read, here or in the store, so whether its score moved isn't checked.`);
        else log(`Pulse ${runId}'s baseline folder isn't on this worker, so its score's move is checked against the baseline's stored score.`);
      }
      pulseDecision = decidePulse({ checked: checkedPulse, findings: result.output!.findings, score: { now: overallNow?.score ?? null, before }, readsLost: pulseReadsLost });
      log(pulseDecision.kind === "release" ? `Pulse ${runId} of an automatic check passed every check, so its result is shown.` : `Pulse ${runId} of an automatic check is held for a person, and nothing of it is shown: ${pulseDecision.reason} ${JSON.stringify(pulseDecision.counts)}.`);
    }
    if (decision) log(decision.kind === "release" ? `Automatic run ${runId} passed every check and is released.` : `Automatic run ${runId} is held for a person: ${decision.reason} ${JSON.stringify(decision.counts)}.`);
    const progress = progressOf(result.run);
    // The flags' time, never before the digest was made: the console reads a flag raised earlier as an earlier attempt's (its decision 713).
    const heldAt = new Date(Math.max(now().getTime(), Date.parse(checkedOne?.digest?.madeAt ?? "") || 0)).toISOString();
    await deps.store.saveRunOutput(runId, {
      progress,
      runDir: dir,
      // Every finding, the path insights with them (DECISIONS.md 703): the documents choose theirs, the console keeps all.
      findings: allFindings(result.output!),
      metrics,
      surveyMetrics,
      scores: reportInput.scores ?? [],
      manualSteps: result.output!.manualSteps,
      // The engine leaves its sections as drafts, and the console approves only
      // sections in review. It has no step that starts review, so a run that's
      // in review hands over its drafts in review, as the console's own import does.
      // A section Claude's draft couldn't settle stays needs_input.
      sections: sections.map((s) => (result.run.status === "in_review" && s.status === "draft" ? { ...s, status: "in_review" as const } : s)),
      versions: outputs.flatMap((o) => o.versions),
      facts: facts.summary,
      factsFile: facts.file,
      ...(handbookSummaries ? { handbookSummaries } : {}),
      inventory,
      ...(complexity ? { complexity } : {}),
      // The score and grade the report gives, pulses' and scans' too, for the portal (DECISIONS.md 626).
      overall,
      // A pulse's whatever it is: null takes away an earlier delivery's, so a stale digest is never served. An automatic run's likewise.
      ...(input.run.product === "pulse" || decision ? { digest, namedWording } : {}),
      ...(decision && losses ? { readsLost: losses } : {}),
      // Held: its flags in the same transaction, and no result, so the portal never lists it (746).
      ...(pulseDecision?.kind === "hold" ? { pulseHold: { reason: pulseDecision.reason, counts: pulseDecision.counts, also: pulseDecision.also, at: heldAt, ...keptFor(pulseDecision, dir, runId, log, now().toISOString()) } } : {}),
      ...(decision ? { automatic: decision.kind === "release" ? { decision: "release" as const, releases: decision.releases } : { decision: "hold" as const, reason: decision.reason, counts: decision.counts, also: decision.also, at: heldAt } } : {}),
    });
  } catch (err) {
    if (err instanceof RunClosedError) return { outcome: "skipped", detail: err.message };
    // Another delivery reuses every checkpoint, so it costs no data reads. On
    // the last one, the run mustn't be left at "analysing" with no reason given.
    const reason = safeReason(err, secrets);
    if (!attempt.final) throw new Error(reason);
    return fail(`The run finished, but its results couldn't be saved: ${reason}`);
  }
  if (input.run.product === "scan") await finishScan(runId, dir, deps, now().toISOString(), log);
  if (input.run.product === "pulse" && pulseDecision?.kind !== "hold") await finishPulse(runId, dir, deps, now().toISOString(), log, pulseDecision?.digest);
  if (pulseDecision?.kind === "hold") return { outcome: "done", detail: `Pulse ${runId} is held: ${pulseDecision.reason}` };
  if (decision) return { outcome: "done", detail: decision.kind === "release" ? `Run ${runId} is released` : `Run ${runId} is held: ${decision.reason}` };
  return { outcome: "done", detail: `Run ${runId} is ${result.run.status.replace("_", " ")}` };
}

export type SectionsAfterEngine = { reportInput: ReportInput; pseudonyms: Pseudonymiser; report: BuiltReport; outputs: BuiltReport["outputs"][keyof BuiltReport["outputs"]][]; surveyMetrics: ReturnType<typeof surveyMetricsOf> };

/**
 * The run's sections once the engine has finished, as the worker makes them and
 * `hc run --automatic` makes them by calling this (DECISIONS.md 873): the folder
 * loaded, the baseline's rows kept, Claude's summaries and drafts where there is
 * a client, an automatic run's sections checked, and the files the sections rest
 * on written before the sections file. Throws as the steps inside it do.
 */
export async function sectionsAfterEngine(o: {
  runId: string;
  dir: string;
  product: Run["product"];
  /** An automatic health check: its sections are checked by code. */
  automatic: boolean;
  /** The run is awaiting manual steps. */
  awaiting: boolean;
  /** Claude, for summaries and drafts; none for the engine's own text. */
  narrative: NarrativeClient | undefined;
  apexSummaries: boolean;
  now: () => Date;
  log: (line: string) => void;
}): Promise<SectionsAfterEngine> {
  const { runId, dir, product, automatic, awaiting, narrative, apexSummaries, now, log } = o;
  const { input: reportInput, pseudonyms, baselineRowsUnread } = loadRun(dir, { baselineRows: "live" });
  if (product !== "scan" && product !== "pulse") {
    // Read as none, so the draft holds the figures as read, as its documents will (DECISIONS.md 531). A pulse says so when it's built.
    if (baselineRowsUnread) log(`Run ${runId}: ${BASELINE_ROWS_UNREAD}`);
    const kept = join(dir, BASELINE_OVERRIDES_FILE);
    const rows = reportInput.baseline?.overrides ?? [];
    if (rows.length > 0) writeRows(kept, rows);
    else rmSync(kept, { force: true });
    // Only a re-check: a first health check's folder is left as it was.
    if (reportInput.run.baselineRunId) writeBaselineRead(join(dir, BASELINE_READ_FILE), reportInput.baseline != null);
  }
  // Before the sections, because these are kept as they're made and the
  // sections aren't: a job stopped part way through picks the summaries up
  // where they were and drafts the sections once, where the other order would
  // pay for every section again on each delivery. Each catches its own
  // failures, so neither costs the other. With no code kept, nothing is asked.
  await summariseApex({ dir, runId, enabled: apexSummaries, client: narrative, pseudonyms, now: now(), log });
  // A scan and a pulse are never reviewed, so Claude has nothing to draft for either.
  const unreviewed = product === "scan" || product === "pulse";
  // A run awaiting manual steps is analysed again once the last answer is in,
  // and that delivery drafts: nobody can edit or approve these sections before
  // then, so Claude's wording now would be paid for and thrown away (DECISIONS.md 543).
  if (narrative && !unreviewed && awaiting) log(`Run ${runId} is awaiting manual steps, so its sections are the engine's own text until the answers are in.`);
  const report = narrative && !unreviewed && !awaiting ? await draftSections(runId, dir, reportInput, narrative, pseudonyms, now(), log) : buildReport(reportInput);
  // An automatic run's sections are checked by code, with no person (DECISIONS.md 693): before anything is written, so the folder holds what's saved.
  if (automatic) {
    const checked = checkSections(report, pseudonyms);
    if (checked.fellBack || checked.failed) log(`Run ${runId}: ${checked.fellBack} section${checked.fellBack === 1 ? "" : "s"} fell back to the engine's own text, and ${checked.failed} didn't pass its check.`);
  }
  // A pulse keeps it beside its own result, from the report that result is built from (finishPulse).
  if (product !== "pulse") keepRuleChanges(dir, report.progress?.carried);
  const outputs = Object.values(report.outputs);
  // The survey's metrics as this report made them, stored with the run's own,
  // so its sections cite only what the run holds (DECISIONS.md 645). Before the
  // sections file, as every other write the sections rest on is.
  const surveyMetrics = surveyMetricsOf(report);
  keepSurveyMetrics(dir, surveyMetrics);
  writeFileSync(join(dir, SECTIONS_FILE), `${JSON.stringify(outputs, null, 2)}\n`, { mode: 0o600 });
  return { reportInput, pseudonyms, report, outputs, surveyMetrics };
}

/**
 * An automatic check's digest, and an automatic customer's pulse's, checked
 * (DECISIONS.md 693, 746), each held by the strict trace as by the loose check
 * (909), with the strict trace's figures kept beside them in the run folder
 * (768). Shared by the worker and `hc run --automatic` (873). Null for each that
 * doesn't apply; never throws for the strict trace.
 */
export function checkedDigests(o: {
  runId: string;
  dir: string;
  reportInput: ReportInput;
  pseudonyms: Pseudonymiser;
  inventory: Parameters<typeof checkedDigest>[0]["inventory"];
  automatic: boolean;
  gatedPulse: boolean;
  /** The portal's named wording is made too: never changes the digest or the decision (840). */
  wording: boolean;
  now: () => Date;
  log: (line: string) => void;
  /** Tests only: how the strict trace is worked out (checkedDigest's own seam). */
  strict?: Parameters<typeof checkedDigest>[0]["strict"];
}): { checkedOne: CheckedDigest | null; checkedPulse: CheckedDigest | null; shadowRecord: StrictShadowAtRun | null; shadowNotKept: string | null } {
  const { runId, dir, reportInput, pseudonyms, inventory, automatic, gatedPulse, wording, now, log, strict } = o;
  const named = automatic || gatedPulse ? namedValuesOf(dir) : {};
  const notFigures = automatic || gatedPulse ? notFiguresOf(dir) : {};
  const checkedOne = automatic ? checkedDigest({ input: reportInput, pseudonyms, inventory, madeAt: now().toISOString(), named, notFigures, wording, ...(strict ? { strict } : {}) }) : null;
  // An automatic customer's pulse: its digest checked, marked and masked as an automatic check's, and released or held by the same checks (746).
  const checkedPulse = gatedPulse ? checkedDigest({ input: reportInput, pseudonyms, inventory, madeAt: now().toISOString(), named, notFigures, wording, ...(strict ? { strict } : {}) }) : null;
  // What the strict trace couldn't trace, and whether it held the check (DECISIONS.md 768, 909): counts in the log, the figures in the run folder.
  const shadowFor = checkedOne ?? checkedPulse;
  const kept = keptStrictShadow(dir, runId, shadowFor?.strictShadow, log, shadowFor ? { masks: shadowFor.masks, held: shadowFor.held } : undefined, now().toISOString());
  return { checkedOne, checkedPulse, shadowRecord: kept.record, shadowNotKept: kept.notKept };
}

/** The run folder's not-figures (DECISIONS.md 773), or none: a missing or unreadable file makes the strict trace count more, and so holds the check rather than shows it (909). */
export function notFiguresOf(dir: string): NotFigures {
  try {
    const path = join(dir, NOT_FIGURES_FILE);
    if (!existsSync(path)) return {};
    const span = z.object({ start: z.number().int().nonnegative(), end: z.number().int().positive() });
    const parsed = z.record(z.string(), z.array(z.object({ sentence: z.string(), spans: z.array(span) }))).safeParse(JSON.parse(readFileSync(path, "utf8")));
    return parsed.success ? parsed.data : {};
  } catch {
    return {};
  }
}

/** The run folder's named values (DECISIONS.md 768), or none: a missing or unreadable file makes the strict trace count more, and so holds the check rather than shows it (909). */
export function namedValuesOf(dir: string): NamedValues {
  try {
    const path = join(dir, NAMED_VALUES_FILE);
    if (!existsSync(path)) return {};
    const parsed = z.record(z.string(), z.record(z.string(), z.number())).safeParse(JSON.parse(readFileSync(path, "utf8")));
    return parsed.success ? parsed.data : {};
  } catch {
    return {};
  }
}

/**
 * The strict trace's counts as one log line, and its figures in the run folder's
 * strict-shadow.json (DECISIONS.md 768, 909): never the digest, never shown. A
 * trace that failed is logged once, by the error's name, and has held the check
 * already (checkedDigest); nothing here changes a hold or a release. Gives back
 * the run row's record (812), made from the same summary as the lines: the
 * counts once the lines are said, or the failure's word as the line gives it;
 * null where no trace was worked out (a consultant-led run).
 */
export function keepStrictShadow(dir: string, runId: string, shadow: CheckedDigest["strictShadow"], log: (line: string) => void, current?: { masks: number; held: string | null }, at: string = new Date().toISOString()): StrictShadowAtRun | null {
  return keptStrictShadow(dir, runId, shadow, log, current, at).record;
}

/**
 * As keepStrictShadow, and why a trace that was worked out has no record: its
 * counts couldn't be made into one, or couldn't be kept (909 review). The trace
 * itself held nothing then (strictFailed 0), so the row goes without a record
 * rather than one that says the trace failed, and the line says the record's
 * reason beside the decision, never "held".
 */
export function keptStrictShadow(dir: string, runId: string, shadow: CheckedDigest["strictShadow"], log: (line: string) => void, current?: { masks: number; held: string | null }, at: string = new Date().toISOString()): { record: StrictShadowAtRun | null; notKept: string | null } {
  if (!shadow) return { record: null, notKept: null };
  let record: StrictShadowAtRun | null = null;
  try {
    if (!shadow.ok) {
      const failed = shadowFailedWord(shadow.failed);
      record = StrictShadowAtRun.parse({ version: 1, at, failed });
      log(`Run ${runId}: Strict trace: couldn't be worked out (${failed}); held: yes.`);
      rmSync(join(dir, STRICT_SHADOW_FILE), { force: true });
      return { record, notKept: null };
    }
    const summary = shadowSummary(shadow.shadow, current);
    for (const line of linesOf(runId, summary)) log(line);
    // Checked against the schema the console reads; one it couldn't read is said below as the failure it is.
    const parsed = StrictShadowAtRun.safeParse({ version: 1, at, ...summary });
    if (parsed.success) record = parsed.data;
    writeFileSync(join(dir, STRICT_SHADOW_FILE), `${JSON.stringify(shadow.shadow, null, 2)}\n`, { mode: 0o600 });
    if (!parsed.success) {
      log(`Run ${runId}: the strict trace couldn't be recorded on the run (invalid), so its row goes without it; the hold or release stands.`);
      return { record: null, notKept: "invalid" };
    }
  } catch (err) {
    // An earlier delivery's file never stands in for this one's.
    try {
      rmSync(join(dir, STRICT_SHADOW_FILE), { force: true });
    } catch {
      // Nothing more to do: the log says it wasn't kept.
    }
    const failed = shadowFailedWord(err instanceof Error ? err.name : typeof err);
    log(`Run ${runId}: the strict trace couldn't be kept (${failed}), so the run folder goes without it; the hold or release stands.`);
    // Counts already said in the log stay the record; otherwise none, and the reason the line gives.
    return record ? { record, notKept: null } : { record: null, notKept: failed };
  }
  return { record, notKept: null };
}

/**
 * The strict trace's record on the run's row (DECISIONS.md 812), raced against the
 * same timer as the worker's own row. A courtesy: never throws, and a store
 * without the column says so itself and the run goes on.
 */
async function noteStrictShadow(runId: string, record: StrictShadowAtRun | null, deps: WorkerDeps): Promise<void> {
  if (!record || !deps.store.recordRunStrictShadow) return;
  const log = deps.log ?? (() => {});
  let timer: ReturnType<typeof setTimeout> | undefined;
  const limit = deps.deliveryWriteMs ?? DELIVERY_WRITE_MS;
  const timedOut = new Promise<"timeout">((resolve) => {
    timer = setTimeout(() => resolve("timeout"), limit);
  });
  try {
    const write = deps.store.recordRunStrictShadow(runId, record);
    write.catch(() => {});
    if ((await Promise.race([write, timedOut])) === "timeout") log(`Run ${runId}'s record of the strict trace wasn't saved within ${limit / 1000} seconds, so the run went on without it.`);
  } catch {
    // Only our own words: the error's text could name a value.
    log(`Run ${runId}'s record of the strict trace couldn't be saved, so the run went on without it.`);
  } finally {
    clearTimeout(timer);
  }
}

/**
 * A log line for each section about to be stored that cites a finding, metric
 * or manual step its own run doesn't hold (DECISIONS.md 643). Never a refusal:
 * a dangling citation mustn't cost a run its results. Only counts and metric
 * ids, which the engine names, are logged: never a section's text.
 */
export function danglingCitations(runId: string, sections: ReportSection[], output: { findings: Array<{ id: string }>; metrics: Array<{ id: string }>; manualSteps: Array<{ id: string }> }): string[] {
  const has = (rows: Array<{ id: string }>) => new Set(rows.map((r) => r.id));
  const [findings, metrics, steps] = [has(output.findings), has(output.metrics), has(output.manualSteps)];
  return sections.flatMap((s) => {
    const lost = { findings: s.findingIds.filter((id) => !findings.has(id)), metrics: s.metricIds.filter((id) => !metrics.has(id)), steps: s.manualStepIds.filter((id) => !steps.has(id)) };
    const count = lost.findings.length + lost.metrics.length + lost.steps.length;
    if (count === 0) return [];
    const parts = [lost.findings.length ? `${lost.findings.length} finding${lost.findings.length === 1 ? "" : "s"}` : "", lost.metrics.length ? `${lost.metrics.length} metric${lost.metrics.length === 1 ? "" : "s"} (${lost.metrics.join(", ")})` : "", lost.steps.length ? `${lost.steps.length} manual step${lost.steps.length === 1 ? "" : "s"}` : ""].filter(Boolean);
    return [`Run ${runId}: section ${s.output}:${s.key} cites ${count} ${count === 1 ? "id" : "ids"} not in the run, kept as they are: ${parts.join(", ")}.`];
  });
}

/**
 * A run's digest (DECISIONS.md 632), or null: one that can't be made never
 * costs the run its results or its documents. Logged by the error's class
 * alone, since its message could quote the report's text.
 */
export function digestOf(runId: string, make: () => RunDigest, log: (line: string) => void): RunDigest | null {
  try {
    return make();
  } catch (err) {
    log(`Run ${runId}'s digest couldn't be made (${err instanceof Error ? err.name : "error"}), so the connector has none for it.`);
    return null;
  }
}

/** Deletes the Apex code kept for Claude's summaries, and any summaries made from it. Logs a sentence, never a path. */
function forgetApexSource(dir: string, runId: string, log: (line: string) => void): void {
  try {
    for (const name of [APEX_SOURCE_FILE, SUMMARIES_PARTIAL_FILE]) rmSync(join(dir, name), { force: true });
  } catch {
    log(`The Apex code kept for run ${runId}'s summaries couldn't be deleted. The retention sweep deletes it within seven days.`);
  }
}

/**
 * Claude's summaries for the console to hold until a person decides them
 * (DECISIONS.md 494), from handbook-summaries.json as it is once the summaries
 * have run: this delivery's, or an earlier one's when the code was gone
 * before this one asked. None from a file with no summaries in it, since a
 * row of nothing would hold the release for a decision about nothing. A file
 * that doesn't parse is logged without a word of it, and not sent.
 */
function summariesOf(dir: string, runId: string, log: (line: string) => void): SummariesToSave | null {
  const path = join(dir, SUMMARIES_FILE);
  if (!existsSync(path)) return null;
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(path, "utf8"));
  } catch {
    raw = null;
  }
  const parsed = HandbookSummaries.safeParse(raw);
  if (!parsed.success) {
    log(`Run ${runId}'s file of Claude's summaries didn't parse, so the console gets none of them.`);
    return null;
  }
  if (parsed.data.items.length === 0) return null;
  const { model, madeAt, items, leftOut } = parsed.data;
  return { model, madeAt, items, leftOut };
}

/** The most of complexity.json the worker sends. Seven components of a few counts each is a few kilobytes. */
export const COMPLEXITY_MAX_BYTES = 256 * 1024;

/**
 * The org's complexity for the console (DECISIONS.md 614), read before a scan's
 * folder is deleted, as the inventory is. None from a run without the file, or
 * one that doesn't parse, is too big or doesn't fit its shape: the results save
 * without it, and the log says which, never quoting the file.
 */
export function complexityOf(dir: string, log: (line: string) => void): Complexity | null {
  const path = join(dir, COMPLEXITY_FILE);
  if (!existsSync(path)) return null;
  let text: string;
  let raw: unknown;
  try {
    text = readFileSync(path, "utf8");
    raw = JSON.parse(text);
  } catch {
    log("The run's complexity.json didn't parse, so the console gets no complexity score.");
    return null;
  }
  if (Buffer.byteLength(text, "utf8") >= COMPLEXITY_MAX_BYTES) {
    log("The run's complexity.json is larger than the worker sends, so the console gets no complexity score.");
    return null;
  }
  const parsed = Complexity.safeParse(raw);
  if (!parsed.success || holdsNul(parsed.data)) {
    log("The run's complexity.json doesn't fit the complexity score's shape, so the console gets no complexity score.");
    return null;
  }
  return parsed.data;
}

/** The most of facts.json the worker sends. A real one is a few kilobytes; more means the step changed. */
export const FACTS_FILE_MAX_BYTES = 256 * 1024;

/** The longest detail the console keeps. A fact that couldn't be checked carries Salesforce's error text, which has no limit of its own. */
export const FACTS_DETAIL_MAX = 1000;

const ASSUMED_IDS = new Set(ASSUMPTIONS.map((a) => a.id));

// What the console reads the file back through, blackcloud-next
// lib/health-check/run-facts.ts (`FactsFile`). It reads the whole file as null
// if any one value breaks a cap, so the worker checks the same caps first and
// keeps to the summary rather than store a file the run page can't show. Change
// the two together.
const ConsoleName = z.string().regex(/^[a-z0-9][a-z0-9._-]*$/);
const ConsoleCount = z.number().int().nonnegative();
export const ConsoleFactsFile = z
  .object({
    version: z.number().int().positive(),
    checkedAt: Timestamp,
    apiVersion: z.string().min(1).max(20),
    connectionKind: ConsoleName.max(40),
    calls: ConsoleCount,
    facts: z
      .array(
        z.object({
          id: ConsoleName.max(100),
          question: ConsoleName.max(100),
          covers: z.enum(["whole", "part"]),
          says: z.string().min(1).max(500),
          outcome: z.enum(["confirmed", "contradicted", "open", "not_checked"]),
          // The console's figure, not FACTS_DETAIL_MAX, so a change to the cut can't move the check with it.
          detail: z.string().max(1000),
          observed: z
            .record(z.string().min(1).max(200), z.union([z.boolean(), z.string().max(100), z.null()]))
            .refine((o) => Object.keys(o).length <= 50),
          affects: z.array(ConsoleName.max(100)).max(50),
        }),
      )
      .max(100),
  })
  .refine((f) => new Set(f.facts.map((x) => x.id)).size === f.facts.length);

/**
 * A detail as sent: on one line, with no control character, and cut inside the
 * console's limit with an ellipsis. Postgres's jsonb can't hold U+0000, and a
 * failed insert there rolls back the whole run's results, not only the facts.
 */
function sentDetail(detail: string): string {
  const line = detail.replace(/[\u0000-\u001F\u007F-\u009F]/g, " ").replace(/\s+/g, " ").trim();
  if (line.length <= FACTS_DETAIL_MAX) return line;
  let cut = line.slice(0, FACTS_DETAIL_MAX - 1);
  // Never half an emoji: a lone surrogate isn't valid in the console's jsonb.
  if (/[\uD800-\uDBFF]$/.test(cut)) cut = cut.slice(0, -1);
  return `${cut}…`;
}

/**
 * The facts step's summary for the console, scans included, read before a
 * scan's folder is deleted, and beside it the whole file (DECISIONS.md 433). A
 * run with no facts.json, or one that doesn't parse, sends neither: the findings
 * already say what each check could measure. The file goes only while it is
 * what decision 288 describes, the facts we assume and nothing else, so one
 * naming a fact we don't assume, or too big to be only those, keeps to the
 * summary. Each detail is sent on one line and cut to what the console keeps,
 * so one long error from Salesforce doesn't lose every fact; facts.json on disk
 * keeps it whole. A file that still doesn't fit the console's caps keeps to the
 * summary too. The log line says which check failed and never quotes the file.
 */
export function factsOf(dir: string, log: (line: string) => void): { summary: FactsReport | null; file: FactsFile | null } {
  const path = join(dir, FACTS_FILE);
  if (!existsSync(path)) return { summary: null, file: null };
  let raw: unknown;
  try {
    raw = JSON.parse(readFileSync(path, "utf8"));
  } catch {
    raw = null;
  }
  const parsed = FactsFile.safeParse(raw);
  if (!parsed.success) {
    log("The run's facts.json didn't parse, so the console gets no facts summary or file.");
    return { summary: null, file: null };
  }
  const summary = factsReport(parsed.data);
  // Parsing dropped any key the schema doesn't name, so with the details cut this is the file as sent.
  const file: FactsFile = { ...parsed.data, facts: parsed.data.facts.map((f) => ({ ...f, detail: sentDetail(f.detail) })) };
  if (file.facts.some((f) => !ASSUMED_IDS.has(f.id))) {
    log("The run's facts.json names a fact we don't assume, so the console gets the facts summary but not the file.");
    return { summary, file: null };
  }
  if (Buffer.byteLength(JSON.stringify(file), "utf8") >= FACTS_FILE_MAX_BYTES) {
    log("The run's facts.json is larger than the worker sends, so the console gets the facts summary but not the file.");
    return { summary, file: null };
  }
  // Only the detail carries Salesforce's text, so a NUL anywhere else means the step changed: refuse rather than mend.
  if (!ConsoleFactsFile.safeParse(file).success || holdsNul(file)) {
    log("The run's facts.json doesn't fit the console's shape for it, so the console gets the facts summary but not the file.");
    return { summary, file: null };
  }
  return { summary, file };
}

/** Whether any string in the value, or any object key, holds U+0000, which Postgres's jsonb refuses. */
function holdsNul(value: unknown): boolean {
  if (typeof value === "string") return value.includes("\u0000");
  if (Array.isArray(value)) return value.some(holdsNul);
  if (value && typeof value === "object") return Object.entries(value).some(([k, v]) => k.includes("\u0000") || holdsNul(v));
  return false;
}

/**
 * A monthly pulse, once its findings are saved: what changed since its baseline,
 * for the console to show. Unlike a scan, it keeps its run folder, because the
 * next pulse compares against it, and its connection, because an Ongoing
 * customer stays connected. Retention deletes the folder in time (DECISIONS.md
 * 136). A failure here is logged, as a scan's is.
 */
async function finishPulse(runId: string, dir: string, deps: WorkerDeps, at: string, log: (line: string) => void, served?: RunDigest): Promise<void> {
  try {
    // loadRun reads the baseline from the folder beside this one, if it's there and readable.
    // The earlier folder's corrections as they stand: a pulse is built once, here, and never printed (DECISIONS.md 528).
    const result = pulseResultOf(runId, dir, log, served);
    await deps.store.savePulseResult(runId, result, at, served ? { gated: true } : {});
    log(`Pulse ${runId}'s result is ready${result.baselineRunId ? `, against ${result.baselineRunId}` : ", with no baseline we could read"}.`);
  } catch (err) {
    log(`Pulse ${runId}'s result couldn't be saved: ${safeReason(err)}`);
  }
}

/** A pulse's result from its folder; an automatic customer's lists only the titles its checked digest serves, as it serves them (746). Throws. */
function pulseResultOf(runId: string, dir: string, log: (line: string) => void, served?: RunDigest): PulseResult {
  // loadRun reads the baseline from the folder beside this one, if it's there and readable.
  // The earlier folder's corrections as they stand: a pulse is built once, here, and never printed (DECISIONS.md 528).
  const { input, baselineRowsUnread, pseudonyms } = loadRun(dir, { baselineRows: "live" });
  if (baselineRowsUnread) log(`Pulse ${runId}: ${BASELINE_ROWS_UNREAD}`);
  const report = buildReport(input);
  // The baseline is read as its documents showed it, where that can still be carried (DECISIONS.md 522).
  if (report.baselineRefused) log(`Pulse ${runId}: ${baselineRefusedSummary(report.baselineRefused)}`);
  keepRuleChanges(dir, report.progress?.carried);
  return served ? buildPulseResult(report, servedPulseTitle(served, pseudonyms)) : buildPulseResult(report);
}

/**
 * A held pulse's would-be result, kept for a person's Show (746), only when every hold is one a person may Show past:
 * its digest passed the check, so what would be shown is vouched for. Never for no_digest or digest_held.
 */
export function keptFor(d: Extract<PulseDecision, { kind: "hold" }>, dir: string, runId: string, log: (line: string) => void, madeAt: string): { kept?: { madeAt: string; result: PulseResult } } {
  const kinds = [d.reason, ...d.also.map((a) => a.kind)];
  if (!d.digest || !kinds.every((k) => SHOWABLE_PULSE_HOLDS.includes(k))) return {};
  try {
    return { kept: { madeAt, result: pulseResultOf(runId, dir, log, d.digest) } };
  } catch (err) {
    log(`Pulse ${runId}'s result couldn't be kept for a person to show, so only Run again can follow its hold: ${safeReason(err)}`);
    return {};
  }
}

/**
 * A free scan, once its findings are saved: the teaser for the prospect, and
 * its folder deleted. Its connection is given back once the job returns, as
 * on every other end of a scan (DECISIONS.md 652). A failure here is logged;
 * the console shows "working on it" until the row exists.
 */
async function finishScan(runId: string, dir: string, deps: WorkerDeps, at: string, log: (line: string) => void): Promise<void> {
  try {
    const { input } = loadRun(dir);
    // The org's counts come from the complexity score, which has checked each was read whole
    // (DECISIONS.md 623). Silent here: the results' own save has already logged any fault in the file.
    await deps.store.saveScanResult(runId, buildScanResult(buildReport(input), heldCounts(complexityOf(dir, () => {}))), at);
    log(`Scan ${runId}'s result is ready.`);
  } catch (err) {
    log(`Scan ${runId}'s result couldn't be saved: ${safeReason(err)}`);
  }
  // Nothing of a prospect's org stays on the worker: the teaser is all a scan keeps,
  // and the privacy notice promises it. A failed teaser leaves "the scan failed" to show.
  try {
    deleteRunFolder(dir, runId);
    log(`Scan ${runId}'s run folder is deleted.`);
  } catch (err) {
    log(`Scan ${runId}'s run folder couldn't be deleted: ${safeReason(err)}`);
  }
}
