import type { Finding, Metric, NotMeasurableKind, Run, Score } from "../schemas/index.ts";
import { findingId } from "../engine/evaluate.ts";
import type { OverallScore } from "../domains/scoring.ts";
import type { ValueModel } from "../value/model.ts";
import { apiLimitsExtractor } from "../extract/integrations.ts";
import { UNSCORED_RULES, unscoredVersion } from "../domains/scoring.ts";
import { changedAcross, foundByStricter, issueUnder, passedOnlyByChange, passedUnder, wentBack } from "../engine/loosened.ts";
import { said, type Said } from "../engine/org-words.ts";
import { moneyUnits } from "../render/format.ts";
import { attributionFigures, attributionNote, type Attribution } from "./attribution.ts";

// The re-check (roadmap Stage 5): what changed since the first health check.
// Checks are lined up by rule, not by finding, because a rule can raise one
// finding per segment and the segments move. A rule that found something then
// is fixed only if it ran now and passed; if it couldn't be measured now, we
// say we can't tell rather than claim it.

/**
 * `notMeasurableKind` is set only on a change we can't tell about, when this
 * run's check couldn't be measured and said why (DECISIONS.md 627): one kind
 * for all its findings, or unreadable where they differ. Optional, so a
 * comparison stored before it reads as before.
 */
export type RuleChange = { ruleId: string; title: string; findingIds: string[]; notMeasurableKind?: NotMeasurableKind };

export type Progress = {
  baselineRunId: string;
  baselineAsOf: string;
  score: { before: number | null; after: number | null };
  /**
   * What fixing the issues is worth, expected, then and now. Absent when the two runs' amounts aren't in the same
   * currency (KAN-41: plain numbers then, a currency the customer named now, with hours priced only now), so no change
   * in money is said that is only a change of unit.
   */
  worth?: { before: number; after: number };
  fixed: RuleChange[];
  remaining: RuleChange[];
  added: RuleChange[];
  unknown: RuleChange[];
  /**
   * Rules with an issue now that the earlier run never checked (no issue or pass
   * there), listed apart so they don't read as the org getting worse
   * (DECISIONS.md 673). Only PMD's groups take this path, and a rule the earlier
   * run couldn't measure for want of which closed stages are lost (756), a rule
   * with no finding there that it didn't list as run (779), and an issue that
   * would otherwise be new under a rule every earlier reading of which was not
   * measurable (809). Optional, so a comparison stored before it reads as before.
   */
  newlyMeasured?: RuleChange[];
  /**
   * The rules in newlyMeasured whose every earlier finding was not measurable: the earlier run ran the check and
   * couldn't make it, so what it finds now is found for the first time, never new (DECISIONS.md 809), told by the
   * earlier readings' status, never their words. The note then says we could check them for the first time, and the
   * raw notes list them under a heading of their own. Set wherever newlyMeasured is, empty where none is of that kind.
   * Absent on a comparison made before 809: the note and the raw notes are then as they were.
   */
  unmeasuredBefore?: string[];
  /**
   * Issues the earlier run raised that pass now only because we loosened the rule
   * since (DECISIONS.md 732): out of every count, said once. Optional, so a
   * comparison stored before it reads as before.
   */
  ruleChanged?: RuleChange[];
  /**
   * The rules in ruleChanged whose later reading is a version shown and not scored (UNSCORED_VERSIONS, 778), told by
   * that reading's rule and version, never its words (DECISIONS.md 806): the note then says nothing of passing, and
   * the raw notes list them under a heading of their own. Set wherever ruleChanged is, empty where none is of that
   * kind. Absent on a comparison made before 806, which can't say which kind each is: the note then takes the form
   * true of both, and the raw notes list them as they did.
   */
  changedUnscored?: string[];
  /**
   * Rules with an issue now that the earlier run passed, found only because we
   * tightened the rule since (DECISIONS.md 754): open, so in the open count, the
   * score, the plan and the value, but never new; said once. Only when there are any.
   */
  stricter?: RuleChange[];
  /**
   * Rules with an issue now that the earlier run passed under a NEWER version: the older check came back (a worker
   * switch turned off again, DECISIONS.md 777), so nothing shows the org got worse. Open (in the open count, the score,
   * the plan and the value) and never new, with nothing said: no note, since no sentence has been approved for it and
   * "stricter" would be untrue. Only when there are any.
   */
  changedBack?: RuleChange[];
  /**
   * Issues the earlier run raised under a rule this run didn't run at all (a switch turned off, a module or step not
   * run): open issues this run didn't look at, in no count of fixed, new, still open or can't tell, whose reason
   * ("couldn't be measured") would be untrue (DECISIONS.md 779). Listed apart under the portal's own heading, "Not
   * checked this time" (780), approved by the owner on 27 November 2026. Only when there are any.
   */
  notRunNow?: RuleChange[];
  /**
   * By rule, the version of the issue each pass in ruleChanged stands apart from,
   * and for a rule this run didn't check that the baseline carried, the baseline's:
   * kept in the run folder, so the next comparison can go on from it (DECISIONS.md
   * 732). Only when there are any.
   */
  carried?: Record<string, number>;
  areas: Array<{ domain: string; before: number | null; after: number | null }>;
  /**
   * The areas the owner's approved score-moved note is true of (DECISIONS.md 780), each with a note of its own (786), set
   * by buildReport only where a note prints, so the slide and the number check count the same notes (782). Absent
   * otherwise, and on a comparison stored before it.
   */
  unscoredMoves?: string[];
  /**
   * Which form of the approved sentence that our checks changed prints (DECISIONS.md 786), set by buildReport only
   * where the two runs' rule set versions are both known and differ and a pair the pages show moved, so every page
   * and the slide's room read one value. Absent otherwise.
   */
  checksChanged?: ChecksChanged;
  /** Storage then and now (DECISIONS.md 500). Null when this run has no storage finding, so nothing is said. */
  storage: StorageProgress | null;
  /**
   * What moved the score, split into fixes, new issues and the rest (DECISIONS.md 865), set by buildReport on every
   * comparison it makes. Optional, so a comparison made before it reads, prints and is checked as before.
   */
  attribution?: Attribution;
};

export type StorageReading = { used: number; max: number };
/** One kind of storage, read by both runs. The average is set only for a rise over 30 days or more that comes to 1 MB or more. */
export type StorageChange = { label: string; then: StorageReading; now: StorageReading; days: number; average: number | null };
export type StorageNotCompared = "not_read_then" | "unreadable_now" | "unreadable_then" | "not_alike";
export type StorageProgress = { compared: StorageChange[] } | { notCompared: StorageNotCompared };

/** `limitsReadAt` is when the run's `api-limits` step finished: when its storage was read. */
export type ProgressSide = {
  runId: string;
  asOf: string;
  findings: Finding[];
  scores: Score[];
  overall: OverallScore;
  value: ValueModel;
  limitsReadAt: string | null;
  /** The run's own API calls, for judging a loosened rule's pass against its old line (DECISIONS.md 732). */
  ownCalls?: number;
  /**
   * The baseline's only: by rule, the version of the issue each of its passes
   * still stood apart from (RULE_CHANGES_FILE in its folder, DECISIONS.md 732):
   * passing only because we loosened the rule since that issue.
   */
  carried?: Readonly<Record<string, number>>;
  /** The baseline's metrics, to know which an issue now rests on that it couldn't measure then (DECISIONS.md 756). Optional: absent, as before. */
  metrics?: Metric[];
  /** The findings as the rules read them, before a rep's token is taken off for the team (narrative/select.ts): only to find an issue's own segment by its id (756). */
  asRead?: Finding[];
  /**
   * The current run's only: whether code checks its digest (an automatic run, or a gated pulse). Only then is a check
   * unmeasured earlier for want of the closed stages' meaning set apart as checked for the first time (756); a
   * consultant-led re-check compares as before 756, which is the owner's open decision.
   */
  checkedByCode?: boolean;
  /**
   * The baseline's only: the rules its analysis ran (its rules.json, DECISIONS.md 718), or absent for a run made before
   * the list. A rule with no finding there that it didn't list as run, or any rule with no finding where there is no
   * list, was not checked then, so an issue under it now is checked for the first time, never new (779).
   */
  rulesRun?: readonly string[];
};

const byRule = (findings: Finding[]): Map<string, Finding[]> => {
  const map = new Map<string, Finding[]>();
  for (const f of findings) map.set(f.ruleId, [...(map.get(f.ruleId) ?? []), f]);
  return map;
};

const change = (ruleId: string, findings: Finding[]): RuleChange => ({ ruleId, title: findings[0]!.title, findingIds: findings.map((f) => f.id) });

function kindNow(findings: Finding[]): { notMeasurableKind?: NotMeasurableKind } {
  const kinds = new Set(findings.filter((f) => f.status === "not_measurable").map((f) => f.notMeasurableKind));
  if (kinds.size === 0 || kinds.has(undefined)) return {};
  return { notMeasurableKind: kinds.size === 1 ? [...kinds][0]! : "unreadable" };
}

/** The rules a re-check reads as newly measured when the earlier run didn't check them: PMD's groups (DECISIONS.md 673). */
const MEASURED_LATER = UNSCORED_RULES;

/**
 * A rule the earlier run couldn't measure only because nobody had said which
 * closed stages are lost and which no decision (DECISIONS.md 756): once the
 * customer says, or we read it from the stages' names, what it finds is found
 * with nothing earlier to compare, as the portal says, never new.
 */
const UNSPLIT_THEN = /^Salesforce's setting can't tell lost from no decision for:/;
/** Whether the earlier run held findings for a rule and every one was not measurable, for any reason, at any version (DECISIONS.md 809). */
const allUnmeasured = (then: Finding[]): boolean => then.length > 0 && then.every((f) => f.status === "not_measurable");
const unsplitThen = (then: Finding[]): boolean =>
  then.length > 0 && then.every((f) => f.status === "not_measurable") && then.some((f) => UNSPLIT_THEN.test(f.notMeasurableReason ?? ""));

/**
 * The metrics the earlier run couldn't measure for that same reason (DECISIONS.md 756), and whether an issue now
 * rests on one: an issue a rule keys by a metric's id and its segment ("<metric>:<dimension>:<segment>", as
 * pipe.segment-divergence does) whose id is that key's. Such an issue is found where nothing could be read before:
 * checked for the first time, never new, though the rule passed then on its other figures.
 */
const unsplitMetrics = (metrics: Metric[] | undefined): string[] =>
  (metrics ?? []).filter((m) => m.status === "not_measurable" && UNSPLIT_THEN.test(m.reason)).map((m) => m.id);
const restsOnUnmeasured = (f: Finding, metricIds: string[], asRead: ReadonlyMap<string, Finding>): boolean =>
  metricIds.some((m) => (asRead.get(f.id) ?? f).subjects.some((s) => findingId(f.ruleId, `${m}:${s.type}:${s.label}`) === f.id));

/**
 * Whether a pass for one of PMD's groups can be called fixed (DECISIONS.md 673,
 * fix round 1): only when this run's PMD read at least as many classes and at
 * least as many triggers as the earlier run's did, both as the findings' facts
 * record them, and nothing was left out because our own scan now names that
 * code. Reading less, a fact missing, or findings now under our own check is
 * "can't tell", never fixed.
 */
function fixedAsRead(then: Finding[], now: Finding[]): boolean {
  const pass = now.find((f) => f.status === "passed");
  const before = then[0];
  if (!pass || !before) return false;
  const read = (f: Finding, k: "readClasses" | "readTriggers"): number | undefined => f.facts[k];
  for (const k of ["readClasses", "readTriggers"] as const) {
    const [a, b] = [read(before, k), read(pass, k)];
    if (a === undefined || b === undefined || b < a) return false;
  }
  return (pass.facts.alreadyListed ?? 0) === 0;
}

/**
 * Whether a rule's issues now, after the earlier run passed it, were found only
 * because we tightened the rule since (DECISIONS.md 754): the earlier run passed
 * every reading it made of the rule (a segment it couldn't measure then has no pass
 * to stand on, so its issue now is new), every pass then and every issue now are
 * across a tightening from the pass's version, and no issue's reading is shown
 * raised under it. One issue the old line would also raise is new.
 */
function foundByStricterCheck(then: Finding[], issues: Finding[], ruleId: string, ownCalls: number | undefined): boolean {
  return then.length > 0 && then.every((p) => p.status === "passed" && issues.every((i) => foundByStricter(ruleId, p.ruleVersion, i.ruleVersion, passedUnder(i, ownCalls))));
}

/**
 * Whether an issue kept apart under `version` was kept apart only because a later run went back to an older version,
 * and this run reads the rule at the same version as its baseline: two runs alike, so nothing is carried.
 */
function sameOlderVersion(version: number, then: Finding[], nowFindings: Finding[]): boolean {
  const pass = nowFindings.find((f) => f.status === "passed");
  return pass !== undefined && wentBack(version, pass.ruleVersion) && then.length > 0 && then.every((f) => f.ruleVersion === pass.ruleVersion);
}

/** The run folder's file that keeps a comparison's `carried` for the next one (DECISIONS.md 732). */
export const RULE_CHANGES_FILE = "rule-changes.json";

/**
 * Whether a rule's pass now passed only because the rule changed since the
 * earlier issue (DECISIONS.md 732, replacing 726's case for int.api-usage):
 * every earlier issue was raised under a version a later one loosened, and this
 * run's reading would still have been an issue under it. Not fixed, still open,
 * new or can't tell: listed apart once.
 */
function passedOnlyByRuleChange(issueVersions: number[], ruleId: string, nowFindings: Finding[], ownCalls: number | undefined): boolean {
  const pass = nowFindings.find((f) => f.status === "passed");
  if (!pass) return false;
  const under = issueUnder(pass, ownCalls);
  return issueVersions.length > 0 && issueVersions.every((v) => passedOnlyByChange(ruleId, v, pass.ruleVersion, under));
}

export function compareWithBaseline(baseline: ProgressSide, current: ProgressSide): Progress {
  const before = byRule(baseline.findings);
  const now = byRule(current.findings);
  const fixed: RuleChange[] = [];
  const remaining: RuleChange[] = [];
  const added: RuleChange[] = [];
  const unknown: RuleChange[] = [];
  const newlyMeasured: RuleChange[] = [];
  const ruleChanged: RuleChange[] = [];
  const stricter: RuleChange[] = [];
  const changedBack: RuleChange[] = [];
  const notRunNow: RuleChange[] = [];
  const carried: Record<string, number> = {};
  const carriedThen = baseline.carried ?? {};
  // An issue standing apart in the baseline (DECISIONS.md 732): the baseline passed it only because we loosened the
  // rule. Still apart while every pass is; fixed at a pass the old line would pass too; raised again, still open, not
  // new; not checked, it stays apart.
  for (const [ruleId, version] of Object.entries(carriedThen)) {
    if ((before.get(ruleId) ?? []).some((f) => f.status === "issue")) continue;
    const nowFindings = now.get(ruleId) ?? [];
    const nowIssues = nowFindings.filter((f) => f.status === "issue");
    if (nowIssues.length) remaining.push(change(ruleId, nowIssues));
    else if (!nowFindings.some((f) => f.status === "passed")) carried[ruleId] = version;
    // Apart because the check went back to an older version (DECISIONS.md 777): once this run and its baseline read
    // the rule at the same version, the ordinary comparison applies, and a pass after a pass says nothing.
    else if (sameOlderVersion(version, before.get(ruleId) ?? [], nowFindings)) continue;
    else if (passedOnlyByRuleChange([version], ruleId, nowFindings, current.ownCalls)) {
      ruleChanged.push(change(ruleId, nowFindings));
      carried[ruleId] = version;
    } else fixed.push(change(ruleId, nowFindings));
  }
  for (const [ruleId, then] of before) {
    const thenIssues = then.filter((f) => f.status === "issue");
    if (thenIssues.length === 0) continue;
    const nowFindings = now.get(ruleId) ?? [];
    // PMD's groups exist only on a run that had its step: a pulse, or a run
    // without it, says nothing of them, never "can't tell" (DECISIONS.md 673).
    if (MEASURED_LATER.has(ruleId) && nowFindings.length === 0) continue;
    // Any other rule this run didn't run: nothing said, never "can't tell" (DECISIONS.md 779). Every rule a run runs
    // has a finding (718), so no finding is not run.
    if (nowFindings.length === 0) {
      notRunNow.push(change(ruleId, thenIssues));
      continue;
    }
    const nowIssues = nowFindings.filter((f) => f.status === "issue");
    // Passed now across a version declared as changed (CHANGED, DECISIONS.md 778): "we changed how we check", this once,
    // and nothing carried, so the next run at the same version compares as any.
    const passNow = nowFindings.find((f) => f.status === "passed");
    if (!nowIssues.length && passNow && thenIssues.every((f) => changedAcross(ruleId, f.ruleVersion, passNow.ruleVersion))) {
      ruleChanged.push(change(ruleId, thenIssues));
      continue;
    }
    if (!nowIssues.length && passedOnlyByRuleChange(thenIssues.map((f) => f.ruleVersion), ruleId, nowFindings, current.ownCalls)) {
      ruleChanged.push(change(ruleId, thenIssues));
      carried[ruleId] = Math.min(...thenIssues.map((f) => f.ruleVersion));
      continue;
    }
    if (nowIssues.length) remaining.push(change(ruleId, nowIssues));
    else if (nowFindings.some((f) => f.status === "passed") && (!MEASURED_LATER.has(ruleId) || fixedAsRead(thenIssues, nowFindings))) fixed.push(change(ruleId, thenIssues));
    else unknown.push({ ...change(ruleId, thenIssues), ...kindNow(nowFindings) });
  }
  const unmeasuredThen = current.checkedByCode === true ? unsplitMetrics(baseline.metrics) : [];
  const asRead = new Map((current.asRead ?? []).map((f) => [f.id, f]));
  for (const [ruleId, nowFindings] of now) {
    const raised = nowFindings.filter((f) => f.status === "issue");
    if (!raised.length) continue;
    const then = before.get(ruleId) ?? [];
    if (then.some((f) => f.status === "issue") || Object.hasOwn(carriedThen, ruleId)) continue;
    // A check the earlier run didn't make: checked for the first time, never new (DECISIONS.md 779), as the portal
    // decides it from the same lists (console 720). Without the baseline's list, no finding is not run (718).
    if (then.length === 0 && !baseline.rulesRun?.includes(ruleId)) {
      newlyMeasured.push(change(ruleId, raised));
      continue;
    }
    // Issues resting on a figure the earlier run couldn't measure for want of the closed stages' meaning (756) stand apart; the rest go on as before.
    const unlocked = unmeasuredThen.length ? raised.filter((f) => restsOnUnmeasured(f, unmeasuredThen, asRead)) : [];
    const unlockedChange = unlocked.length ? change(ruleId, unlocked) : null;
    if (unlockedChange) newlyMeasured.push(unlockedChange);
    const nowIssues = raised.filter((f) => !unlocked.includes(f));
    if (!nowIssues.length) continue;
    // A rule is listed once (DECISIONS.md 811): where its metric-keyed issues are already there, the rest join that
    // entry, every id in the order found, so the note, both headings and the pulse count it once.
    const firstTime = (issues: Finding[]): void => {
      if (unlockedChange) unlockedChange.findingIds = raised.filter((f) => unlocked.includes(f) || issues.includes(f)).map((f) => f.id);
      else newlyMeasured.push(change(ruleId, issues));
    };
    // New only if the earlier run checked the rule, as the portal's alerts decide (DECISIONS.md 661, 673).
    if ((MEASURED_LATER.has(ruleId) && !then.some((f) => f.status === "passed")) || (current.checkedByCode === true && unsplitThen(then))) firstTime(nowIssues);
    // Passed or unmeasured then, raised now across a version declared as changed (778): open, never new, nothing said.
    else if (then.length > 0 && then.every((p) => (p.status === "passed" || p.status === "not_measurable") && nowIssues.every((i) => changedAcross(ruleId, p.ruleVersion, i.ruleVersion)))) changedBack.push(change(ruleId, nowIssues));
    // Passed or unmeasured then under a newer version, raised now under an older one: the check came back, open, never
    // new, nothing said (DECISIONS.md 777, 779).
    else if (then.length > 0 && then.every((p) => (p.status === "passed" || p.status === "not_measurable") && nowIssues.every((i) => wentBack(p.ruleVersion, i.ruleVersion)))) changedBack.push(change(ruleId, nowIssues));
    // Passed then, raised now only because we tightened the rule since: open, never new (DECISIONS.md 754).
    else if (foundByStricterCheck(then, nowIssues, ruleId, current.ownCalls)) stricter.push(change(ruleId, nowIssues));
    // Every earlier reading not measurable: the earlier run ran the check and couldn't make it, so the issue is found
    // for the first time, never new, on every kind of run (DECISIONS.md 809). Last, so nothing already not new moves,
    // and a rule with any earlier issue or pass, even beside unmeasured segments, compares as before.
    else if (allUnmeasured(then)) firstTime(nowIssues);
    else added.push(change(ruleId, nowIssues));
  }
  const domains = [...new Set([...baseline.scores, ...current.scores].map((s) => s.domain))];
  const scoreOf = (scores: Score[], domain: string): number | null => {
    const s = scores.find((x) => x.domain === domain);
    return s?.status === "measured" ? s.score : null;
  };
  return {
    baselineRunId: baseline.runId,
    baselineAsOf: baseline.asOf,
    score: { before: baseline.overall.status === "measured" ? baseline.overall.score : null, after: current.overall.status === "measured" ? current.overall.score : null },
    ...(baseline.value.currency === current.value.currency ? { worth: { before: baseline.value.total.expected, after: current.value.total.expected } } : {}),
    fixed,
    remaining,
    added,
    unknown,
    // Only when there are some, so a comparison without them is as it was.
    // Which of them the earlier run ran and couldn't measure (DECISIONS.md 809), by its readings' status.
    ...(newlyMeasured.length ? { newlyMeasured, unmeasuredBefore: [...new Set(newlyMeasured.map((c) => c.ruleId).filter((id) => allUnmeasured(before.get(id) ?? [])))] } : {}),
    // Which of them this run reads at a version it shows and doesn't score (DECISIONS.md 806), by that reading's version.
    ...(ruleChanged.length ? { ruleChanged, changedUnscored: ruleChanged.filter((c) => (now.get(c.ruleId) ?? []).some((f) => f.status === "passed" && unscoredVersion(f))).map((c) => c.ruleId) } : {}),
    ...(stricter.length ? { stricter } : {}),
    ...(changedBack.length ? { changedBack } : {}),
    ...(notRunNow.length ? { notRunNow } : {}),
    ...(Object.keys(carried).length ? { carried } : {}),
    areas: domains.map((domain) => ({ domain, before: scoreOf(baseline.scores, domain), after: scoreOf(current.scores, domain) })).filter((a) => a.before !== null || a.after !== null),
    storage: compareStorage(baseline, current),
  };
}

// Storage growth (DECISIONS.md 500). The org keeps no history of its storage,
// but a re-check holds two readings of ours, so the change between them is
// measured, not estimated. No run-out date: two readings can't tell a steady
// rise from one data load.

export const STORAGE_RULE = "tech.storage-use";
/**
 * The rule's versions that read storage the same way: the same fact keys, used
 * as the allowance less what remains, in MB. Version 2 changed only how the
 * largest objects are named, and version 3 only how a kind past its allowance
 * is worded (DECISIONS.md 502). A reading from a version not on this list may
 * mean something else, so it isn't compared. Whoever raises the rule's version
 * decides whether it belongs here (a test fails until they do).
 */
export const STORAGE_READ_ALIKE: readonly number[] = [1, 2, 3];
const STORAGE_KINDS = [
  ["DataStorageMB", "Data storage"],
  ["FileStorageMB", "File storage"],
] as const;
/** An average is given over this many days, and only when the readings are at least this far apart. */
export const STORAGE_AVERAGE_DAYS = 30;
const DAY_MS = 86_400_000;

/**
 * When the run read its limits: the kept reading's own time where its folder has one
 * (DECISIONS.md 726), since a resumed run's step uses its first sitting's reading;
 * otherwise its `api-limits` step's finish. A reused checkpoint keeps the first one, as it keeps that connection's limits.
 */
export const limitsReadAt = (run: Run, kept?: string | null): string | null => kept ?? run.steps.find((s) => s.id === apiLimitsExtractor.id)?.finishedAt ?? null;

/** A kind's used and allowance figures, when both are whole MB and the allowance is above 0. */
function readingOf(f: Finding, key: string): StorageReading | null {
  const used = f.facts[`${key}Used`];
  const max = f.facts[`${key}Max`];
  if (used === undefined || max === undefined || !Number.isInteger(used) || !Number.isInteger(max) || used < 0 || max <= 0) return null;
  return { used, max };
}

function compareStorage(baseline: ProgressSide, current: ProgressSide): StorageProgress | null {
  const now = current.findings.find((f) => f.ruleId === STORAGE_RULE);
  if (!now) return null;
  const then = baseline.findings.find((f) => f.ruleId === STORAGE_RULE);
  if (!then) return { notCompared: "not_read_then" };
  if (now.status === "not_measurable") return { notCompared: "unreadable_now" };
  if (then.status === "not_measurable") return { notCompared: "unreadable_then" };
  const notAlike: StorageProgress = { notCompared: "not_alike" };
  if (![then, now].every((f) => (f.status === "issue" || f.status === "passed") && STORAGE_READ_ALIKE.includes(f.ruleVersion))) return notAlike;
  const from = Date.parse(baseline.limitsReadAt ?? "");
  const to = Date.parse(current.limitsReadAt ?? "");
  if (!Number.isFinite(from) || !Number.isFinite(to) || to <= from) return notAlike;
  const days = Math.floor((to - from) / DAY_MS);
  // "Up 470 MB in 0 days" isn't true as printed, so readings under a whole day apart aren't set side by side (DECISIONS.md 501).
  if (days < 1) return notAlike;
  const compared = STORAGE_KINDS.flatMap(([key, label]): StorageChange[] => {
    const [a, b] = [readingOf(then, key), readingOf(now, key)];
    if (!a || !b) return [];
    const rise = b.used - a.used;
    const average = rise > 0 && days >= STORAGE_AVERAGE_DAYS ? Math.round((rise / days) * STORAGE_AVERAGE_DAYS) : 0;
    // "An average of 0 MB" says nothing grew, so an average that rounds to nothing isn't given (DECISIONS.md 501).
    return [{ label, then: a, now: b, days, average: average >= 1 ? average : null }];
  });
  return compared.length ? { compared } : notAlike;
}

const NOT_COMPARED: Record<StorageNotCompared, string> = {
  not_read_then: "Your last health check didn't read storage, so we can't say how it has changed.",
  unreadable_now: "Storage couldn't be read this time, so we can't say how it has changed since your last health check.",
  unreadable_then: "Storage couldn't be read last time, so we can't say how it has changed since your last health check.",
  not_alike: "We can't set the two health checks' storage readings side by side, so we don't compare them.",
};

const mb = (n: number): string => n.toLocaleString("en-GB");
const dayCount = (n: number): string => `${n} ${n === 1 ? "day" : "days"}`;
/**
 * One side's reading. Past the allowance it isn't "10,500 of 10,240 MB": that
 * reads as a part larger than its whole, which the number check refuses
 * (DECISIONS.md 501).
 */
const reading = (r: StorageReading, when: "then" | "now"): string =>
  r.used > r.max ? `${mb(r.used)} MB used ${when}, over the ${mb(r.max)} MB allowance` : `${mb(r.used)} of ${mb(r.max)} MB ${when === "then" ? "used then" : "now"}`;

/** What every page about progress says about storage, one sentence a kind, so they can't differ. Empty when there's nothing to say. */
export function storageSentences(p: Progress): string[] {
  const s = p.storage;
  if (!s) return [];
  if ("notCompared" in s) return [NOT_COMPARED[s.notCompared]];
  return s.compared.map((k) => {
    const change = k.now.used - k.then.used;
    const average = k.average === null ? "" : ` (an average of ${mb(k.average)} MB every ${STORAGE_AVERAGE_DAYS} days)`;
    const moved = change === 0 ? `the same as ${dayCount(k.days)} ago` : `${change > 0 ? "up" : "down"} ${mb(Math.abs(change))} MB in ${dayCount(k.days)}${average}`;
    return `${k.label}: ${reading(k.then, "then")}, ${reading(k.now, "now")}, ${moved}.`;
  });
}

const comparedStorage = (p: Progress): StorageChange[] => (p.storage && "compared" in p.storage ? p.storage.compared : []);

/** How many of each list the progress page names. The rest are counted, so the count is a figure too. */
export const PROGRESS_LISTED = 5;
/** How many moved areas the slide's "Biggest moves" line names. */
export const BIGGEST_MOVES = 4;

/** The areas whose score moved, the largest move first. */
export const movedAreas = (p: Pick<Progress, "areas">): Progress["areas"] =>
  p.areas.filter((a) => a.before !== null && a.after !== null && a.before !== a.after).sort((a, b) => Math.abs(b.after! - b.before!) - Math.abs(a.after! - a.before!));

/**
 * Whether an area's score in the earlier run counted a finding of a rule that this run reads at a version shown and
 * not scored (UNSCORED_VERSIONS, 778): the one case where the approved score-moved note is true (DECISIONS.md 780).
 * Not the reverse (scored again), nor a check changed another way (the lead journey's), nor one counted for the first time.
 */
export function noLongerScoredIn(earlier: { findings: Finding[]; scores?: Score[] | null } | null | undefined, now: Finding[], domain: string): boolean {
  const score = earlier?.scores?.find((s) => s.domain === domain);
  if (!earlier || score?.status !== "measured") return false;
  const counted = new Set(score.findingIds);
  const scoredThen = new Set(earlier.findings.filter((f) => counted.has(f.id) && !unscoredVersion(f)).map((f) => f.ruleId));
  return now.some((f) => f.domain === domain && scoredThen.has(f.ruleId) && unscoredVersion(f));
}

/**
 * The areas among those the slide names that the score-moved note is true of, largest move first (DECISIONS.md 780):
 * each has a note of its own and leaves the "Biggest moves" line (786).
 */
export const unscoredMovesOf = (p: Progress, earlier: Parameters<typeof noLongerScoredIn>[0], now: Finding[]): string[] =>
  movedAreas(p).slice(0, BIGGEST_MOVES).filter((a) => noLongerScoredIn(earlier, now, a.domain)).map((a) => a.domain);

/**
 * The forms of the owner's approved sentence (1 December 2026, DECISIONS.md 786), by the pairs a page about progress
 * shows: both, word for word; the score's or the money's alone, the same sentence with the other taken out.
 */
export type ChecksChanged = "score_and_money" | "score" | "money";
export const CHECKS_CHANGED: Readonly<Record<ChecksChanged, string>> = {
  score_and_money: "We've changed some of our checks since your last health check, so part of the change in the score and in the money comes from that, not from your org.",
  score: "We've changed some of our checks since your last health check, so part of the change in the score comes from that, not from your org.",
  money: "We've changed some of our checks since your last health check, so part of the change in the money comes from that, not from your org.",
};

/**
 * Which form of the sentence is true of this comparison (DECISIONS.md 786, 788): only where both runs' rule set versions
 * are known and differ, and by which of the pairs every page about progress shows (the score's where both runs were
 * scored, the money's where `worth` is set) moved: both, the full sentence; one, its form; neither, nothing. The score
 * is in whole numbers as printed; the money at the whole units the raw notes print (791).
 */
export function checksChangedOf(p: Pick<Progress, "score" | "worth">, then: string | null | undefined, now: string | null | undefined): ChecksChanged | undefined {
  if (!then || !now || then === now) return undefined;
  const score = p.score.before !== null && p.score.after !== null;
  const money = p.worth !== undefined;
  const scoreMoved = score && p.score.before !== p.score.after;
  // At the whole units the raw notes print, by their formatter's own rounding, so a change of pence that every page
  // prints alike is not a change (DECISIONS.md 791).
  const moneyMoved = money && moneyUnits(p.worth!.before) !== moneyUnits(p.worth!.after);
  // By what moved of what the pages show (DECISIONS.md 788): never "the change in the score" beside a score that reads the same.
  if (scoreMoved && moneyMoved) return "score_and_money";
  if (scoreMoved) return "score";
  if (moneyMoved) return "money";
  return undefined;
}

/** The sentence every page about progress prints, or null: one source, so they can't differ (DECISIONS.md 786). */
export const checksChangedSentence = (p: Pick<Progress, "checksChanged">): string | null => (p.checksChanged ? CHECKS_CHANGED[p.checksChanged] : null);

/**
 * The "we changed how we check" group in its two kinds (DECISIONS.md 806): those whose later reading is a scored pass,
 * then those whose later reading is unscored. A comparison made before 806 can't tell them apart, so all are in the
 * first, as its raw notes listed them.
 */
export function changedKinds(p: Pick<Progress, "ruleChanged" | "changedUnscored">): [RuleChange[], RuleChange[]] {
  const unscored = new Set(p.changedUnscored ?? []);
  const all = p.ruleChanged ?? [];
  return [all.filter((c) => !unscored.has(c.ruleId)), all.filter((c) => unscored.has(c.ruleId))];
}

/**
 * Whether the note may say the group passes now (DECISIONS.md 806): only where every one of them is known to pass at
 * a version we score. Any one unscored, or a comparison that can't say (made before 806), takes the plainer form, which
 * is true of both kinds.
 */
/**
 * The issues found for the first time in their two kinds (DECISIONS.md 809): under a check the earlier run didn't run,
 * then under one it ran and couldn't measure. A comparison made before 809 can't tell them apart, so all are in the
 * first, as its raw notes listed them.
 */
export function firstKinds(p: Pick<Progress, "newlyMeasured" | "unmeasuredBefore">): [RuleChange[], RuleChange[]] {
  const unmeasured = new Set(p.unmeasuredBefore ?? []);
  const all = p.newlyMeasured ?? [];
  return [all.filter((c) => !unmeasured.has(c.ruleId)), all.filter((c) => unmeasured.has(c.ruleId))];
}

/**
 * The note on the issues found for the first time (DECISIONS.md 673, 809): the approved sentence where every one is
 * under a check the earlier run didn't run; where any is under one it ran and couldn't measure, the same sentence with
 * "checked" made "could check", for the whole group. The approved sentence has one form for any count, so this does too.
 */
export const firstTimeNote = (p: Pick<Progress, "newlyMeasured" | "unmeasuredBefore">): string | null => {
  const n = p.newlyMeasured?.length ?? 0;
  if (!n) return null;
  return firstKinds(p)[1].length
    ? `We could check ${n} more for the first time, so they aren't counted as new. The raw notes list them.`
    : `We checked ${n} more for the first time, so they aren't counted as new. The raw notes list them.`;
};

export const changedPassNow = (p: Pick<Progress, "ruleChanged" | "changedUnscored">): boolean => p.changedUnscored !== undefined && p.changedUnscored.length === 0;

/**
 * How much room the notes under the slide's lists take, besides the line on money it always carries: one for the
 * biggest moves, each score-moved note (786), can't tell and first time; two for the changed checks, the stricter
 * checks and storage (one paragraph for both kinds), which run to two lines or more; the sentence that our checks
 * changed as measured (786).
 */
export function progressNoteWeight(p: Progress): number {
  const one = [movedAreas(p).length, p.unknown.length, p.newlyMeasured?.length ?? 0].filter((n) => n > 0).length + (p.unscoredMoves?.length ?? 0);
  const two = [p.ruleChanged?.length ?? 0, p.stricter?.length ?? 0, p.storage ? 1 : 0].filter((n) => n > 0).length;
  return one + 2 * two + (p.checksChanged ? CHECKS_CHANGED_WEIGHT : 0) + (attributionNote(p.attribution) ? ATTRIBUTION_WEIGHT : 0);
}
/** The weight of the sentence that our checks changed, as measured (DECISIONS.md 786). */
const CHECKS_CHANGED_WEIGHT = 1;
/**
 * The weight of the note on what moved the score (DECISIONS.md 865, 866): 341 characters at its longest (T4 with the
 * cap, what new issues took off, then T2), measured so: 2 overflows four of 782's fullest sets, 3 fits them all.
 * Measured again for 867 at 366 characters (T4 with the cap, the zero form, then T2): 3 still fits them all.
 */
export const ATTRIBUTION_WEIGHT = 3;

/** How many lists the slide shows, each in its own column (DECISIONS.md 782): Fixed, Still open, New since then and Not checked this time, where not empty. */
export const progressColumns = (p: Progress): number => [p.fixed, p.remaining, p.added, p.notRunNow ?? []].filter((l) => l.length > 0).length;

/**
 * Titles a list shows on the full report's slide, the tighter deck, by the notes' weight (index), with three columns
 * and with four. Measured by laying the slide out at its fullest for every set of notes (DECISIONS.md 782): every list
 * longer than it shows, every title the longest a finding has on the synthetic org (81 characters), every note at its
 * longest wording, the smallest a set of that weight holds. From weight 9 with three columns and 8 with four, not one
 * title a list fits; 1 is the floor, and the carry-over moves the rest of the slide on. Measured again for 786 (768 sets:
 * the areas line alone, with one or two score-moved notes or those alone, the sentence that our checks changed, at the
 * four longest area labels): with the sentence weighing one, every set holds what the table gives, and the table is unchanged.
 */
const LISTED_BY_WEIGHT: Readonly<Record<3 | 4, readonly number[]>> = {
  3: [5, 5, 5, 4, 4, 3, 2, 1, 1, 1, 1],
  4: [5, 4, 3, 3, 2, 2, 1, 1, 1, 1, 1],
};

/**
 * How many titles a deck's progress page names of each list in this report; what is left out is counted and in the
 * raw notes. Its one source, read by the slide and the number check alike, so they always agree (DECISIONS.md 782).
 * Never more than before 782 (one fewer with storage, 501), so a slide that held then reads as it did.
 */
export function progressListed(p: Progress): number {
  const before = p.storage ? PROGRESS_LISTED - 1 : PROGRESS_LISTED;
  const table = LISTED_BY_WEIGHT[progressColumns(p) > 3 ? 4 : 3];
  return Math.min(before, table[Math.min(progressNoteWeight(p), table.length - 1)]!);
}

/** Every figure a page about progress quotes, for the number check. */
export function progressFigures(p: Progress): number[] {
  const pairs = [p.score.before, p.score.after, ...p.areas.flatMap((a) => [a.before, a.after])].filter((n): n is number => n !== null);
  const changes = [
    p.score.before !== null && p.score.after !== null ? Math.abs(p.score.after - p.score.before) : null,
    ...p.areas.map((a) => (a.before !== null && a.after !== null ? Math.abs(a.after - a.before) : null)),
  ].filter((n): n is number => n !== null);
  const listed = progressListed(p);
  const overflow = [p.fixed, p.remaining, p.added, ...(p.notRunNow ? [p.notRunNow] : [])].filter((l) => l.length > listed).map((l) => l.length - listed);
  const storage = comparedStorage(p).flatMap((k) => [k.then.used, k.then.max, k.now.used, k.now.max, Math.abs(k.now.used - k.then.used), ...(k.average === null ? [] : [k.average])]);
  // "The two health checks'" reads as a figure, so the sentence that says it carries its 2.
  const notCompared = p.storage && "notCompared" in p.storage && p.storage.notCompared === "not_alike" ? [2] : [];
  // The note's count, and each raw-notes heading's where the two kinds are printed apart (DECISIONS.md 809).
  const firstTime = p.newlyMeasured?.length ? [p.newlyMeasured.length, ...firstKinds(p).map((k) => k.length).filter((n) => n > 0)] : [];
  // The note's count, and each raw-notes heading's where the two kinds are printed apart (DECISIONS.md 806).
  const changedCheck = p.ruleChanged?.length ? [p.ruleChanged.length, ...changedKinds(p).map((k) => k.length).filter((n) => n > 0)] : [];
  const stricterCheck = p.stricter?.length ? [p.stricter.length] : [];
  const notChecked = p.notRunNow?.length ? [p.notRunNow.length] : [];
  // What moved the score (DECISIONS.md 865): each count and part as its sentence prints it, signed where T6 signs it.
  const split = attributionFigures(p.attribution).numbers;
  return [...pairs, ...changes, p.fixed.length, p.remaining.length, p.added.length, p.unknown.length, ...overflow, ...storage, ...notCompared, ...firstTime, ...changedCheck, ...stricterCheck, ...notChecked, ...split];
}

/** The points the sentences on what moved the score print ("added 7 points"), which the number check reads as points (DECISIONS.md 865). */
export const progressPoints = (p: Progress): number[] => attributionFigures(p.attribution).points;

/** The day counts the storage sentences print ("in 118 days", "every 30 days"). The number check reads them as days, not plain counts. */
export function progressDays(p: Progress): number[] {
  const kinds = comparedStorage(p);
  return [...kinds.map((k) => k.days), ...(kinds.some((k) => k.average !== null) ? [STORAGE_AVERAGE_DAYS] : [])];
}

/**
 * The titles a page about progress lists. A fixed or can't-tell rule's title is
 * the earlier run's, whose findings aren't in this run's data, so the titles go
 * in as text: a figure in one ("90 days") then traces (DECISIONS.md 503).
 */
export const progressTitles = (p: Progress): string[] => [p.fixed, p.remaining, p.added, p.unknown, p.newlyMeasured ?? [], p.stricter ?? [], p.notRunNow ?? []].flatMap((list) => list.map((c) => c.title));

/** The portal's heading for open issues a run didn't check (its NOT_CHECKED_GROUP), approved by the owner on 27 November 2026 for the re-check too (DECISIONS.md 780). */
export const NOT_CHECKED_HEADING = "Not checked this time";

// What the re-check says of issues found by a stricter check (DECISIONS.md 754),
// for the deck's note and the raw notes' list. Our own sentences, made by said so
// an automatic run knows them as ours. No tightening has been declared, so none
// can be printed yet: the owner approves these words before the first one is.

/** The deck's note: one sentence set for one rule, another for several. */
export const stricterNote = (n: number): Said =>
  n === 1
    ? said`We've made one of our checks stricter since your last health check, and it raised an issue it may not have raised before. It's open, but we don't count it as new. The raw notes name it.`
    : said`We've made ${n} of our checks stricter since your last health check, and they raised issues they may not have raised before. They're open, but we don't count them as new. The raw notes name them.`;

/** The raw notes' heading for the list. */
export const stricterHeading = (n: number): Said => said`Found by a stricter check (${n}), so not counted as new:`;

export const worthFigures = (p: Progress): number[] => (p.worth ? [p.worth.before, p.worth.after, Math.abs(p.worth.before - p.worth.after)] : []);
