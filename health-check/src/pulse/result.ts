import type { BuiltReport } from "../narrative/sections.ts";
import { areasOf, bySeverity, domainLabel, issuesOf, scorecard } from "../narrative/select.ts";
import type { Finding, NotMeasurableKind } from "../schemas/index.ts";
import type { Progress, RuleChange } from "../progress/compare.ts";

// The monthly pulse (roadmap Stage 5, Barometer Ongoing): a lighter re-check
// that nobody reviews. Its result is what changed since the baseline the
// console chose, from the same progress model a full re-check uses. It's
// team-level and holds no names, so the console shows it as it is. Without a
// baseline we can read, every "before" is null rather than the pulse failing.

export const PULSE_LISTED = 5;

export type PulseResult = {
  version: 1;
  runId: string;
  /** The run compared against, or null when there was none we could read. */
  baselineRunId: string | null;
  asOf: string;
  baselineAsOf: string | null;
  score: { now: number | null; before: number | null };
  worth: { currency: string; now: number; before: number | null };
  /** Rules with an issue now, whatever the baseline. The rest are against the baseline, null without one. */
  /**
   * `cantTellByKind`: of `cantTell`, how many of each kind, where this run gave one (DECISIONS.md 627). Optional, as is an area's kind.
   * `firstChecked`, `changed` and `stricter`: the rules open now that are neither still open nor new, each only when
   * there are some (DECISIONS.md 779): checked for the first time, open again because the check changed or went back
   * (`changedBack`), and found by a stricter check. With a baseline, openNow is stillOpen + new + these three.
   * `notChecked`: the earlier run's open issues under rules this run didn't run (DECISIONS.md 780), only when there are
   * some. openNow counts what this run found; these are listed apart and in no other count, so the earlier run's open
   * issues are stillOpen + fixed + cantTell + notChecked (+ those whose check changed).
   */
  counts: { openNow: number; fixed: number | null; stillOpen: number | null; new: number | null; cantTell: number | null; cantTellByKind?: Partial<Record<NotMeasurableKind, number>>; firstChecked?: number; changed?: number; stricter?: number; notChecked?: number };
  areas: Array<{ domain: string; label: string; now: number | null; before: number | null; notMeasurableKind?: NotMeasurableKind }>;
  newIssues: Array<{ title: string; severity: Finding["severity"]; area: string }>;
  fixed: Array<{ title: string; area: string }>;
};

// A pseudonym token means a name was meant to go back in, which never happens here.
const TOKEN = /\[\[[a-z]+:/;

/** How many changes we can't tell about are of each kind, or nothing where none carries one. */
function cantTellByKind(unknown: RuleChange[]): { cantTellByKind?: Partial<Record<NotMeasurableKind, number>> } {
  const out: Partial<Record<NotMeasurableKind, number>> = {};
  for (const c of unknown) if (c.notMeasurableKind) out[c.notMeasurableKind] = (out[c.notMeasurableKind] ?? 0) + 1;
  return Object.keys(out).length ? { cantTellByKind: out } : {};
}

/**
 * The open rules a comparison lists apart from still open and new (DECISIONS.md 779), by rule, each once: a rule can
 * be checked for the first time on one segment and still open or new on another, and is counted where it is open.
 */
function openApart(p: Progress): { firstChecked?: number; changed?: number; stricter?: number; notChecked?: number } {
  const counted = new Set([...p.remaining, ...p.added].map((c) => c.ruleId));
  const count = (list: RuleChange[] | undefined): number => {
    const ids = new Set((list ?? []).map((c) => c.ruleId).filter((id) => !counted.has(id)));
    for (const id of ids) counted.add(id);
    return ids.size;
  };
  const [stricter, changed, firstChecked] = [count(p.stricter), count(p.changedBack), count(p.newlyMeasured)];
  const notChecked = new Set((p.notRunNow ?? []).map((c) => c.ruleId)).size;
  return { ...(firstChecked ? { firstChecked } : {}), ...(changed ? { changed } : {}), ...(stricter ? { stricter } : {}), ...(notChecked ? { notChecked } : {}) };
}

/**
 * How a listed title is shown: as read, or as the checked digest serves it, or
 * left out (null). Left out, the issue is still counted. An automatic
 * customer's pulse passes one (src/pulse/served.ts, DECISIONS.md 746); every
 * other pulse lists titles as read, as before.
 */
export type PulseTitle = (item: { title: string; findingId?: string; baselineFinding?: Finding }) => string | null;
const asRead: PulseTitle = (item) => item.title;

export function buildPulseResult(report: BuiltReport, titleOf: PulseTitle = asRead): PulseResult {
  const { run } = report.input;
  const team = report.teamFindings;
  const p = report.progress;
  const before = new Map((p?.areas ?? []).map((a) => [a.domain, a.before]));
  const rows = scorecard(team, report.input.scores ?? [], areasOf(run, team)).filter((r) => r.assessed);
  const openNow = new Set(issuesOf(team).map((f) => f.ruleId)).size;

  // Each new rule at its most serious finding now, most serious first.
  const newIssues = (p?.added ?? [])
    .map((c) => issuesOf(team).filter((f) => f.ruleId === c.ruleId).sort(bySeverity)[0])
    .filter((f): f is Finding => f !== undefined && !TOKEN.test(f.title))
    .sort(bySeverity)
    .flatMap((f) => {
      const title = titleOf({ title: f.title, findingId: f.id });
      return title === null ? [] : [{ title, severity: f.severity, area: domainLabel(f.domain) }];
    })
    .slice(0, PULSE_LISTED);
  // A fixed rule's area is where the baseline found it.
  const baseline = report.input.baseline?.findings ?? [];
  const fixed = (p?.fixed ?? [])
    .filter((c) => !TOKEN.test(c.title))
    .flatMap((c) => {
      const title = titleOf({ title: c.title, baselineFinding: baseline.find((f) => c.findingIds.includes(f.id)) ?? baseline.find((f) => f.ruleId === c.ruleId && f.title === c.title) });
      return title === null ? [] : [{ title, area: domainLabel(baseline.find((f) => f.ruleId === c.ruleId)?.domain ?? team.find((f) => f.ruleId === c.ruleId)?.domain ?? "") }];
    })
    .slice(0, PULSE_LISTED);

  return {
    version: 1,
    runId: run.id,
    baselineRunId: p?.baselineRunId ?? null,
    asOf: run.asOf,
    baselineAsOf: p?.baselineAsOf ?? null,
    score: { now: report.overall.status === "measured" ? report.overall.score : null, before: p?.score.before ?? null },
    worth: { currency: report.value.currency, now: report.value.total.expected, before: p?.worth ? p.worth.before : null },
    counts: { openNow, fixed: p ? p.fixed.length : null, stillOpen: p ? p.remaining.length : null, new: p ? p.added.length : null, cantTell: p ? p.unknown.length : null, ...cantTellByKind(p?.unknown ?? []), ...(p ? openApart(p) : {}) },
    areas: rows.map((r) => ({ domain: r.domain, label: r.label, now: r.score, before: before.get(r.domain) ?? null, ...(r.notMeasurableKind ? { notMeasurableKind: r.notMeasurableKind } : {}) })),
    newIssues,
    fixed,
  };
}
