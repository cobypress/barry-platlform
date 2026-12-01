// Rule versions that loosened a rule (DECISIONS.md 732). A version bump usually
// changes wording, evidence or a bug that made the rule miss something, and an
// issue from before it that passes now is a fix. A version that loosens the rule
// is different: something that was an issue under the earlier version can pass
// under it with nothing changed in the org, and calling that pass "fixed" would
// be untrue. Only the engine knows which bumps loosened a rule, so they are
// declared here, by rule, and published in fixtures/rule-where.json for the
// console.
//
// A pass after an issue is "passed only because the rule changed" when a version
// after the issue's, up to the pass's, loosened the rule from the issue's version,
// and the pass's own reading would still have been an issue under that earlier
// version. The reading is judged on the pass, never on the old issue: the pass is
// in the run being compared or digested, while the run that raised the issue may
// be another engine's, or have no link to this one (an automatic run has none).
// A loosening that can't judge a reading (no raisedBefore) says every such pass is
// passed only because the rule changed: never a fix we can't show.
//
// Whoever raises a rule's version says what the raise did (DECISIONS.md 814), on
// exactly one list: LOOSENED when an issue can now pass with nothing changed in
// the org; TIGHTENED when a pass can now be an issue (754); CHANGED when the raise
// changes who or what is counted both ways, or when you can't tell from the
// change (778); SAME_VERDICT only when no pass can become an issue and no issue a
// pass because of it (wording, labels, evidence, how a value is sized, or a
// reading that can now only come back not measurable). A declaration holds the
// version, the day of the change (`on`) and the earlier versions it covers
// (`from`); SAME_VERDICT takes the version with a one-line reason beside it. The
// suite fails until the raise is on one (raiseProblems, in
// src/engine/__tests__/raises.test.ts), and the rule-where test until
// fixtures/rule-where.json is made again with `npm run rule-where` and copied to
// the console's docs/health-check/engine-rules/where.json.

export type Loosening = {
  /** The version that loosened the rule. */
  version: number;
  /**
   * The day the loosening version was first committed (YYYY-MM-DD). No run that
   * started before it can have been analysed under it, so the console can call a
   * pass from such a run an ordinary one without its version.
   */
  on: string;
  /** The earlier versions whose issues may no longer be issues under it, ascending. */
  from: readonly number[];
  /**
   * Whether a pass's reading, by its facts, would have been an issue under the
   * versions in `from`. `ownCalls` is the run's own API calls, where known: an
   * earlier version may have read later in its run than this one does.
   */
  raisedBefore?: (facts: Readonly<Record<string, number>>, ownCalls: number | undefined) => boolean;
};

/** int.api-usage's line before version 3: a daily allowance was an issue from 80% used (DECISIONS.md 726). */
export const API_USAGE_LINE_BEFORE_3 = 80;

/**
 * cur.stuck-in-stage's limits before version 3 (DECISIONS.md 777): an issue above 40% of compared open deals past
 * the won deals' line, or above 60% in a segment of at least 10. Versions 1 and 2 decided alike (2 only added the
 * left-out sentence, DECISIONS.md 388). Version 3 no longer runs (781); this and the judges below read stored findings.
 */
export const STUCK_LIMITS_BEFORE_3 = { total: 40, segment: 60 } as const;

/**
 * What versions 1 and 2 would have said of a version 3 reading, from the facts version 3 carries for it: the share
 * past the won deals' line (`wonLineRate`) and the worst segment's (`wonLineWorstSegmentRate`, absent when no segment
 * had 10 deals), each the rounded share versions 1 and 2 compared. With no `wonLineRate` (no stage had enough won
 * deals for a line, so the earlier versions would not have measured it) the verdict is unknown.
 */
export function stuckBefore3(facts: Readonly<Record<string, number>>): "raised" | "passed" | "unknown" {
  const total = facts.wonLineRate;
  if (total === undefined) return "unknown";
  const worst = facts.wonLineWorstSegmentRate;
  return total > STUCK_LIMITS_BEFORE_3.total || (worst !== undefined && worst > STUCK_LIMITS_BEFORE_3.segment) ? "raised" : "passed";
}

/** The day cur.stuck-in-stage version 3 was first committed (DECISIONS.md 777), then behind a switch; removed in 781. */
const STUCK_3_ON = "2026-11-27";
/** The day version 4 was first committed (DECISIONS.md 778), then behind a switch; the check since 781. */
const STUCK_4_ON = "2026-11-27";
/** The day the lead journey's versions were first committed (DECISIONS.md 770), then behind a switch; the engine since 781. */
const JOURNEY_ON = "2026-11-26";

export const LOOSENED: Readonly<Record<string, readonly Loosening[]>> = {
  // Version 3 compares the share past the line with the share a steady pipeline would have (DECISIONS.md 777), where
  // 1 and 2 raised above a fixed share: a heavy-tailed org's steady pipeline passes now. Judged on the pass's own
  // reading against the won deals' line, which 3 carries for it; unknown is taken as still raised, never a fix.
  "cur.stuck-in-stage": [{ version: 3, on: STUCK_3_ON, from: [1, 2], raisedBefore: (facts) => stuckBefore3(facts) !== "passed" }],

  // Version 3 raised the line from 80% to 95% (DECISIONS.md 726). Versions 1 and 2
  // read the same shares, used over max (726 only caps the printed share at 99.9 with
  // some left, which doesn't move it across 80). But version 3 reads the allowance
  // before the run's own calls, and 1 and 2 read it after some of them, so API
  // requests are judged with the run's own calls added (all of them, the most they
  // could have been; unknown, the reading is taken as still raised). The run starts
  // no background jobs, so their share is judged as read.
  "int.api-usage": [
    {
      version: 3,
      on: "2026-11-25",
      from: [1, 2],
      raisedBefore: (facts, ownCalls) =>
        Object.entries(facts).some(([key, share]) => {
          if (!key.endsWith("Share")) return false;
          if (share >= API_USAGE_LINE_BEFORE_3) return true;
          if (key !== "DailyApiRequestsShare") return false;
          const [used, max] = [facts.DailyApiRequestsUsed, facts.DailyApiRequestsMax];
          if (ownCalls === undefined || used === undefined || max === undefined || !(max > 0)) return true;
          return ((used + ownCalls) / max) * 100 >= API_USAGE_LINE_BEFORE_3;
        }),
    },
  ],

  // The raises before 732 that made a check find fewer (DECISIONS.md 814), each read from its commit's diff. None has
  // a judge: across one, an issue that passes is "we changed how we check", never fixed.
  // 3e0baeb7: only quotes on won deals are counted, so a quote on a deal still open or lost no longer raises it.
  "cpq.discount-approvals": [{ version: 2, on: "2026-11-06", from: [1] }],
  // f464c620: an owner the users read doesn't cover (a partner user) is no longer counted as having left.
  "mkt.unowned-prospects": [{ version: 2, on: "2026-11-06", from: [1] }],
  // 6352d2f4: an account set to API only is no longer a person's.
  "sec.personal-integration-accounts": [{ version: 3, on: "2026-11-06", from: [1, 2] }],
  // 76836630: a user the login log shows logging in inside the period is no longer dormant (a seat moved to idle stays
  // counted); b72e086d: a user set up inside the period is neither dormant nor idle.
  "svc.agent-licences": [
    { version: 2, on: "2026-11-06", from: [1] },
    { version: 3, on: "2026-11-06", from: [1, 2] },
  ],
  // 1558abf7: a user the login log shows logging in is no longer counted.
  "utl.dormant-licensed-users": [{ version: 2, on: "2026-11-06", from: [1] }],
  "utl.never-logged-in": [{ version: 2, on: "2026-11-06", from: [1] }],
};

const loosenings = (ruleId: string): readonly Loosening[] => (Object.hasOwn(LOOSENED, ruleId) ? LOOSENED[ruleId]! : []);

/** By version, the day it was first committed, for rule-where.json; undefined for a rule that never loosened. */
export function loosenedOn(ruleId: string): Record<string, string> | undefined {
  const all = loosenings(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((l) => [String(l.version), l.on])) : undefined;
}

/** By version, the earlier versions it loosened the rule from, for rule-where.json; undefined for a rule that never loosened. */
export function loosenedFrom(ruleId: string): Record<string, number[]> | undefined {
  const all = loosenings(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((l) => [String(l.version), [...l.from]])) : undefined;
}

/** Whether the rule has ever loosened: only its findings carry a version and a verdict in the digest. */
export const hasLoosened = (ruleId: string): boolean => loosenings(ruleId).length > 0;

/**
 * For a pass under a rule that loosened at or before the pass's version: the
 * earlier versions under which its reading would have been an issue, ascending
 * (empty: it would have passed under every one). Undefined for anything else,
 * or when a loosening can't judge a reading.
 */
export function issueUnder(f: { ruleId: string; ruleVersion: number; status: string; facts: Readonly<Record<string, number>> }, ownCalls: number | undefined): number[] | undefined {
  if (f.status !== "passed") return undefined;
  const upTo = loosenings(f.ruleId).filter((l) => l.version <= f.ruleVersion);
  if (!upTo.length || upTo.some((l) => !l.raisedBefore)) return undefined;
  return [...new Set(upTo.filter((l) => l.raisedBefore!(f.facts, ownCalls)).flatMap((l) => l.from))].sort((a, b) => a - b);
}

/**
 * Whether a pass after an issue under the same rule passed only because the rule
 * changed: a version after the issue's, up to the pass's, loosened it from the
 * issue's version, and the pass's reading would still have been an issue there
 * (`under`, from issueUnder). An unknown version (a finding that didn't carry it)
 * matches any; an unknown verdict can't show a fix. The console reads the same rule
 * from rule-where.json and the digest (its portal/history.ts).
 */
export function passedOnlyByChange(ruleId: string, issueVersion: number | undefined, passVersion: number | undefined, under: readonly number[] | undefined): boolean {
  // A pass under an older version than the issue's (once a switch turned back off, DECISIONS.md 777): the check changed
  // back, so nothing shows the org fixed it. Any rule, declared or not.
  if (wentBack(issueVersion, passVersion)) return true;
  const between = loosenings(ruleId).filter((l) => (issueVersion === undefined || (l.version > issueVersion && l.from.includes(issueVersion))) && (passVersion === undefined || l.version <= passVersion));
  if (!between.length) return false;
  if (under === undefined) return true;
  return issueVersion === undefined ? under.length > 0 : under.includes(issueVersion);
}

// Rule versions that changed a rule with no direction claimed (DECISIONS.md 778): neither looser nor stricter, for a
// version that can move a reading either way with no fact to tell which. Across one, an issue then a pass is
// "we changed how we check" once, on the first run at the new version, and is not kept apart after; a pass (or a
// reading it couldn't make) then an issue is open, never new, with nothing said; once two runs in a row read the rule
// at the same version, the ordinary comparison applies.

export type Change = { version: number; on: string; from: readonly number[] };

/**
 * The lead journey's versions (DECISIONS.md 770, declared in 778, the engine since 781): reading whether the
 * leads' Status history was kept can make either check not measurable where it was raised, count a status change as
 * a response (a pass where it was raised), and leave out leads made before that history starts (either way).
 */
export const CHANGED: Readonly<Record<string, readonly Change[]>> = {
  // cur.stuck-in-stage 4 (778, the check since 781): always a pass the score leaves out, so an issue before it is the
  // check changing, said once, never fixed; a pass before it, or it again, says nothing. From 3 too: a stored run may hold it.
  "cur.stuck-in-stage": [{ version: 4, on: STUCK_4_ON, from: [1, 2, 3] }],
  "lead.response-time": [{ version: 2, on: JOURNEY_ON, from: [1] }],
  "lead.no-first-response": [{ version: 3, on: JOURNEY_ON, from: [1, 2] }],
};

const changes = (ruleId: string, table: Readonly<Record<string, readonly Change[]>> = CHANGED): readonly Change[] => (Object.hasOwn(table, ruleId) ? table[ruleId]! : []);

/**
 * Whether a declared change lies between two versions of a rule, read either way (DECISIONS.md 779): from a version it
 * changed the rule from up to it or past it, or back again, as a switch turned off once read the older version again.
 * Unknown or equal versions: no. `table` is CHANGED unless a test says otherwise.
 */
export function changedAcross(ruleId: string, earlier: number | undefined, later: number | undefined, table: Readonly<Record<string, readonly Change[]>> = CHANGED): boolean {
  if (earlier === undefined || later === undefined || later === earlier) return false;
  const [low, high] = earlier < later ? [earlier, later] : [later, earlier];
  return changes(ruleId, table).some((c) => c.version > low && c.version <= high && c.from.includes(low));
}

/** By version, the earlier versions each changed the rule from, for rule-where.json; undefined for a rule never changed so. */
export function changedFrom(ruleId: string): Record<string, number[]> | undefined {
  const all = changes(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((c) => [String(c.version), [...c.from]])) : undefined;
}

/** By version, the day each was first committed, for rule-where.json. */
export function changedOn(ruleId: string): Record<string, string> | undefined {
  const all = changes(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((c) => [String(c.version), c.on])) : undefined;
}

/** The same problems check as loosenings' and tightenings', for the changed table. */
export function changedProblems(table: Readonly<Record<string, readonly Change[]>>, versions: ReadonlyMap<string, number>): string[] {
  return changeProblems(table, versions, "changed");
}

/**
 * Whether a later run read a rule at an older version than an earlier run did (DECISIONS.md 777): a version once behind
 * a worker switch, with the switch turned off again (there are none since 781, but stored runs keep their versions).
 * Only when both versions are known.
 */
export const wentBack = (earlier: number | undefined, later: number | undefined): boolean => earlier !== undefined && later !== undefined && later < earlier;

/**
 * What is wrong with a table of loosenings against the rules' current versions,
 * in words; empty when nothing is. Each loosening names a version the rule has had
 * (2 up to its current one) once, and earlier versions that exist, ascending.
 */
export function loosenedProblems(table: Readonly<Record<string, readonly Loosening[]>>, versions: ReadonlyMap<string, number>): string[] {
  return changeProblems(table, versions, "loosened");
}

/** The same check for a table of tightenings (DECISIONS.md 754). */
export function tightenedProblems(table: Readonly<Record<string, readonly Tightening[]>>, versions: ReadonlyMap<string, number>): string[] {
  return changeProblems(table, versions, "tightened");
}

function changeProblems(table: Readonly<Record<string, readonly { version: number; on: string; from: readonly number[] }[]>>, versions: ReadonlyMap<string, number>, done: "loosened" | "tightened" | "changed"): string[] {
  const out: string[] = [];
  for (const [ruleId, all] of Object.entries(table)) {
    const current = versions.get(ruleId);
    if (current === undefined) {
      out.push(`${ruleId}: no rule has this id`);
      continue;
    }
    if (!all.length) out.push(`${ruleId}: an empty list`);
    if (new Set(all.map((l) => l.version)).size !== all.length) out.push(`${ruleId}: a version ${done} twice`);
    for (const l of all) {
      if (!/^\d{4}-\d{2}-\d{2}$/.test(l.on) || Number.isNaN(Date.parse(l.on))) out.push(`${ruleId} ${l.version}: "${l.on}" isn't a day`);
      if (!Number.isInteger(l.version) || l.version < 2 || l.version > current) out.push(`${ruleId}: version ${l.version} isn't one the rule has had after its first (it is at ${current})`);
      if (!l.from.length) out.push(`${ruleId} ${l.version}: ${done} from nothing`);
      for (const [i, v] of l.from.entries()) {
        if (!Number.isInteger(v) || v < 1 || v >= l.version) out.push(`${ruleId} ${l.version}: from ${v}, which isn't an earlier version`);
        if (i > 0 && v <= l.from[i - 1]!) out.push(`${ruleId} ${l.version}: from isn't ascending and once each`);
      }
    }
  }
  return out;
}

// Rule versions that tightened a rule (DECISIONS.md 754), the mirror of the
// above. A version that tightens a rule can raise an issue where the earlier
// version passed, with nothing changed in the org, and calling that issue "new"
// would say the org got worse when we can't show it. Such an issue is open (it
// is an issue under today's check, so it is in the open count, the score, the
// plan and the value) but never new: the comparison lists it apart, once.
//
// An issue after a pass is "found by a stricter check" when a version after the
// pass's, up to the issue's, tightened the rule from the pass's version, and the
// issue's own reading would have passed under that earlier version. Judged on the
// issue, for the same reason a loosening is judged on the pass, and per earlier
// version: only the tightenings that name the pass's own version speak for it, so
// an older tightening, or one from other versions, never settles it. A tightening
// that can't judge a reading (no passedBefore) leaves its versions unsettled, and
// an unsettled issue is found by a stricter check: never "new" when we can't show
// it. It is still open. A judge that throws fails the run, as a loosening's does:
// loud, never a silent verdict.
//
// A version may loosen some readings and tighten others, so the two tables are
// apart and a version can be in both: a pass after an issue reads only LOOSENED,
// an issue after a pass only TIGHTENED. The first rule tightened since the first
// real runs is cur.stuck-in-stage 3 (DECISIONS.md 777). It no longer runs (781),
// but its declarations stay, so a stored version 3 finding compares between runs
// as it did; a declaration for 3 reads no version 2 finding differently.

export type Tightening = {
  /** The version that tightened the rule. */
  version: number;
  /** The day the tightening version was first committed (YYYY-MM-DD), for the console, as Loosening's. */
  on: string;
  /** The earlier versions under which some readings it raises would have passed, ascending. */
  from: readonly number[];
  /**
   * Whether an issue's reading, by its facts, would have passed under `earlier`, one
   * of the versions in `from`: asked once for each, so a reading can pass under one
   * earlier version and be raised under another. A judge that ignores `earlier`
   * answers alike for all of them. `ownCalls` as in Loosening.
   */
  passedBefore?: (facts: Readonly<Record<string, number>>, ownCalls: number | undefined, earlier: number) => boolean;
};

export const TIGHTENED: Readonly<Record<string, readonly Tightening[]>> = {
  // Version 3 also raises where 1 and 2 passed (DECISIONS.md 777): a light-tailed org's steady share is under 25%,
  // so a share under 40% can be well above it. Judged on the issue's own reading as LOOSENED's is; unknown is
  // never "new".
  "cur.stuck-in-stage": [{ version: 3, on: STUCK_3_ON, from: [1, 2], passedBefore: (facts) => stuckBefore3(facts) !== "raised" }],

  // The raises before 754 that made a check find more (DECISIONS.md 814), each read from its commit's diff. None has
  // a judge: across one, a pass that raises an issue is found by a stricter check, open and never new.
  // 00af5dfe: a trigger naming a custom object by id is counted on that object by name, so it now meets the object's
  // flows and Workflow Rules (a trigger it can't name is dropped, but alone it was one tool, never three).
  "aut.mixed-automation-on-object": [{ version: 2, on: "2026-11-03", from: [1] }],
  // 00af5dfe: triggers are grouped by the object's name, or the first 15 characters of its id, so two that name one
  // object differently now count together.
  "aut.multiple-triggers": [{ version: 2, on: "2026-11-03", from: [1] }],
  // 268dc54e: a lead source over the line now raises it, where only the overall share did.
  "mkt.unworked-handovers": [{ version: 2, on: "2026-11-06", from: [1] }],
  // 49d3d36d: a report is unused after 90 days unrun, where it was 12 months (version 2 only sized the value).
  "utl.unused-reports": [{ version: 3, on: "2026-11-06", from: [1, 2] }],
};

const tightenings = (ruleId: string): readonly Tightening[] => (Object.hasOwn(TIGHTENED, ruleId) ? TIGHTENED[ruleId]! : []);

/** By version, the day it was first committed, for rule-where.json; undefined for a rule that never tightened. */
export function tightenedOn(ruleId: string): Record<string, string> | undefined {
  const all = tightenings(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((t) => [String(t.version), t.on])) : undefined;
}

/** By version, the earlier versions it tightened the rule from, for rule-where.json; undefined for a rule that never tightened. */
export function tightenedFrom(ruleId: string): Record<string, number[]> | undefined {
  const all = tightenings(ruleId);
  return all.length ? Object.fromEntries([...all].sort((a, b) => a.version - b.version).map((t) => [String(t.version), [...t.from]])) : undefined;
}

// Every raise of a rule's version says what it did (DECISIONS.md 814): each version from 2 up to the rule's current
// one is on exactly one of LOOSENED, TIGHTENED (a version on both counts once, as cur.stuck-in-stage 3 is), CHANGED,
// or SAME_VERDICT below. A raise on SAME_VERDICT is one after which no reading that was a pass can be an issue, and
// none that was an issue can be a pass, because of it: it changed wording, labels, evidence, how a value is sized, or
// left a reading that can now only come back not measurable. Nothing reads SAME_VERDICT but its test: it changes no
// comparison, no digest and no file, and it is not in rule-where.json.
export const SAME_VERDICT: Readonly<Record<string, readonly number[]>> = {
  "aut.apex-coverage": [
    2, // 92c207f1: a coverage read that failed is not measurable with its own reason; it was already not measurable, as no figure.
  ],
  "aut.legacy-workflow-rules": [
    2, // 74c08a86: Workflow Rules Tooling couldn't read whole make it not measurable; otherwise the same count.
    3, // b1e4a677: rules named by their object's label.
  ],
  "aut.mixed-automation-on-object": [
    3, // 74c08a86: Workflow Rules Tooling couldn't read whole make it not measurable; otherwise the same count.
    4, // b1e4a677: objects named by their labels.
  ],
  "aut.multiple-triggers": [
    3, // b1e4a677: objects named by their labels.
  ],
  "aut.undocumented-automation": [
    2, // 74c08a86: Workflow Rules or validation rules Tooling couldn't read whole make it not measurable; otherwise the same.
  ],
  "bp.ownership-skew": [
    2, // b1e4a677: objects named by their labels.
  ],
  "cfg.picklist-sprawl": [
    2, // b1e4a677: picklists named by their labels; the facts keep the same API-name keys.
  ],
  "cfg.undocumented-fields": [
    2, // b1e4a677: objects named by their labels.
  ],
  "cfg.unused-custom-fields": [
    2, // 0dcb9677: the issue's value sized in hours, where it had none.
    3, // b1e4a677: objects and fields named by their labels.
  ],
  "cpq.discount-approvals": [
    3, // 8d677dc1: an issue from a cut-off approvals read is not measurable; a pass, or an issue from a whole read, as before.
  ],
  "cpq.price-rule-conflicts": [
    2, // 06b8395b: the field named by its label.
  ],
  "cpq.twin-field-mismatch": [
    2, // 06b8395b: the field named by its label.
  ],
  "cur.stale-deals": [
    2, // 31d7c425: the issue titled by its own test.
  ],
  "cur.stuck-in-stage": [
    2, // 308f72ed: the summary says how many open deals it couldn't compare, and why.
  ],
  "dq.open-opps-no-activity": [
    2, // 31d7c425: the issue titled by its own test.
  ],
  "dq.stale-leads": [
    2, // 0dcb9677: the issue's value sized at the org's own lead return, where it had none.
  ],
  "int.api-usage": [
    2, // a60f2a24: a pass with an allowance /limits didn't report is not measurable; an issue says which one wasn't checked.
  ],
  "int.failed-async-jobs": [
    2, // 3f58128b: counts from a cut-off job log are said as floors.
  ],
  "lead.no-first-response": [
    2, // 0dcb9677: the issue's value sized at the org's own lead return, where it had none.
  ],
  "pipe.segment-divergence": [
    2, // 0dcb9677: a win-rate gap's value sized in revenue, where it had none.
  ],
  "rev.stalled-deals": [
    2, // 2bfedbf8: the issue's value sized from how often deals in the same situation won.
    3, // 31d7c425: the issue titled by its own test.
  ],
  "sec.peer-outlier-access": [
    2, // 8d677dc1: the evidence no longer claims privileged sets were left out when they couldn't be read.
  ],
  "sec.personal-integration-accounts": [
    2, // 4e3a9701: moved to the integrations area, its recommendation reworded.
    4, // 8d677dc1: counts from a cut-off login log are said as floors.
  ],
  "sec.self-authorised-connected-apps": [
    2, // 4e3a9701: moved to the integrations area, its recommendation reworded.
  ],
  "tech.classic-leftovers": [
    2, // a60f2a24: s-controls that couldn't be read are left out of the facts, not counted as none.
  ],
  "tech.storage-use": [
    2, // b1e4a677: the largest objects named by their labels.
    3, // 6d11d93d: a kind past its allowance is worded "over the allowance" (DECISIONS.md 502).
  ],
  "utl.package-seats": [
    2, // 87762294: an installed app named by its package's name, not its namespace.
  ],
  "utl.unused-reports": [
    2, // 0dcb9677: the issue's value sized in hours, where it had none.
  ],
};

/**
 * What is wrong with the account of every raise (DECISIONS.md 814), in words; empty when nothing is. For every rule
 * in `versions` (id to current version), each version from 2 up to the current one must be on exactly one of the
 * declarations (LOOSENED and TIGHTENED counting once between them) or `sameVerdict`; an entry for a rule or version
 * that doesn't exist is wrong too. The tables are the real ones unless a test says otherwise.
 */
export function raiseProblems(
  versions: ReadonlyMap<string, number>,
  tables: {
    loosened?: Readonly<Record<string, readonly { version: number }[]>>;
    tightened?: Readonly<Record<string, readonly { version: number }[]>>;
    changed?: Readonly<Record<string, readonly { version: number }[]>>;
    sameVerdict?: Readonly<Record<string, readonly number[]>>;
  } = {},
): string[] {
  const { loosened = LOOSENED, tightened = TIGHTENED, changed = CHANGED, sameVerdict = SAME_VERDICT } = tables;
  const out: string[] = [];
  const declared = (table: Readonly<Record<string, readonly { version: number }[]>>, ruleId: string): number[] => (Object.hasOwn(table, ruleId) ? table[ruleId]!.map((d) => d.version) : []);
  for (const [ruleId, list] of Object.entries(sameVerdict)) {
    const current = versions.get(ruleId);
    if (current === undefined) {
      out.push(`${ruleId}: on SAME_VERDICT, but no rule has this id`);
      continue;
    }
    if (!list.length) out.push(`${ruleId}: an empty list on SAME_VERDICT`);
    for (const [i, v] of list.entries()) {
      if (!Number.isInteger(v) || v < 2 || v > current) out.push(`${ruleId}: version ${v} on SAME_VERDICT isn't one the rule has had after its first (it is at ${current})`);
      if (i > 0 && v <= list[i - 1]!) out.push(`${ruleId}: SAME_VERDICT isn't ascending and once each`);
    }
  }
  for (const [ruleId, current] of [...versions].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))) {
    const lt = new Set([...declared(loosened, ruleId), ...declared(tightened, ruleId)]);
    const ch = declared(changed, ruleId);
    const same = Object.hasOwn(sameVerdict, ruleId) ? sameVerdict[ruleId]! : [];
    for (let v = 2; v <= current; v++) {
      const on = [lt.has(v) ? "LOOSENED or TIGHTENED" : "", ch.includes(v) ? "CHANGED" : "", same.includes(v) ? "SAME_VERDICT" : ""].filter(Boolean);
      if (on.length > 1) out.push(`${ruleId} ${v}: on ${on.join(" and ")}. A raise is said once: take it off all but one`);
      if (on.length === 0)
        out.push(
          `${ruleId} ${v}: nothing says what raising the rule to version ${v} did. Read the raise's diff and put it on one list in src/engine/loosened.ts: ` +
            "LOOSENED if an issue can now pass with nothing changed in the org; TIGHTENED if a pass can now be an issue; " +
            "CHANGED if it changes who or what is counted both ways, or you can't tell from the change; " +
            "SAME_VERDICT only if no pass can become an issue and no issue a pass because of it (wording, labels, evidence, how a value is sized, or a reading that can now only come back not measurable). " +
            "A declaration holds the version, the day of the change (on) and the earlier versions it covers (from); SAME_VERDICT takes the version with a one-line reason beside it. " +
            "Then make fixtures/rule-where.json again with `npm run rule-where` and copy it over the console's copy, engine-rules/where.json in its health-check docs",
        );
    }
  }
  return out;
}

/** Whether the rule has ever tightened: only its issues carry a verdict in the digest. */
export const hasTightened = (ruleId: string): boolean => tightenings(ruleId).length > 0;

/**
 * For an issue under a rule that tightened at or before the issue's version: of the
 * earlier versions the tightenings up to it name, ascending, those under which its
 * reading is not shown to have been raised. An earlier version is left out only when
 * a tightening up to the issue's version that names it judges the reading raised
 * there; one that names it with no judge leaves it in (unsettled, never "new" we
 * can't show). The tightenings that name a version are exactly those crossed from a
 * pass under it, so this is the verdict for whichever version the pass was under.
 * Empty: raised under every one, so after any earlier pass it is new. Undefined for
 * a pass, or a rule not tightened at or before the issue's version.
 */
export function passedUnder(f: { ruleId: string; ruleVersion: number; status: string; facts: Readonly<Record<string, number>> }, ownCalls: number | undefined): number[] | undefined {
  if (f.status !== "issue") return undefined;
  const upTo = tightenings(f.ruleId).filter((t) => t.version <= f.ruleVersion);
  if (!upTo.length) return undefined;
  const earlier = [...new Set(upTo.flatMap((t) => t.from))].sort((a, b) => a - b);
  return earlier.filter((v) => upTo.every((t) => !t.from.includes(v) || !t.passedBefore || t.passedBefore(f.facts, ownCalls, v)));
}

/**
 * Whether an issue after a pass under the same rule was found by a stricter
 * check: a version after the pass's, up to the issue's, tightened it from the
 * pass's version, and the issue's reading isn't shown to have been raised under
 * the pass's version (`under`, from passedUnder). An unknown version matches any
 * tightening, and is found by a stricter check unless the reading is shown raised
 * under every earlier version. No verdict at all (a digest without passedUnder)
 * can't show the org got worse. The console reads the same rule from
 * rule-where.json and the digest.
 */
export function foundByStricter(ruleId: string, passVersion: number | undefined, issueVersion: number | undefined, under: readonly number[] | undefined): boolean {
  const between = tightenings(ruleId).filter((t) => (passVersion === undefined || (t.version > passVersion && t.from.includes(passVersion))) && (issueVersion === undefined || t.version <= issueVersion));
  if (!between.length) return false;
  if (under === undefined) return true;
  return passVersion === undefined ? under.length > 0 : under.includes(passVersion);
}
