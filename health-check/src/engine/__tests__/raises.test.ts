import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { LATEST_RULE_VERSIONS } from "../../domains/index.ts";
import { CHANGED, LOOSENED, raiseProblems, SAME_VERDICT, TIGHTENED } from "../loosened.ts";
import { compareWithBaseline, type Progress, type ProgressSide } from "../../progress/compare.ts";
import type { Finding } from "../../schemas/index.ts";

// Every raise of a rule's version says what it did (DECISIONS.md 814): each version from 2 up to a rule's current one
// is on exactly one of LOOSENED, TIGHTENED (both count once), CHANGED or SAME_VERDICT, so a raise can't pass the suite
// until someone has read it and said.

const versions = LATEST_RULE_VERSIONS;
const pick = <T>(table: Readonly<Record<string, T>>, ids: string[]): Record<string, T> => Object.fromEntries(ids.map((id) => [id, table[id]!]));

describe("every raise is accounted for once (decision 814)", () => {
  test("every version from 2 up of every rule in every module is on exactly one list, and every entry is real", () => {
    assert.deepEqual(raiseProblems(versions), []);
  });

  test("the 50 raises: 5 declared before 814, the 45 old ones sorted into 34 the same verdict, 7 loosened, 4 tightened, none changed", () => {
    const raises = [...versions.values()].reduce((sum, v) => sum + v - 1, 0);
    assert.equal(raises, 50);
    assert.equal(Object.values(SAME_VERDICT).flat().length, 34);
    const versionsOf = (t: Readonly<Record<string, readonly { version: number }[]>>, id: string) => (t[id] ?? []).map((d) => d.version);
    const before = { "cur.stuck-in-stage": [3, 4], "int.api-usage": [3], "lead.no-first-response": [3], "lead.response-time": [2] } as Record<string, number[]>;
    const declared = (t: Readonly<Record<string, readonly { version: number }[]>>) => Object.keys(t).flatMap((id) => versionsOf(t, id).filter((v) => !before[id]?.includes(v)).map((v) => `${id} ${v}`));
    assert.deepEqual(declared(LOOSENED), ["cpq.discount-approvals 2", "mkt.unowned-prospects 2", "sec.personal-integration-accounts 3", "svc.agent-licences 2", "svc.agent-licences 3", "utl.dormant-licensed-users 2", "utl.never-logged-in 2"]);
    assert.deepEqual(declared(TIGHTENED), ["aut.mixed-automation-on-object 2", "aut.multiple-triggers 2", "mkt.unworked-handovers 2", "utl.unused-reports 3"]);
    assert.deepEqual(declared(CHANGED), []);
  });

  test("with only the declarations made before 814, the 45 old raises are each named as unaccounted", () => {
    const problems = raiseProblems(versions, { loosened: pick(LOOSENED, ["cur.stuck-in-stage", "int.api-usage"]), tightened: pick(TIGHTENED, ["cur.stuck-in-stage"]), changed: CHANGED, sameVerdict: {} });
    assert.equal(problems.length, 45);
    assert.ok(problems.every((p) => /nothing says what raising the rule to version \d+ did/.test(p)));
  });

  test("a made-up rule raised to a new version with nothing said fails, and the message says what to do", () => {
    const raised = new Map([...versions, ["zz.made-up", 2]]);
    const problems = raiseProblems(raised);
    assert.equal(problems.length, 1);
    assert.match(problems[0]!, /^zz\.made-up 2: nothing says what raising the rule to version 2 did/);
    assert.match(problems[0]!, /src\/engine\/loosened\.ts/);
    assert.match(problems[0]!, /LOOSENED if .* TIGHTENED if .* CHANGED if .*both ways.*can.t tell.* SAME_VERDICT only if .* \(on\) .* \(from\).*npm run rule-where/);
    assert.deepEqual(raiseProblems(raised, { sameVerdict: { ...SAME_VERDICT, "zz.made-up": [2] } }), []);
  });

  test("a version on SAME_VERDICT and on a declaration fails; a version both loosened and tightened counts once", () => {
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "utl.never-logged-in": [2] } }).join(), /utl\.never-logged-in 2: on LOOSENED or TIGHTENED and SAME_VERDICT/);
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "lead.response-time": [2] } }).join(), /lead\.response-time 2: on CHANGED and SAME_VERDICT/);
    assert.match(raiseProblems(versions, { changed: { ...CHANGED, "utl.unused-reports": [{ version: 3 }] } }).join(), /utl\.unused-reports 3: on LOOSENED or TIGHTENED and CHANGED/);
    assert.ok(LOOSENED["cur.stuck-in-stage"]!.some((d) => d.version === 3) && TIGHTENED["cur.stuck-in-stage"]!.some((d) => d.version === 3));
  });

  test("an entry for a rule or a version that doesn't exist fails", () => {
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "no.such-rule": [2] } }).join(), /no\.such-rule: on SAME_VERDICT, but no rule has this id/);
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "bp.ownership-skew": [2, 3] } }).join(), /bp\.ownership-skew: version 3 on SAME_VERDICT isn't one the rule has had/);
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "bp.ownership-skew": [1, 2] } }).join(), /version 1 on SAME_VERDICT isn't one the rule has had/);
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "bp.ownership-skew": [] } }).join(), /an empty list/);
    assert.match(raiseProblems(versions, { sameVerdict: { ...SAME_VERDICT, "tech.storage-use": [3, 2] } }).join(), /isn't ascending/);
  });
});

const LISTS = ["fixed", "remaining", "added", "unknown", "newlyMeasured", "ruleChanged", "stricter", "changedBack", "notRunNow"] as const;
const where = (p: Progress, ruleId: string): string[] => LISTS.filter((k) => (p[k] ?? []).some((c) => c.ruleId === ruleId));
const f = (ruleId: string, status: "issue" | "passed", ruleVersion: number): Finding => ({ id: `f-${ruleId}-${status}-${ruleVersion}`, ruleId, domain: "x", status, ruleVersion, title: "T", facts: {} }) as unknown as Finding;
const side = (runId: string, findings: Finding[]): ProgressSide =>
  ({ runId, asOf: "2026-10-31T12:00:00.000Z", findings, scores: [], overall: { status: "not_measurable" }, value: { currency: "GBP", total: { expected: 0 } }, limitsReadAt: null }) as unknown as ProgressSide;
/** Where an issue then a pass, and a pass then an issue, land between two versions of a rule. */
const across = (ruleId: string, from: number, to: number): { issueThenPass: string[]; passThenIssue: string[] } => ({
  issueThenPass: where(compareWithBaseline(side("a", [f(ruleId, "issue", from)]), side("b", [f(ruleId, "passed", to)])), ruleId),
  passThenIssue: where(compareWithBaseline(side("a", [f(ruleId, "passed", from)]), side("b", [f(ruleId, "issue", to)])), ruleId),
});

describe("what each kind of raise does between runs (decisions 732, 754, 778, 814)", () => {
  test("tightened (mkt.unworked-handovers 2): a pass then an issue across it is found by a stricter check; not across it, new", () => {
    assert.deepEqual(across("mkt.unworked-handovers", 1, 2), { issueThenPass: ["fixed"], passThenIssue: ["stricter"] });
    assert.deepEqual(across("mkt.unworked-handovers", 2, 2), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
  });

  test("loosened (utl.dormant-licensed-users 2): an issue then a pass across it is the check changing, never fixed; not across it, fixed", () => {
    assert.deepEqual(across("utl.dormant-licensed-users", 1, 2), { issueThenPass: ["ruleChanged"], passThenIssue: ["added"] });
    assert.deepEqual(across("utl.dormant-licensed-users", 2, 2), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
  });

  test("changed (lead.response-time 2, declared in 778): either way across it, never fixed and never new", () => {
    assert.deepEqual(across("lead.response-time", 1, 2), { issueThenPass: ["ruleChanged"], passThenIssue: ["changedBack"] });
    assert.deepEqual(across("lead.response-time", 2, 2), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
  });

  test("the same verdict (bp.ownership-skew 2): compared as any other run, across it or not", () => {
    assert.deepEqual(across("bp.ownership-skew", 1, 2), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
    assert.deepEqual(across("bp.ownership-skew", 2, 2), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
  });

  test("a rule with several raises: from its first version to its current one, the declared raise speaks; from after it, nothing does", () => {
    assert.deepEqual(across("svc.agent-licences", 1, 3), { issueThenPass: ["ruleChanged"], passThenIssue: ["added"] });
    assert.deepEqual(across("svc.agent-licences", 2, 3), { issueThenPass: ["ruleChanged"], passThenIssue: ["added"] });
    assert.deepEqual(across("aut.mixed-automation-on-object", 1, 4), { issueThenPass: ["fixed"], passThenIssue: ["stricter"] });
    assert.deepEqual(across("aut.mixed-automation-on-object", 2, 4), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
    assert.deepEqual(across("utl.unused-reports", 1, 3), { issueThenPass: ["fixed"], passThenIssue: ["stricter"] });
    assert.deepEqual(across("utl.unused-reports", 2, 3), { issueThenPass: ["fixed"], passThenIssue: ["stricter"] });
    assert.deepEqual(across("sec.personal-integration-accounts", 1, 4), { issueThenPass: ["ruleChanged"], passThenIssue: ["added"] });
    assert.deepEqual(across("sec.personal-integration-accounts", 3, 4), { issueThenPass: ["fixed"], passThenIssue: ["added"] });
    assert.deepEqual(across("cpq.discount-approvals", 1, 3), { issueThenPass: ["ruleChanged"], passThenIssue: ["added"] });
    assert.deepEqual(across("aut.multiple-triggers", 1, 3), { issueThenPass: ["fixed"], passThenIssue: ["stricter"] });
  });
});
