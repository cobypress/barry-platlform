import { describe, test } from "node:test";
import assert from "node:assert/strict";
import { checkedDigest } from "../checked.ts";
import { RUN_DATES, strictDataset, strictUntraced } from "../strict.ts";
import { scopeDataset } from "../../numbercheck/index.ts";
import type { BuiltReport } from "../../narrative/sections.ts";
import type { NamedValues } from "../../engine/named.ts";
import { markSentence } from "../../engine/org-words.ts";
import type { Finding, Metric } from "../../schemas/index.ts";
import { ALL_MODULES } from "../../domains/index.ts";
import { AutomaticReplay, automaticSyntheticCalibration } from "../../testing/automatic.ts";
import { analyseExtracts, clone, loadExtracts, runFromRecording } from "../../testing/harness.ts";
import { loadWithStrict } from "../../testing/strict-folder.ts";

// A value the engine works out is never wrapped as the org's word (DECISIONS.md 924).
// A figure inside the org's marks is skipped by the strict trace and the digest's
// number check alike, so a wrong one would reach a customer unchecked. Each date
// below is now said in our words and filed with its sentence as a named date: the
// true sentence traces, and the same sentence with the date printed wrong (the
// value filed left as it was) is untraced. Each test fails with the date marked.

const calibration = await automaticSyntheticCalibration();
const made = await runFromRecording({ calibration, reviewMode: "automatic", modules: ALL_MODULES, transport: new AutomaticReplay() });
const extracts = loadExtracts(made.dir);
const EMPTY = { figures: [], dates: [], identifiers: [], tokens: [], labels: [] };
/** The synthetic run's own dates: its as-of day and window. */
const RUN_DAYS = ["2026-10-31", "2024-10-31", "2026-10-31"];
/** A day no source of the synthetic run holds. */
const WRONG = "2019-03-31";

/** A finding's or metric's text, traced as the strict trace traces it: against its own values and names and the run's dates alone. */
function untraced(owner: Finding | Metric, text: string, spans: ReadonlyArray<{ start: number; end: number }>, named: NamedValues): string[] {
  const finding = "ruleId" in owner ? [owner] : [];
  const metric = "ruleId" in owner ? [] : [owner];
  const report = { teamFindings: finding, metrics: metric, input: { findings: finding, metrics: metric, manualSteps: [], calibration: { currency: "GBP" } } } as unknown as BuiltReport;
  const set = { ...EMPTY, dates: RUN_DAYS.map((d) => ({ source: "run", y: Number(d.slice(0, 4)), m: Number(d.slice(5, 7)), d: Number(d.slice(8, 10)) })) };
  return strictUntraced(text, [...spans], scopeDataset(strictDataset(report, set, named), [owner.id, RUN_DATES])).unmatched;
}

/** The true text traces; with `day` printed as WRONG instead (same length, so the marks still fit), the wrong day is untraced. */
function holdsAWrongDay(owner: Finding | Metric, text: string, spans: ReadonlyArray<{ start: number; end: number }>, named: NamedValues, day: string): void {
  assert.ok(text.includes(day), `${day} in: ${text}`);
  assert.ok(!RUN_DAYS.includes(day), `${day} is a run date`);
  assert.deepEqual(untraced(owner, text, spans, named), [], text);
  assert.deepEqual(untraced(owner, text.replace(day, WRONG), spans, named), [WRONG], `a wrong day passes: ${text}`);
}

const analysed = (changed = extracts) => analyseExtracts(changed, { calibration, modules: ALL_MODULES });
const findingOf = (out: ReturnType<typeof analysed>, ruleId: string): Finding => {
  const f = [...out.findings, ...out.insights].find((x) => x.ruleId === ruleId);
  assert.ok(f, ruleId);
  return f;
};
type Logins = { status: string; data: { from: string; apiByUser: Record<string, unknown>; byUser: Record<string, { successes: number }> } };
const loginsFrom = (): string => (extracts.get("logins") as Logins).data.from;

describe("adoption: the login history's first whole month (adoption/index.ts, the coverage assumption)", () => {
  test("monthly active users and their share: the month's first day traces to the metric's own named date, a wrong one doesn't", () => {
    const out = analysed();
    for (const id of ["adoption.monthly_active_users", "adoption.monthly_active_share"]) {
      const m = out.metrics.find((x) => x.id === id)!;
      const i = m.assumptions.findIndex((a) => a.startsWith("The login history covers"));
      const text = m.assumptions[i]!;
      const day = /from (\d{4}-\d{2}-\d{2})$/.exec(text)![1]!;
      holdsAWrongDay(m, text, m.orgWords?.assumptions?.[i]?.spans ?? [], out.named ?? {}, day);
      assert.equal(out.named![m.id]!["firstMonth@date"], Number(day.replaceAll("-", "")));
    }
  });

  test("the automatic run's digest: a wrong month in the share's assumption holds the check (both checks passed it with the month marked)", () => {
    const l = loadWithStrict(made.dir);
    const input = clone(l.input);
    const m = input.metrics.find((x) => x.id === "adoption.monthly_active_share")!;
    const i = m.assumptions.findIndex((a) => a.startsWith("The login history covers"));
    const day = /from (\d{4}-\d{2}-\d{2})$/.exec(m.assumptions[i]!)![1]!;
    const planted = m.assumptions[i]!.replace(day, WRONG);
    m.assumptions[i] = planted;
    m.orgWords!.assumptions![i] = markSentence(planted, m.orgWords!.assumptions![i]!.spans)!;
    const clean = checkedDigest({ input: l.input, pseudonyms: l.pseudonyms, inventory: null, madeAt: "2026-12-05T09:00:00.000Z", ...l.strict });
    assert.deepEqual([clean.held, clean.strict], [null, 0]);
    const c = checkedDigest({ input, pseudonyms: l.pseudonyms, inventory: null, madeAt: "2026-12-05T09:00:00.000Z", ...l.strict });
    assert.equal(c.strict, 1, JSON.stringify(c.strictShadow));
    assert.equal(c.held, "digest_held");
  });
});

describe("integrations: the day the login read starts (integrations/index.ts)", () => {
  test("sec.personal-integration-accounts, issue: traces to the finding's named date", () => {
    const out = analysed();
    const f = findingOf(out, "sec.personal-integration-accounts");
    assert.equal(f.status, "issue");
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, loginsFrom());
  });

  test("sec.personal-integration-accounts, pass: no personal account over the line", () => {
    const changed = clone(extracts);
    (changed.get("logins") as Logins).data.apiByUser = {};
    const out = analysed(changed);
    const f = findingOf(out, "sec.personal-integration-accounts");
    assert.equal(f.status, "passed");
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, loginsFrom());
  });

  test("sec.self-authorised-connected-apps: an app with API logins since the day", () => {
    const out = analysed();
    const f = findingOf(out, "sec.self-authorised-connected-apps");
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, loginsFrom());
  });

  test("int.integration-users-interactive: an integration account not API only that has logged in by hand since the day", () => {
    const logins = extracts.get("logins") as Logins;
    const users = (extracts.get("users") as { data: Array<{ Id: string; IsActive: boolean }> }).data;
    const byHand = users.filter((u) => u.IsActive && (logins.data.byUser[u.Id]?.successes ?? 0) > 0 && !logins.data.apiByUser[u.Id]).map((u) => u.Id);
    assert.ok(byHand.length > 0, "a user who logged in by hand");
    const cal = { ...calibration, users: [{ userId: byHand[0]!, kind: "integration" as const }] };
    const out = analyseExtracts(extracts, { calibration: cal, modules: ALL_MODULES });
    const f = findingOf(out, "int.integration-users-interactive");
    assert.equal(f.status, "issue", f.notMeasurableReason ?? f.summary);
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, loginsFrom());
  });
});

describe("dq.stale-leads, pass: the cut-off day (data-quality/index.ts)", () => {
  test("traces to the finding's named date", () => {
    const changed = clone(extracts);
    const health = changed.get("crm-health") as { staleBefore: string; counts: Record<string, { data: number }>; staleLeadsBySource: { data: unknown[] } };
    health.counts.staleLeads!.data = 0;
    health.staleLeadsBySource.data = [];
    const out = analysed(changed);
    const f = findingOf(out, "dq.stale-leads");
    assert.equal(f.status, "passed");
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, health.staleBefore);
  });
});

describe("cpq.renewals-not-started: the first contract's end (cpq/quoting.ts)", () => {
  test("traces to the finding's named date", () => {
    const out = analysed();
    const f = findingOf(out, "cpq.renewals-not-started");
    const day = /The first ends on (\d{4}-\d{2}-\d{2})\.$/.exec(f.summary)![1]!;
    holdsAWrongDay(f, f.summary, f.orgWords?.summary?.spans ?? [], out.named ?? {}, day);
  });

  test("an end that is not a day in digits stays marked as the org's text, and names nothing", () => {
    const changed = clone(extracts);
    const cpq = changed.get("cpq-quotes") as { contracts: { data: Array<{ EndDate: string; SBQQ__RenewalOpportunity__c: string | null }> } };
    const pending = cpq.contracts.data.filter((c) => !c.SBQQ__RenewalOpportunity__c).sort((a, b) => a.EndDate.localeCompare(b.EndDate));
    pending[0]!.EndDate = "0000 soon";
    const out = analysed(changed);
    const f = findingOf(out, "cpq.renewals-not-started");
    assert.match(f.summary, /The first ends on 0000 soon\.$/);
    const start = f.summary.indexOf("0000 soon");
    assert.ok(f.orgWords?.summary?.spans.some((s) => s.start === start && s.end === start + "0000 soon".length), JSON.stringify(f.orgWords?.summary));
    assert.equal(out.named?.[f.id]?.["firstEnd@date"], undefined);
  });
});
