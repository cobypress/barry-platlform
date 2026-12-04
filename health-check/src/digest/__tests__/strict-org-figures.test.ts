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

  test("the capped history's form: marked as ours, traced, and a wrong day untraced", () => {
    const changed = clone(extracts);
    (changed.get("login-activity") as { data: { truncated: boolean } }).data.truncated = true;
    const out = analysed(changed);
    for (const id of ["adoption.monthly_active_users", "adoption.monthly_active_share"]) {
      const m = out.metrics.find((x) => x.id === id)!;
      const i = m.assumptions.findIndex((a) => a.startsWith("The login history covers"));
      const text = m.assumptions[i]!;
      const day = /^The login history covers \d+ whole months, from (\d{4}-\d{2}-01)\. The read reached its cap, so older months were left out$/.exec(text)?.[1];
      assert.ok(day, text);
      // Ours: no span of the org's in it.
      assert.deepEqual(m.orgWords?.assumptions?.[i]?.spans, [], id);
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

  /** The run with one contract left with no renewal, its end set to `end`. */
  const oneLeft = (end: string | null) => {
    const changed = clone(extracts);
    const cpq = changed.get("cpq-quotes") as { contracts: { data: Array<{ EndDate: string | null; SBQQ__RenewalOpportunity__c: string | null }> } };
    const pending = cpq.contracts.data.filter((c) => !c.SBQQ__RenewalOpportunity__c);
    cpq.contracts.data = [...cpq.contracts.data.filter((c) => c.SBQQ__RenewalOpportunity__c), { ...pending[0]!, EndDate: end }];
    const out = analysed(changed);
    return { out, f: findingOf(out, "cpq.renewals-not-started"), total: cpq.contracts.data.length };
  };

  // Text shaped like a day but with more to it, as an org's record could hold: only a day in digits and nothing else is ours.
  for (const end of ["0000 soon", "2026-11-15 then call Ann at 555-0100", "2026-11-15\n", "\uff12\uff10\uff12\uff16-\uff11\uff11-\uff11\uff15", "2026-11-15T00:00:00"]) {
    test(`an end of ${JSON.stringify(end)} stays marked as the org's text, and files nothing`, () => {
      const { out, f } = oneLeft(end);
      assert.ok(f.summary.endsWith(` The first ends on ${end}.`), f.summary);
      const start = f.summary.lastIndexOf(end);
      assert.ok(f.orgWords?.summary?.spans.some((s) => s.start === start && s.end === start + end.length), JSON.stringify(f.orgWords?.summary));
      assert.equal(out.named?.[f.id]?.["firstEnd@date"], undefined);
    });
  }

  test("no end at all (the query can't return one, as it filters EndDate >= today): the sentence says nothing of an end", () => {
    const { out, f, total } = oneLeft(null);
    assert.equal(f.summary, `1 of ${total} activated contracts ending in the next 120 days has no renewal opportunity, so it isn't in the pipeline or the forecast.`);
    assert.deepEqual(f.orgWords?.summary?.spans, []);
    assert.equal(out.named?.[f.id]?.["firstEnd@date"], undefined);
  });
});

// The marks after decision 924, as served and stored: each date's span is gone, every other span is where it was, and
// no text moved (the pins in strict-hold.test.ts, fingerprint.test.ts and complexity.test.ts moved by these alone).
describe("the new marks on the recorded synthetic runs: the date's span gone, the rest as before", () => {
  type Span = { start: number; end: number };
  const S = (...pairs: Array<[number, number]>): Span[] => pairs.map(([start, end]) => ({ start, end }));
  const FINDINGS: Record<string, { summary: Span[]; fixPrompt: Span[] }> = {
    "sec.self-authorised-connected-apps": { summary: S([99, 110], [112, 123]), fixPrompt: S([386, 397], [399, 410], [829, 840]) },
    "sec.personal-integration-accounts": { summary: S([63, 82]), fixPrompt: S([358, 377]) },
  };
  const DATE = /\d{4}-\d{2}-\d{2}/g;
  const noDateMarked = (text: string, spans: Span[]): void => {
    for (const m of text.matchAll(DATE)) assert.ok(!spans.some((s) => s.start < m.index + m[0].length && s.end > m.index), `${m[0]} marked in: ${text.slice(0, 120)}`);
  };

  for (const lane of ["automatic", "gated scan"] as const) {
    test(`${lane}: the digest's marks`, async () => {
      const { checkedDigests } = await import("../../worker/run-job.ts");
      const { Simulator } = await import("../../testing/simulator.ts");
      const run =
        lane === "automatic"
          ? await runFromRecording({ calibration, reviewMode: "automatic", transport: new AutomaticReplay(), runId: "hc-2026-11-24-00000909" })
          : await runFromRecording({ calibration, answers: [], product: "pulse", gated: true, transport: new Simulator(), runId: "hc-2026-11-24-00000910" });
      const l = loadWithStrict(run.dir);
      const out = checkedDigests({ runId: "hc-strict", dir: run.dir, reportInput: l.input, pseudonyms: l.pseudonyms, inventory: null, automatic: lane === "automatic", gatedPulse: lane !== "automatic", wording: false, now: () => new Date("2026-11-24T09:00:00.000Z"), log: () => {} });
      const digest = (lane === "automatic" ? out.checkedOne : out.checkedPulse)!.digest!;
      for (const [ruleId, want] of Object.entries(FINDINGS)) {
        const f = digest.findings.find((x) => x.ruleId === ruleId)!;
        assert.deepEqual(f.orgWords?.summary?.orgWords, want.summary, `${ruleId} summary`);
        assert.deepEqual(f.orgWords?.fixPrompt?.orgWords, want.fixPrompt, `${ruleId} fixPrompt`);
        noDateMarked(f.summary, want.summary);
      }
      for (const id of ["adoption.monthly_active_users", "adoption.monthly_active_share"]) {
        const m = digest.metrics.find((x) => x.id === id)!;
        assert.ok(m.status === "measured", id);
        assert.match(m.assumptions[0]!, /^The login history covers \d+ whole months, from \d{4}-\d{2}-01$/);
        assert.deepEqual(m.orgWords?.assumptions?.[0]?.orgWords, [], id);
      }
    });
  }

  test("consultant-led, every module: findings.json's marks", async () => {
    const { loadAnswers } = await import("../../testing/replay.ts");
    const { readFileSync } = await import("node:fs");
    const run = await runFromRecording({ answers: loadAnswers(), modules: ALL_MODULES });
    const findings = JSON.parse(readFileSync(`${run.dir}/findings.json`, "utf8")) as Finding[];
    const want = { ...FINDINGS, "cpq.renewals-not-started": { summary: [], fixPrompt: [] } };
    for (const [ruleId, w] of Object.entries(want)) {
      const f = findings.find((x) => x.ruleId === ruleId)!;
      assert.deepEqual(f.orgWords?.summary?.spans, w.summary, `${ruleId} summary`);
      assert.deepEqual(f.orgWords?.fixPrompt?.spans, w.fixPrompt, `${ruleId} fixPrompt`);
      noDateMarked(f.summary, w.summary);
    }
  });
});
